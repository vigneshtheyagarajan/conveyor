// eventsFor (storage/shared.ts): the one function that decides what every change records in the
// event log and publishes on the EventBus. Pure, so every transition kind is checked here; the
// stores' use of it (inside their transactions) is checked by test/integration/outbox-contract.ts.
import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { busArgs, domainEventTenant, type DomainEvent } from "../../src/core/events.js";
import type { Batch, FlowOutcome, GroupLimit, Job, JobState } from "../../src/core/types.js";
import { DEFAULT_TENANT, type TenantJobLogCaps } from "../../src/core/tenant.js";
import { BATCH_EVENTS, batchCallbackJob, batchFinishEvents, currentEventData, defaultQueue, eventRow, eventsFor, groupLimitFrees, jobSnapshot, mergeQueueSettings, type Transition } from "../../src/storage/shared.js";
import type { JobTransition } from "../../src/storage/store.js";

const T = 1_000_000;

function job(id: string, over: Partial<Job> = {}): Job {
  return {
    tenantId: DEFAULT_TENANT,
    id,
    queue: "q",
    name: "n",
    payload: { secret: "payload" },
    state: "waiting",
    priority: 0,
    attempts: 0,
    maxAttempts: 3,
    backoff: null,
    timeoutMs: 0,
    runAt: T,
    expiresAt: null,
    expireAfterMs: null,
    createdAt: T,
    updatedAt: T,
    startedAt: null,
    finishedAt: null,
    workerId: null,
    leaseToken: null,
    leaseExpiresAt: null,
    progress: 0,
    result: null,
    lastError: null,
    uniqueKey: null,
    concurrencyKey: null,
    scheduleId: null,
    flowId: null,
    flowKey: null,
    terminatedBy: null,
    traceparent: null,
    batchId: null,
    tags: [],
    ...over,
  };
}

const dep = (j: Job, from: JobState, cause: string | null, blockedMs?: number): JobTransition => ({ job: j, from, cause, ...(blockedMs === undefined ? {} : { blockedMs }) });
const verdict = (flowId: string, event: FlowOutcome["event"] = "flow.completed"): FlowOutcome => ({ tenantId: DEFAULT_TENANT, flowId, event, reason: null, jobId: null, at: T + 1, dispatchedAt: null });

/** [type, the job's id / queue / flow id, from, cause] of each event. */
function shape(events: DomainEvent[]): unknown[] {
  return events.map((e) => {
    if (e.type === "queue.paused" || e.type === "queue.resumed") return [e.type, e.queue];
    if (e.type === "flow.completed" || e.type === "flow.failed") return [e.type, e.outcome.flowId];
    if (e.type === "schedule.fired") return [e.type, e.job.id, e.scheduleId];
    if (e.type === "tenant.log_caps") return [e.type, e.tenantId, e.caps, e.before];
    if (!("from" in e)) throw new Error(`unexpected event ${e.type}`);
    return [e.type, e.job.id, e.from, e.cause];
  });
}

describe("eventsFor", () => {
  it("insert: job.enqueued for each inserted job, then the jobs settled in the same transaction", () => {
    const a = job("a");
    const b = job("b", { state: "blocked" });
    const released = job("b", { state: "waiting", updatedAt: T + 3 });
    const cancelled = job("c", { state: "cancelled", updatedAt: T + 3 });
    const events = eventsFor({ kind: "insert", inserted: [a, b], settled: [dep(released, "blocked", null, 0), dep(cancelled, "blocked", "x")] });
    expect(shape(events)).toEqual([
      ["job.enqueued", "a", null, null],
      ["job.enqueued", "b", null, null],
      ["job.unblocked", "b", "blocked", null],
      ["job.cancelled", "c", "blocked", "x"],
    ]);
    // Each at its job's own time: enqueued when created, settled when the store settled it.
    expect(events.map((e) => e.at)).toEqual([T, T, T + 3, T + 3]);
  });

  it("insert of a schedule's manual run: schedule.fired right after that job's job.enqueued", () => {
    const run = job("r", { scheduleId: "s1" });
    const other = job("o", { scheduleId: "s2" });
    expect(shape(eventsFor({ kind: "insert", inserted: [run, other], settled: [], firedSchedule: "s1" }))).toEqual([
      ["job.enqueued", "r", null, null],
      ["schedule.fired", "r", "s1"],
      ["job.enqueued", "o", null, null],
    ]);
  });

  it("a release without a blocked time (from another store) counts as 0 ms blocked", () => {
    const [e] = eventsFor({ kind: "insert", inserted: [], settled: [dep(job("b"), "blocked", null)] });
    expect(e).toMatchObject({ type: "job.unblocked", blockedMs: 0 });
    expect(busArgs(e!)).toEqual([job("b"), 0]);
  });

  it("claim, release and promote", () => {
    expect(eventsFor({ kind: "claim", job: job("a", { state: "active" }), workerId: "w", at: T })).toEqual([
      { type: "job.claimed", job: job("a", { state: "active" }), from: "waiting", cause: null, workerId: "w", at: T },
    ]);
    expect(eventsFor({ kind: "release", job: job("a"), workerId: "w", at: T })).toEqual([{ type: "job.released", job: job("a"), from: "active", cause: null, workerId: "w", at: T }]);
    expect(shape(eventsFor({ kind: "promote", jobs: [job("a"), job("b")], at: T }))).toEqual([
      ["job.promoted", "a", "delayed", null],
      ["job.promoted", "b", "delayed", null],
    ]);
    expect(eventsFor({ kind: "promote", jobs: [], at: T })).toEqual([]);
  });

  it("complete, dead and cancel: the job, then its dependents (unblocked, cancelled, or brought back), then flow verdicts", () => {
    const changed = {
      job: job("p", { state: "completed" }),
      from: "active" as const,
      dependents: [dep(job("c1"), "blocked", "p", 5), dep(job("c2", { state: "cancelled" }), "blocked", "p"), dep(job("c3", { state: "blocked" }), "cancelled", "p")],
      flowOutcomes: [verdict("f")],
      at: T,
    };
    const tail = [
      ["job.unblocked", "c1", "blocked", "p"],
      ["job.cancelled", "c2", "blocked", "p"],
      ["job.enqueued", "c3", "cancelled", "p"],
      ["flow.completed", "f"],
    ];
    expect(shape(eventsFor({ kind: "complete", ...changed }))).toEqual([["job.completed", "p", "active", null], ...tail]);
    expect(shape(eventsFor({ kind: "dead", ...changed, error: "e" }))).toEqual([["job.failed", "p", "active", null], ["job.dead", "p", "active", null], ...tail]);
    expect(shape(eventsFor({ kind: "cancel", ...changed, from: "waiting" }))).toEqual([["job.cancelled", "p", "waiting", null], ...tail]);
    expect(shape(eventsFor({ kind: "retry", ...changed, from: "dead" }))).toEqual([["job.enqueued", "p", "dead", null], ...tail]);
    const dead = eventsFor({ kind: "dead", ...changed, error: "boom" });
    expect(dead.slice(0, 2).map(busArgs)).toEqual([
      [changed.job, "boom"],
      [changed.job, "boom"],
    ]);
  });

  it("a failed attempt with attempts left: job.failed, then job.retrying with the delay", () => {
    const events = eventsFor({ kind: "retry-scheduled", job: job("a", { state: "delayed" }), error: "e", delayMs: 250, at: T });
    expect(shape(events)).toEqual([
      ["job.failed", "a", "active", null],
      ["job.retrying", "a", "active", null],
    ]);
    expect(busArgs(events[1]!)).toEqual([job("a", { state: "delayed" }), "e", 250]);
  });

  it("the reaper: job.reaped and job.failed, then job.retrying or (no delay) job.dead with its consequences", () => {
    const base = { job: job("a"), from: "active" as const, dependents: [], flowOutcomes: [], error: "lease expired", at: T };
    expect(shape(eventsFor({ kind: "reaped", ...base, delayMs: 100 }))).toEqual([
      ["job.reaped", "a", "active", null],
      ["job.failed", "a", "active", null],
      ["job.retrying", "a", "active", null],
    ]);
    expect(shape(eventsFor({ kind: "reaped", ...base, delayMs: null, dependents: [dep(job("c", { state: "cancelled" }), "blocked", "a")], flowOutcomes: [verdict("f", "flow.failed")] }))).toEqual([
      ["job.reaped", "a", "active", null],
      ["job.failed", "a", "active", null],
      ["job.dead", "a", "active", null],
      ["job.cancelled", "c", "blocked", "a"],
      ["flow.failed", "f"],
    ]);
  });

  it("cancel-flow: each job cancelled directly (no cause), then the dependents outside the flow, then verdicts", () => {
    expect(
      shape(
        eventsFor({
          kind: "cancel-flow",
          jobs: [dep(job("a", { state: "cancelled" }), "active", null), dep(job("b", { state: "cancelled" }), "blocked", null)],
          dependents: [dep(job("x", { state: "cancelled" }), "blocked", "b")],
          flowOutcomes: [verdict("f", "flow.failed"), verdict("g", "flow.failed")],
          at: T,
        }),
      ),
    ).toEqual([
      ["job.cancelled", "a", "active", null],
      ["job.cancelled", "b", "blocked", null],
      ["job.cancelled", "x", "blocked", "b"],
      ["flow.failed", "f"],
      ["flow.failed", "g"],
    ]);
  });

  it("expire: one job.expired per job (from waiting or delayed, no cause), then their dependents, then verdicts", () => {
    const events = eventsFor({
      kind: "expire",
      jobs: [dep(job("a", { state: "expired" }), "delayed", null), dep(job("b", { state: "expired" }), "waiting", null)],
      dependents: [dep(job("c", { state: "cancelled" }), "blocked", "a"), dep(job("d"), "blocked", "b", 3)],
      flowOutcomes: [verdict("f", "flow.failed")],
      at: T,
    });
    expect(shape(events)).toEqual([
      ["job.expired", "a", "delayed", null],
      ["job.expired", "b", "waiting", null],
      ["job.cancelled", "c", "blocked", "a"],
      ["job.unblocked", "d", "blocked", "b"],
      ["flow.failed", "f"],
    ]);
    expect(busArgs(events[0]!)).toEqual([job("a", { state: "expired" })]);
    expect(eventsFor({ kind: "expire", jobs: [], dependents: [], flowOutcomes: [], at: T })).toEqual([]);
  });

  it("reconcile: the jobs the sweep settled, then verdicts", () => {
    expect(shape(eventsFor({ kind: "reconcile", jobs: [dep(job("a"), "blocked", null, 9)], flowOutcomes: [], at: T }))).toEqual([["job.unblocked", "a", "blocked", null]]);
  });

  it("schedule-fire: job.enqueued, then schedule.fired", () => {
    const j = job("a", { scheduleId: "s" });
    const events = eventsFor({ kind: "schedule-fire", scheduleId: "s", job: j, at: T });
    expect(shape(events)).toEqual([
      ["job.enqueued", "a", null, null],
      ["schedule.fired", "a", "s"],
    ]);
    expect(busArgs(events[1]!)).toEqual(["s", "a", DEFAULT_TENANT]);
  });

  it("queue-update: queue.paused / queue.resumed only when `paused` was given and changed", () => {
    const q = defaultQueue("q", T);
    const update = (before: typeof q | undefined, patch: object, after: typeof q) => shape(eventsFor({ kind: "queue-update", tenantId: DEFAULT_TENANT, before, after, patch, at: T }));
    expect(update(q, { paused: true }, { ...q, paused: true })).toEqual([["queue.paused", "q"]]);
    expect(update({ ...q, paused: true }, { paused: false }, q)).toEqual([["queue.resumed", "q"]]);
    expect(update(undefined, { paused: true }, { ...q, paused: true })).toEqual([["queue.paused", "q"]]); // no row yet: defaults (running)
    expect(update(undefined, { paused: false }, q)).toEqual([]);
    expect(update({ ...q, paused: true }, { paused: true }, { ...q, paused: true })).toEqual([]);
    expect(update(q, { concurrency: 2 }, { ...q, concurrency: 2 })).toEqual([]);
    expect(busArgs(eventsFor({ kind: "queue-update", tenantId: DEFAULT_TENANT, before: q, after: { ...q, paused: true }, patch: { paused: true }, at: T })[0]!)).toEqual(["q", DEFAULT_TENANT]);
  });

  it("tenant-log-caps: tenant.log_caps only when a cap changed, with the caps before and after", () => {
    const none: TenantJobLogCaps = { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: null };
    const set = { ...none, jobBytes: 5000 };
    const caps = (before: TenantJobLogCaps, after: TenantJobLogCaps) => shape(eventsFor({ kind: "tenant-log-caps", tenantId: DEFAULT_TENANT, before, after, at: T }));
    expect(caps(none, set)).toEqual([["tenant.log_caps", DEFAULT_TENANT, set, none]]);
    expect(caps(set, none)).toEqual([["tenant.log_caps", DEFAULT_TENANT, none, set]]);
    expect(caps(set, { ...set })).toEqual([]);
    expect(busArgs(eventsFor({ kind: "tenant-log-caps", tenantId: DEFAULT_TENANT, before: none, after: set, at: T })[0]!)).toEqual([DEFAULT_TENANT, set, none]);
    const row = eventRow(eventsFor({ kind: "tenant-log-caps", tenantId: DEFAULT_TENANT, before: none, after: set, at: T })[0]!);
    expect({ ...row, data: JSON.parse(row.data) }).toEqual({ type: "tenant.log_caps", jobId: null, queue: null, flowId: null, orderKey: "tenant:default", data: { tenantId: "default", caps: set, before: none }, traceparent: null, at: T });
  });

  it("every kind of transition is covered", () => {
    // A new kind must be added to eventsFor's switch; TypeScript checks that, and this lists them.
    const kinds: Transition["kind"][] = [
      "insert",
      "claim",
      "complete",
      "retry-scheduled",
      "dead",
      "reaped",
      "cancel",
      "cancel-flow",
      "retry",
      "release",
      "promote",
      "expire",
      "reconcile",
      "schedule-fire",
      "tags",
      "queue-update",
      "batch-closed",
      "cancel-batch",
      "retry-batch",
      "worker-release",
      "group-limit-set",
      "group-limit-delete",
      "tenant-log-caps",
    ];
    expect(new Set(kinds).size).toBe(23);
  });

  it("worker-release: one event per job taken, job.released (with its reason) or job.dead, then what dying settled", () => {
    const back = job("a", { state: "waiting", workerId: "w1", attempts: 1 });
    const died = job("b", { state: "dead", workerId: "w1", attempts: 3, lastError: "worker w1 stopped sending heartbeats (stale)" });
    const child = job("c", { state: "cancelled", terminatedBy: "b" });
    const handed = job("d", { state: "waiting", workerId: "w2", attempts: 1 });
    const events = eventsFor({
      kind: "worker-release",
      workers: [],
      released: [
        { job: back, from: "active", workerId: "w1", reason: "worker_stale", dependents: [], flowOutcomes: [] },
        { job: died, from: "active", workerId: "w1", reason: "worker_stale", dependents: [{ job: child, from: "blocked", cause: "b" }], flowOutcomes: [] },
        { job: handed, from: "active", workerId: "w2", reason: "drain_deadline", dependents: [], flowOutcomes: [] },
      ],
      at: T,
    });
    expect(events.map((e) => [e.type, "job" in e ? e.job.id : null])).toEqual([
      ["job.released", "a"],
      ["job.dead", "b"],
      ["job.cancelled", "c"],
      ["job.released", "d"],
    ]);
    expect(JSON.parse(eventRow(events[0]!).data)).toMatchObject({ workerId: "w1", reason: "worker_stale", from: "active" });
    expect(JSON.parse(eventRow(events[3]!).data)).toMatchObject({ workerId: "w2", reason: "drain_deadline", from: "active" });
    expect(JSON.parse(eventRow(events[1]!).data)).toMatchObject({ error: "worker w1 stopped sending heartbeats (stale)" });
    expect(busArgs(events[0]!)).toEqual([back, "w1"]);
    // A worker's own hand-back is logged as it always was: no reason key.
    const own = eventsFor({ kind: "release", job: back, workerId: "w1", at: T })[0]!;
    expect(Object.keys(JSON.parse(eventRow(own).data))).not.toContain("reason");
  });
});

describe("batches in the log", () => {
  const batch = (over: Partial<Batch> = {}): Batch => ({
    tenantId: DEFAULT_TENANT,
    id: "b1",
    name: "import",
    metadata: { secret: "metadata" },
    state: "failed",
    callback: { queue: "done", name: "cb", data: { to: "ops" }, maxAttempts: 4, backoff: null },
    counts: { blocked: 0, delayed: 0, waiting: 0, active: 0, completed: 2, dead: 1, cancelled: 0, expired: 0 },
    total: 3,
    createdAt: T,
    updatedAt: T + 5,
    closedAt: T,
    finishedAt: T + 5,
    cancelledAt: null,
    ...over,
  });

  it("a job event's job has batchId only when the job is in a batch: every other job's data is as it was", () => {
    const plain = JSON.parse(eventRow({ type: "job.completed", job: job("a"), from: "active", cause: null, at: T }).data);
    expect(plain.job).not.toHaveProperty("batchId");
    const batched = JSON.parse(eventRow({ type: "job.completed", job: job("a", { batchId: "b1" }), from: "active", cause: null, at: T }).data);
    expect(batched.job.batchId).toBe("b1");
    expect({ ...batched.job, batchId: undefined }).toEqual({ ...plain.job, batchId: undefined });
  });

  it("a finish: the batch's event (its id, name, outcome, final counts and callback job; never its metadata), then the callback's job.enqueued", () => {
    const b = batch();
    const cb = batchCallbackJob(b, "failed", "cb-1", T + 5);
    expect(cb).toMatchObject({ id: "cb-1", queue: "done", name: "cb", payload: { to: "ops", batchId: "b1", outcome: "failed" }, state: "waiting", maxAttempts: 4, runAt: T + 5, batchId: null });
    const events = batchFinishEvents(b, cb, T + 5);
    expect(events.map((e) => e.type)).toEqual(["batch.failed", "job.enqueued"]);
    const finish = { tenantId: DEFAULT_TENANT, batchId: "b1", name: "import", outcome: "failed", counts: b.counts, total: 3, createdAt: T, callbackJobId: "cb-1", at: T + 5 };
    expect(busArgs(events[0]!)).toEqual([finish]);
    expect(domainEventTenant(events[0]!)).toBe(DEFAULT_TENANT);
    const row = eventRow(events[0]!);
    expect(row).toMatchObject({ type: "batch.failed", jobId: null, queue: null, flowId: null, orderKey: "batch:b1", traceparent: null, at: T + 5 });
    const { tenantId: _t, ...data } = finish;
    expect(JSON.parse(row.data)).toEqual(data);
    expect(row.data).not.toContain("metadata");
    // Without a callback: the event alone, naming none.
    expect(batchFinishEvents(batch({ state: "completed", callback: null }), null, T).map((e) => [e.type, "batch" in e ? e.batch.callbackJobId : "-"])).toEqual([["batch.completed", null]]);
    expect(BATCH_EVENTS).toEqual({ completed: "batch.completed", failed: "batch.failed", cancelled: "batch.cancelled" });
  });

  it("a whole-batch cancel: each job's job.cancelled, then its dependents'; the finish is the store's. A whole-batch retry: each job as retryJob records it, then one batch.retried", () => {
    const b = batch({ state: "running", cancelledAt: T });
    const cancelled = eventsFor({
      kind: "cancel-batch",
      batch: b,
      jobs: [dep(job("a", { state: "cancelled", batchId: "b1" }), "active", null), dep(job("b", { state: "cancelled", batchId: "b1" }), "waiting", null)],
      dependents: [dep(job("c", { state: "cancelled" }), "blocked", "a")],
      flowOutcomes: [],
      at: T,
    });
    expect(cancelled.map((e) => [e.type, "job" in e ? e.job.id : null])).toEqual([
      ["job.cancelled", "a"],
      ["job.cancelled", "b"],
      ["job.cancelled", "c"],
    ]);
    const retried = eventsFor({ kind: "retry-batch", batch: b, retried: [{ job: job("a", { batchId: "b1" }), from: "dead", dependents: [dep(job("c", { state: "blocked" }), "cancelled", "a")] }], at: T });
    expect(retried.map((e) => e.type)).toEqual(["job.enqueued", "job.enqueued", "batch.retried"]);
    const last = retried.at(-1)!;
    expect(busArgs(last)).toEqual([{ tenantId: DEFAULT_TENANT, batchId: "b1", name: "import", retried: 1, at: T }]);
    expect(domainEventTenant(last)).toBe(DEFAULT_TENANT);
    const row = eventRow(last);
    expect(row).toMatchObject({ type: "batch.retried", jobId: null, queue: null, flowId: null, orderKey: "batch:b1" });
    expect(JSON.parse(row.data)).toEqual({ batchId: "b1", name: "import", retried: 1, at: T });
  });

  it("a close records nothing of its own: what it decides is the store's (recordEvents settles the batch)", () => {
    expect(eventsFor({ kind: "batch-closed", batch: batch({ state: "running" }), at: T })).toEqual([]);
  });

  it("a group limit's change: group.limit_set with the limit before (null: none), group.limit_removed with the limit removed", () => {
    const limit = (n: number): GroupLimit => ({ tenantId: DEFAULT_TENANT, queue: "q", concurrencyKey: "k", limit: n, createdAt: T, updatedAt: T });
    expect(eventsFor({ kind: "group-limit-set", before: undefined, after: limit(2), at: T })).toEqual([{ type: "group.limit_set", limit: limit(2), previous: null, at: T }]);
    expect(eventsFor({ kind: "group-limit-set", before: limit(2), after: limit(5), at: T })).toEqual([{ type: "group.limit_set", limit: limit(5), previous: 2, at: T }]);
    expect(eventsFor({ kind: "group-limit-delete", removed: limit(5), at: T })).toEqual([{ type: "group.limit_removed", limit: limit(5), at: T }]);
    // On the bus: the limit (it names its tenant), and the one before.
    const [set] = eventsFor({ kind: "group-limit-set", before: limit(2), after: limit(5), at: T });
    expect(busArgs(set!)).toEqual([limit(5), 2]);
    // Only a removal or a raise can free held jobs (workers are woken for those).
    expect(groupLimitFrees({ kind: "group-limit-set", before: undefined, after: limit(1), at: T })).toBe(false);
    expect(groupLimitFrees({ kind: "group-limit-set", before: limit(3), after: limit(1), at: T })).toBe(false);
    expect(groupLimitFrees({ kind: "group-limit-set", before: limit(1), after: limit(3), at: T })).toBe(true);
    expect(groupLimitFrees({ kind: "group-limit-delete", removed: limit(1), at: T })).toBe(true);
  });
});

describe("eventRow: what the log stores", () => {
  it("keeps neither the payload nor the lease token, and the result only in job.completed", () => {
    const active = job("a", { state: "completed", leaseToken: "secret-token", result: { r: 1 } });
    const completed = JSON.parse(eventRow({ type: "job.completed", job: active, from: "active", cause: null, at: T }).data);
    expect(completed.job).toEqual(jobSnapshot(active, true));
    expect(completed.job).not.toHaveProperty("payload");
    expect(completed.job).not.toHaveProperty("leaseToken");
    expect(completed.job.result).toEqual({ r: 1 });
    const cancelled = JSON.parse(eventRow({ type: "job.cancelled", job: active, from: "active", cause: null, at: T }).data);
    expect(cancelled.job).not.toHaveProperty("result");
  });

  it("a job's concurrency key is in its snapshot only when it has one: a job without one has exactly the fields it had before groups", () => {
    const before = [
      "tenantId", "id", "queue", "name", "state", "priority", "attempts", "maxAttempts", "backoff", "timeoutMs", "runAt", "createdAt",
      "updatedAt", "startedAt", "finishedAt", "workerId", "leaseExpiresAt", "progress", "lastError", "uniqueKey", "scheduleId",
      "flowId", "flowKey", "terminatedBy", "traceparent",
    ].sort(); // prettier-ignore
    const plain = JSON.parse(eventRow({ type: "job.enqueued", job: job("a"), from: null, cause: null, at: T }).data);
    expect(Object.keys(plain.job).sort()).toEqual(before);
    const keyed = JSON.parse(eventRow({ type: "job.enqueued", job: job("b", { concurrencyKey: "customer:1" }), from: null, cause: null, at: T }).data);
    expect(keyed.job.concurrencyKey).toBe("customer:1");
    expect(Object.keys(keyed.job).sort()).toEqual([...before, "concurrencyKey"].sort());
    expect(jobSnapshot(job("c", { concurrencyKey: "k" }), true)).toMatchObject({ concurrencyKey: "k", result: null });
  });

  it("tags: job.tags_changed with the job (its new tags, its state as before) and what was added and removed; the log keeps both lists", () => {
    const j = job("a", { state: "dead", tags: ["x", "y"] });
    const [e] = eventsFor({ kind: "tags", job: j, added: ["y"], removed: ["z"], at: T + 5 });
    expect(e).toEqual({ type: "job.tags_changed", job: j, from: "dead", cause: null, added: ["y"], removed: ["z"], at: T + 5 });
    expect(busArgs(e!)).toEqual([j, ["y"], ["z"]]);
    const data = JSON.parse(eventRow(e!).data);
    expect(data).toMatchObject({ from: "dead", added: ["y"], removed: ["z"], job: { id: "a", tags: ["x", "y"] } });
    expect(eventRow(e!)).toMatchObject({ type: "job.tags_changed", jobId: "a", orderKey: "job:a", at: T + 5 });
  });

  it("keeps the job's tags; a job without tags has none recorded, as before tags existed (see event-tags.test.ts)", () => {
    const tagged = job("a", { tags: ["customer:42", "spring-sale"] });
    expect(JSON.parse(eventRow({ type: "job.enqueued", job: tagged, from: null, cause: null, at: T }).data).job.tags).toEqual(["customer:42", "spring-sale"]);
    expect(JSON.parse(eventRow({ type: "job.enqueued", job: job("b"), from: null, cause: null, at: T }).data).job).not.toHaveProperty("tags");
  });

  it("has the job, queue and flow of the event, and a key for ordering", () => {
    const j = job("a", { flowId: "f" });
    expect(eventRow({ type: "job.failed", job: j, from: "active", cause: null, error: "e", at: T })).toMatchObject({
      type: "job.failed",
      jobId: "a",
      queue: "q",
      flowId: "f",
      orderKey: "job:a",
      at: T,
    });
    expect(JSON.parse(eventRow({ type: "job.failed", job: j, from: "active", cause: null, error: "e", at: T }).data)).toMatchObject({ error: "e", from: "active" });
    expect(eventRow({ type: "queue.paused", queue: "q", tenantId: DEFAULT_TENANT, at: T })).toEqual({ type: "queue.paused", jobId: null, queue: "q", flowId: null, orderKey: "queue:q", data: '{"queue":"q"}', traceparent: null, at: T });
    const limit: GroupLimit = { tenantId: DEFAULT_TENANT, queue: "q", concurrencyKey: "a:b", limit: 3, createdAt: T, updatedAt: T };
    expect(eventRow({ type: "group.limit_set", limit, previous: 1, at: T })).toEqual({
      type: "group.limit_set",
      jobId: null,
      queue: "q",
      flowId: null,
      orderKey: 'group:["q","a:b"]',
      data: '{"queue":"q","concurrencyKey":"a:b","limit":3,"previousLimit":1}',
      traceparent: null,
      at: T,
    });
    expect(JSON.parse(eventRow({ type: "group.limit_removed", limit, at: T }).data)).toEqual({ queue: "q", concurrencyKey: "a:b", limit: null, previousLimit: 3 });
    expect(eventRow({ type: "flow.failed", outcome: { ...verdict("f", "flow.failed"), reason: "dead", jobId: "a" }, at: T })).toMatchObject({
      jobId: "a",
      flowId: "f",
      orderKey: "flow:f",
    });
    expect(eventRow({ type: "schedule.fired", scheduleId: "s", job: j, at: T })).toMatchObject({ jobId: "a", orderKey: "schedule:s" });
  });

  it("currentEventData: a group event stored before the rename (maxActive, previousMaxActive) in today's shape; anything else as it is", () => {
    const old = { queue: "q", concurrencyKey: "k", maxActive: 3, previousMaxActive: 1 };
    expect(currentEventData("group.limit_set", old)).toEqual({ queue: "q", concurrencyKey: "k", limit: 3, previousLimit: 1 });
    expect(currentEventData("group.limit_removed", { queue: "q", concurrencyKey: "k", maxActive: null, previousMaxActive: 3 })).toEqual({
      queue: "q",
      concurrencyKey: "k",
      limit: null,
      previousLimit: 3,
    });
    const current = { queue: "q", concurrencyKey: "k", limit: 3, previousLimit: null };
    expect(currentEventData("group.limit_set", current)).toBe(current);
    // Another event's data is never touched, whatever its fields.
    const job = { job: { id: "a", maxActive: 1 } };
    expect(currentEventData("job.enqueued", job)).toBe(job);
    expect(currentEventData("queue.paused", { queue: "q", maxActive: 1 })).toEqual({ queue: "q", maxActive: 1 });
    expect(currentEventData("group.limit_set", null)).toBeNull();
  });

  it("carries the job's traceparent on job events and schedule.fired, none on queue and flow events", () => {
    const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const j = job("a", { flowId: "f", traceparent: tp });
    expect(eventRow({ type: "job.completed", job: j, from: "active", cause: null, at: T }).traceparent).toBe(tp);
    expect(eventRow({ type: "schedule.fired", scheduleId: "s", job: j, at: T }).traceparent).toBe(tp);
    expect(eventRow({ type: "job.completed", job: job("b"), from: "active", cause: null, at: T }).traceparent).toBeNull();
    expect(eventRow({ type: "flow.completed", outcome: verdict("f"), at: T }).traceparent).toBeNull();
  });
});

describe("mergeQueueSettings", () => {
  const q = defaultQueue("q", T);

  it("applies the given settings, leaves the rest (undefined means leave it) and sets updatedAt", () => {
    expect(mergeQueueSettings(q, { concurrency: 2, paused: undefined }, T + 1)).toEqual({ ...q, concurrency: 2, updatedAt: T + 1 });
  });

  it("checks the merged settings, so a check that compares two sees the current value of the other", () => {
    const limited = { ...q, rateLimitMax: 5, rateLimitIntervalMs: 100 };
    expect(() => mergeQueueSettings(limited, { rateLimitIntervalMs: 0 }, T)).toThrow(ValidationError);
    expect(mergeQueueSettings(limited, { rateLimitMax: 0, rateLimitIntervalMs: 0 }, T)).toMatchObject({ rateLimitMax: 0, rateLimitIntervalMs: 0 });
    expect(() => mergeQueueSettings(q, { rateLimitMax: 1 }, T)).toThrow("rateLimitIntervalMs is required when rateLimitMax is set");
  });

  it("refuses what no backend can store or that has no meaning", () => {
    for (const patch of [{ concurrency: -1 }, { concurrency: 1.5 }, { rateLimitMax: Number.MAX_SAFE_INTEGER + 2 }, { defaultMaxAttempts: 0 }, { paused: "yes" as unknown as boolean }, { nope: 1 } as object]) {
      expect(() => mergeQueueSettings(q, patch, T)).toThrow(ValidationError);
    }
  });
});
