// Behaviour every Store implementation must have. Run it with describeStoreContract(spec) from a
// *.test.ts file, with a spec from test/store-specs.ts; see sqlite-store.test.ts.
//
// Tests that start operations together (Promise.all) state what must hold whichever of them
// lands first: a backend may run them in any order, or truly at the same time. Only a
// backend-specific test may pin one order.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { Conveyor, MAX_DELAY_MS, MAX_RUN_AT, MAX_TIMEOUT_MS, type BulkExecution } from "../../src/core/conveyor.js";
import { ConflictError, NotFoundError, QuotaExceededError, ValidationError } from "../../src/core/errors.js";
import type { ApiToken, EnqueueRequest, FailurePolicy, GroupLimit, Job, JobFilter, JobState, QueueSettings, Schedule, Webhook, WebhookDelivery } from "../../src/core/types.js";
import { isVisibleToDependent } from "../../src/core/dependencies.js";
import { BULK_ACTIONS, FAILURE_POLICIES, JOB_STATES, LIBRARY_ACTOR, MAX_BULK_BATCH, MAX_FILTER_TAGS, MAX_TAG_LENGTH, MAX_TAGS, PREVIEW_COUNT_CAP, UNFINISHED_STATES, type AuditAction, type BulkAction, type BulkFilter } from "../../src/core/types.js";
import { SCHEMA_VERSION, type ClaimParams, type Store, type TenantStore } from "../../src/storage/store.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import { ManualClock } from "../../src/util/clock.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import type { SQLInputValue } from "node:sqlite";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { raw, writeGroupEventsAsBeforeRename } from "../raw-sql.js";

export type { StoreHarness, StoreSpec } from "../store-specs.js";

export const T = Date.UTC(2026, 0, 5, 12, 0, 0);

let seq = 0;
/** A complete job row. Ids increase with each call, so they sort in creation order. */
export function makeJob(over: Partial<Job> = {}): Job {
  seq++;
  return {
    tenantId: DEFAULT_TENANT,
    id: `job-${String(seq).padStart(8, "0")}`,
    queue: "q",
    name: "n",
    payload: null,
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

export function makeQueue(over: Partial<QueueSettings> = {}): QueueSettings {
  return {
    name: "q",
    paused: false,
    concurrency: 0,
    rateLimitMax: 0,
    rateLimitIntervalMs: 0,
    defaultMaxAttempts: 3,
    breaker: null,
    hours: null,
    createdAt: T,
    updatedAt: T,
    ...over,
  };
}

export function makeSchedule(over: Partial<Schedule> = {}): Schedule {
  seq++;
  return {
    tenantId: DEFAULT_TENANT,
    id: `sched-${seq}`,
    name: `schedule-${seq}`,
    queue: "q",
    jobName: "n",
    payload: null,
    cron: "* * * * *",
    timezone: "UTC",
    enabled: true,
    overlap: "allow",
    concurrencyKey: null,
    nextRunAt: T,
    lastRunAt: null,
    lastJobId: null,
    createdAt: T,
    updatedAt: T,
    tags: [],
    ...over,
  };
}

export function makeWebhook(over: Partial<Webhook> = {}): Webhook {
  seq++;
  return {
    tenantId: DEFAULT_TENANT,
    id: `hook-${seq}`,
    url: "https://example.test/hook",
    secret: "whsec_x",
    events: ["*"],
    queues: [],
    tags: [],
    tagMatch: "all",
    enabled: true,
    createdAt: T,
    previousSecret: null,
    previousSecretExpiresAt: null,
    ...over,
  };
}

export function makeDelivery(webhookId: string, over: Partial<WebhookDelivery> = {}): WebhookDelivery {
  seq++;
  return {
    id: `delivery-${seq}`,
    webhookId,
    event: "job.completed",
    body: '{"a":1}',
    status: "pending",
    attempts: 0,
    lastStatusCode: null,
    lastError: null,
    nextAttemptAt: T,
    createdAt: T,
    updatedAt: T,
    eventUid: null,
    orderKey: null,
    seq: null,
    traceparent: null,
    ...over,
  };
}

export function makeToken(over: Partial<ApiToken> = {}): ApiToken {
  seq++;
  return {
    tenantId: DEFAULT_TENANT,
    id: `token-${seq}`,
    name: `t${seq}`,
    hash: `hash-${seq}`,
    scopes: ["jobs:read"],
    createdAt: T,
    lastUsedAt: null,
    revokedAt: null,
    expiresAt: null,
    replacedBy: null,
    ...over,
  };
}

/** A store result without its recorded events (the event contract, outbox-contract.ts, checks those). */
export function bare<T extends { events: unknown }>(result: T | undefined): Omit<T, "events"> | undefined {
  if (result === undefined) return undefined;
  const { events: _events, ...rest } = result;
  return rest;
}

export function describeStoreContract(spec: StoreSpec): void {
  describe(`Store contract: ${spec.name}`, () => {
    let h: StoreHarness;
    /** The store itself: migrations and the sweeps across tenants. */
    let system: Store;
    /** The default tenant's view: every other call, as before tenants. */
    let store: TenantStore;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);

    afterAll(async () => {
      await spec.teardown?.();
    });

    beforeEach(async () => {
      h = await spec.create();
      system = h.store;
      store = system.forTenant(DEFAULT_TENANT);
      await system.migrate();
    });

    afterEach(async () => {
      await h.cleanup();
    });

    /** Insert jobs and return them. */
    async function insert(...jobs: Job[]): Promise<Job[]> {
      for (const j of jobs) await store.insertJob(j);
      return jobs;
    }

    async function get(id: string): Promise<Job> {
      const j = await store.getJob(id);
      expect(j, `job ${id}`).toBeDefined();
      return j!;
    }

    describe("migrate", () => {
      it("returns the schema version and is idempotent", async () => {
        const [job] = await insert(makeJob());
        expect(await system.migrate()).toBe(SCHEMA_VERSION);
        expect(await system.migrate()).toBe(SCHEMA_VERSION);
        expect(await store.getJob(job!.id)).toEqual(job);
      });
    });

    describe("insertJob / getJob", () => {
      it("round-trips every field", async () => {
        const job = makeJob({
          queue: "emails",
          name: "send",
          payload: { to: "ä@example.test", n: [1, 2.5, -3], nested: { ok: true, none: null }, emoji: "📨" },
          state: "active",
          priority: -1000,
          attempts: 2,
          maxAttempts: 7,
          backoff: { type: "exponential", baseMs: 100, maxMs: 1000, jitter: false },
          timeoutMs: 1500,
          runAt: T + 1,
          createdAt: T - 2,
          updatedAt: T + 3,
          startedAt: T + 4,
          finishedAt: T + 5,
          workerId: "host:1:abc",
          leaseToken: "lease-1",
          leaseExpiresAt: T + 30_000,
          progress: 0.25,
          result: { ok: [1, "two"] },
          lastError: "previous failure",
          uniqueKey: "user:1",
          scheduleId: "sched-1",
          flowId: "flow-1",
          flowKey: "resize",
          terminatedBy: "job-parent",
        });
        await store.insertJob(job);
        expect(await store.getJob(job.id)).toEqual(job);
      });

      it("round-trips scalar payloads and results", async () => {
        for (const payload of ["text", 0, false, [], null]) {
          const job = makeJob({ payload, result: payload === null ? null : payload });
          await store.insertJob(job);
          expect(await get(job.id)).toMatchObject({ payload, result: payload });
        }
      });

      it("stores an undefined payload as null", async () => {
        const job = makeJob({ payload: undefined as never });
        await store.insertJob(job);
        expect((await get(job.id)).payload).toBeNull();
      });

      it("returns undefined for an unknown id", async () => {
        expect(await store.getJob("nope")).toBeUndefined();
      });

      it("rejects a duplicate id", async () => {
        const job = makeJob();
        await store.insertJob(job);
        await expect(store.insertJob({ ...job })).rejects.toThrow();
      });
    });

    describe("insertJobs", () => {
      it("inserts all the jobs and events together", async () => {
        const jobs = [makeJob(), makeJob({ queue: "other" })];
        await store.insertJobs(jobs, [
          { jobId: jobs[0]!.id, type: "enqueued", data: { state: "waiting" }, at: T },
          { jobId: jobs[1]!.id, type: "enqueued", data: null, at: T + 1 },
        ]);
        for (const j of jobs) expect(await store.getJob(j.id)).toEqual(j);
        expect((await store.listJobEvents(jobs[1]!.id)).map((e) => [e.type, e.data, e.at])).toEqual([["enqueued", null, T + 1]]);
      });

      it("accepts an empty batch", async () => {
        await store.insertJobs([], []);
        expect((await store.listJobs({})).items).toEqual([]);
      });

      it("stores nothing if a job fails to insert part-way", async () => {
        const [existing] = await insert(makeJob());
        const batch = [makeJob(), makeJob(), { ...makeJob(), id: existing!.id }, makeJob()];
        await expect(store.insertJobs(batch, [])).rejects.toThrow();
        expect((await store.listJobs({})).items.map((j) => j.id)).toEqual([existing!.id]);
      });

      it("stores nothing if an event fails to insert", async () => {
        const jobs = [makeJob(), makeJob()];
        await expect(
          store.insertJobs(jobs, [
            { jobId: jobs[0]!.id, type: "enqueued", data: null, at: T },
            { jobId: "not-a-job", type: "enqueued", data: null, at: T },
          ]),
        ).rejects.toThrow();
        expect((await store.listJobs({})).items).toEqual([]);
        expect(await store.listJobEvents(jobs[0]!.id)).toEqual([]);
      });

      it("keeps working normally after a failed batch", async () => {
        const dup = makeJob();
        await expect(store.insertJobs([dup, { ...dup }], [])).rejects.toThrow();
        const ok = makeJob();
        await store.insertJobs([ok], []);
        await store.insertJob(makeJob());
        expect((await store.listJobs({})).items).toHaveLength(2);
      });
    });

    describe("insertJobs and unique keys", () => {
      const enqueued = (job: Job) => ({ jobId: job.id, type: "enqueued", data: null, at: T });
      const eventsOf = async (id: string) => (await store.listJobEvents(id)).map((e) => e.type);

      it("returns the unfinished job holding the key instead of inserting, and drops its events", async () => {
        for (const state of ["blocked", "delayed", "waiting", "active"] as JobState[]) {
          const [holder] = await insert(makeJob({ uniqueKey: `k-${state}`, state }));
          const dup = makeJob({ uniqueKey: `k-${state}`, payload: { other: true } });
          expect(await store.insertJobs([dup], [enqueued(dup)])).toEqual({ jobs: [holder], settled: [], events: [] });
          expect(await store.getJob(dup.id)).toBeUndefined();
          expect(await eventsOf(dup.id)).toEqual([]);
        }
      });

      it("inserts when only finished jobs, other queues or other keys hold it", async () => {
        await insert(
          makeJob({ uniqueKey: "k", state: "completed" }),
          makeJob({ uniqueKey: "k", state: "dead" }),
          makeJob({ uniqueKey: "k", state: "cancelled" }),
          makeJob({ uniqueKey: "k", queue: "other" }),
          makeJob({ uniqueKey: "k2" }),
        );
        const job = makeJob({ uniqueKey: "k" });
        expect(bare(await store.insertJobs([job], [enqueued(job)]))).toEqual({ jobs: [job], settled: [] });
        expect(await get(job.id)).toEqual(job);
        expect(await eventsOf(job.id)).toEqual(["enqueued"]);
      });

      it("de-duplicates within the batch, keeping the first, and still inserts the rest", async () => {
        const first = makeJob({ uniqueKey: "k" });
        const again = makeJob({ uniqueKey: "k" });
        const other = makeJob();
        const stored = await store.insertJobs([first, again, other], [enqueued(first), enqueued(again), enqueued(other)]);
        expect(stored.jobs).toEqual([first, first, other]);
        expect(await store.getJob(again.id)).toBeUndefined();
        expect(await eventsOf(first.id)).toEqual(["enqueued"]);
        expect(await eventsOf(other.id)).toEqual(["enqueued"]);
      });

      it("drops the dependency edges of a job that was not inserted", async () => {
        const [parent, holder] = await insert(makeJob(), makeJob({ uniqueKey: "k" }));
        const dup = makeJob({ uniqueKey: "k", state: "blocked" });
        const res = await store.insertJobs([dup], [enqueued(dup)], [{ childId: dup.id, parentId: parent!.id, onFailure: "fail" }]);
        expect(res).toEqual({ jobs: [holder], settled: [], events: [] });
        expect(await store.listDependencies(dup.id)).toEqual([]);
        expect(await store.getJob(dup.id)).toBeUndefined();
      });

      // A blocked job holds its key too: it can become waiting at any moment.
      it("keeps a blocked job's key held until it finishes", async () => {
        const parent = makeJob();
        const kid = makeJob({ uniqueKey: "k", state: "blocked" });
        await store.insertJobs([parent, kid], [], [{ childId: kid.id, parentId: parent.id, onFailure: "fail" }]);
        const dup = makeJob({ uniqueKey: "k" });
        expect((await store.insertJobs([dup], [])).jobs[0]!.id).toBe(kid.id);
        await expect(store.insertJob(makeJob({ uniqueKey: "k" }))).rejects.toThrow();
      });

      it("keys finished jobs' new copies independently: a job inserted as finished is not checked", async () => {
        await insert(makeJob({ uniqueKey: "k" }));
        const finished = makeJob({ uniqueKey: "k", state: "completed" });
        expect(bare(await store.insertJobs([finished], []))).toEqual({ jobs: [finished], settled: [] });
      });
    });

    describe("listJobs", () => {
      it("lists newest first (by id), 50 by default", async () => {
        const jobs = await insert(...Array.from({ length: 60 }, () => makeJob()));
        const page = await store.listJobs({});
        expect(page.items).toHaveLength(50);
        expect(page.items[0]!.id).toBe(jobs[59]!.id);
        expect(page.items.map((j) => j.id)).toEqual(jobs.slice(10).reverse().map((j) => j.id));
      });

      it("filters by queue, state, name and schedule, combined with AND", async () => {
        const [match] = await insert(
          makeJob({ queue: "a", state: "dead", name: "x", scheduleId: "s" }),
          makeJob({ queue: "b", state: "dead", name: "x", scheduleId: "s" }),
          makeJob({ queue: "a", state: "waiting", name: "x", scheduleId: "s" }),
          makeJob({ queue: "a", state: "dead", name: "y", scheduleId: "s" }),
          makeJob({ queue: "a", state: "dead", name: "x", scheduleId: "t" }),
        );
        const page = await store.listJobs({ queue: "a", state: "dead", name: "x", scheduleId: "s" });
        expect(page.items.map((j) => j.id)).toEqual([match!.id]);
        expect((await store.listJobs({ queue: "a" })).items).toHaveLength(4);
        expect((await store.listJobs({ state: "dead" })).items).toHaveLength(4);
      });

      it("pages through everything exactly once with nextCursor", async () => {
        const jobs = await insert(...Array.from({ length: 23 }, () => makeJob()));
        const seen: string[] = [];
        let cursor: string | undefined;
        for (let i = 0; i < 10; i++) {
          const page = await store.listJobs({ limit: 5, cursor });
          seen.push(...page.items.map((j) => j.id));
          if (!page.nextCursor) break;
          expect(page.nextCursor).toBe(page.items[page.items.length - 1]!.id);
          cursor = page.nextCursor;
        }
        expect(seen).toEqual(jobs.map((j) => j.id).reverse());
      });

      it("has no next page when the last page is exactly full", async () => {
        await insert(...Array.from({ length: 10 }, () => makeJob()));
        const first = await store.listJobs({ limit: 5 });
        const second = await store.listJobs({ limit: 5, cursor: first.nextCursor! });
        expect(second.items).toHaveLength(5);
        expect(second.nextCursor).toBeNull();
      });

      it("clamps the limit to 1..500", async () => {
        // One insertJobs call, not 505 insertJob transactions: those took 5-7 s alone on the
        // PostgreSQL server (before and after the event log) and timed out in a loaded full run.
        await store.insertJobs(Array.from({ length: 505 }, () => makeJob()), []);
        expect((await store.listJobs({ limit: 0 })).items).toHaveLength(1);
        expect((await store.listJobs({ limit: -5 })).items).toHaveLength(1);
        expect((await store.listJobs({ limit: 10_000 })).items).toHaveLength(500);
      });

      it("returns an empty page when nothing matches", async () => {
        expect(await store.listJobs({ queue: "none" })).toEqual({ items: [], nextCursor: null });
      });
    });

    describe("countJobs / countActive / oldestWaiting", () => {
      it("counts by state, per queue or overall, with zeros for empty states", async () => {
        await insert(
          makeJob({ queue: "a", state: "waiting" }),
          makeJob({ queue: "a", state: "waiting" }),
          makeJob({ queue: "a", state: "active" }),
          makeJob({ queue: "b", state: "dead" }),
        );
        const zero = Object.fromEntries(JOB_STATES.map((s) => [s, 0]));
        expect(await store.countJobs("a")).toEqual({ ...zero, waiting: 2, active: 1 });
        expect(await store.countJobs()).toEqual({ ...zero, waiting: 2, active: 1, dead: 1 });
        expect(await store.countJobs("none")).toEqual(zero);
      });

      it("counts active jobs in one queue", async () => {
        await insert(makeJob({ state: "active" }), makeJob({ state: "active" }), makeJob({ state: "waiting" }), makeJob({ queue: "b", state: "active" }));
        expect(await store.countActive("q")).toBe(2);
        expect(await store.countActive("none")).toBe(0);
      });

      it("reports the earliest run_at among waiting jobs only", async () => {
        expect(await store.oldestWaiting("q")).toBeNull();
        await insert(
          makeJob({ state: "waiting", runAt: T + 50 }),
          makeJob({ state: "waiting", runAt: T + 10 }),
          makeJob({ state: "delayed", runAt: T - 100 }),
          makeJob({ state: "active", runAt: T - 100 }),
          makeJob({ queue: "b", state: "waiting", runAt: T - 100 }),
        );
        expect(await store.oldestWaiting("q")).toBe(T + 10);
      });
    });

    describe("claimNext", () => {
      let tokens = 0;
      const claim = (over: Partial<ClaimParams> = {}) =>
        store.claimNext({ queues: ["q"], workerId: "w1", leaseToken: `tok-${++tokens}`, leaseExpiresAt: T + 1000, now: T, ...over }).then((r) => r?.job);

      it("refuses a claim naming more than 100 queues before taking any lock, leaving the jobs waiting", async () => {
        const [j] = await insert(makeJob({ queue: "q0" }));
        const many = Array.from({ length: 101 }, (_, i) => `q${i}`);
        await expect(claim({ queues: many })).rejects.toThrow(new ValidationError("a claim can name at most 100 queues"));
        expect((await get(j!.id)).state).toBe("waiting");
        expect(await claim({ queues: many.slice(0, 100) })).toMatchObject({ id: j!.id });
      });

      it("leases the job, counts the attempt and records the claim", async () => {
        const [j] = await insert(makeJob({ attempts: 1, progress: 0.7 }));
        const leased = await claim({ workerId: "w9", leaseToken: "tok", leaseExpiresAt: T + 1000, now: T + 5 });
        expect(leased).toMatchObject({
          id: j!.id,
          state: "active",
          attempts: 2,
          workerId: "w9",
          leaseToken: "tok",
          leaseExpiresAt: T + 1000,
          startedAt: T + 5,
          updatedAt: T + 5,
          progress: 0,
        });
        expect(await get(j!.id)).toEqual(leased);
        const events = await store.listJobEvents(j!.id);
        expect(events.map(({ type, data, at }) => ({ type, data, at }))).toEqual([
          { type: "claimed", data: { workerId: "w9", attempt: 2 }, at: T + 5 },
        ]);
      });

      it("only considers waiting jobs that are due, in the given queues", async () => {
        const others = await insert(
          makeJob({ state: "delayed", runAt: T - 1 }),
          makeJob({ state: "active", runAt: T - 1, leaseToken: "held" }),
          makeJob({ state: "completed", runAt: T - 1 }),
          makeJob({ state: "waiting", runAt: T + 1 }),
          makeJob({ state: "waiting", queue: "other", runAt: T - 1 }),
        );
        expect(await claim()).toBeUndefined();
        for (const j of others) expect(await get(j.id)).toEqual(j);
        const [due] = await insert(makeJob({ runAt: T }));
        expect((await claim())?.id).toBe(due!.id);
      });

      it("orders by priority (high first), then run_at, then id", async () => {
        const [low, , , high, earlyTie, lateTie] = await insert(
          makeJob({ priority: -5, runAt: T - 100 }),
          makeJob({ priority: 0, runAt: T - 3 }),
          makeJob({ priority: 0, runAt: T - 2 }),
          makeJob({ priority: 10, runAt: T }),
          makeJob({ priority: 5, runAt: T - 1 }),
          makeJob({ priority: 5, runAt: T - 1 }),
        );
        const order: string[] = [];
        for (let c = await claim(); c; c = await claim()) order.push(c.id);
        expect(order[0]).toBe(high!.id);
        expect(order.slice(1, 3)).toEqual([earlyTie!.id, lateTie!.id]);
        expect(order[order.length - 1]).toBe(low!.id);
        expect(order).toHaveLength(6);
      });

      it("searches across several queues and honours exclude", async () => {
        const [a, b] = await insert(makeJob({ queue: "a", priority: 1 }), makeJob({ queue: "b" }));
        expect(await claim({ queues: [] })).toBeUndefined();
        expect(await claim({ queues: ["a", "b"], exclude: ["a", "b"] })).toBeUndefined();
        expect((await claim({ queues: ["a", "b"], exclude: ["a"] }))?.id).toBe(b!.id);
        expect((await claim({ queues: ["a", "b"] }))?.id).toBe(a!.id);
      });

      it("skips paused queues", async () => {
        await store.updateQueue("a", { paused: true }, T);
        const [, b] = await insert(makeJob({ queue: "a", priority: 10 }), makeJob({ queue: "b" }));
        expect(await claim({ queues: ["a"] })).toBeUndefined();
        expect((await claim({ queues: ["a", "b"] }))?.id).toBe(b!.id);
      });

      it("keeps each queue within its concurrency limit (0 means no limit)", async () => {
        await store.updateQueue("a", { concurrency: 2 }, T);
        await store.updateQueue("b", { concurrency: 0 }, T);
        await insert(makeJob({ queue: "a", state: "active", leaseToken: "held" }));
        await insert(...Array.from({ length: 3 }, () => makeJob({ queue: "a", priority: 1 })));
        await insert(...Array.from({ length: 3 }, () => makeJob({ queue: "b" })));
        expect((await claim({ queues: ["a", "b"] }))?.queue).toBe("a"); // 2 active in a now
        const rest = [await claim({ queues: ["a", "b"] }), await claim({ queues: ["a", "b"] }), await claim({ queues: ["a", "b"] })];
        expect(rest.map((j) => j?.queue)).toEqual(["b", "b", "b"]);
        expect(await claim({ queues: ["a", "b"] })).toBeUndefined();
        expect(await store.countActive("a")).toBe(2);
      });

      // Regression (was KB-11): activating a job did not check that it was still waiting, so a
      // second claim of the same candidate re-leased a job another worker already held.
      it("never leases a job that another worker holds", async () => {
        const [held] = await insert(makeJob({ state: "active", workerId: "w1", leaseToken: "first", attempts: 1 }));
        expect(await claim({ workerId: "w2" })).toBeUndefined();
        expect(await get(held!.id)).toEqual(held);
      });

      it("leases each job once when claims run concurrently", async () => {
        const jobs = await insert(...Array.from({ length: 5 }, () => makeJob()));
        const leased = await Promise.all(Array.from({ length: 8 }, (_, i) => claim({ workerId: `w${i}` })));
        const ids = leased.filter((j) => j !== undefined).map((j) => j.id);
        expect(ids.toSorted()).toEqual(jobs.map((j) => j.id).toSorted());
        for (const j of jobs) expect((await get(j.id)).attempts).toBe(1);
      });
    });

    describe("lease lifecycle", () => {
      it("extendLease moves the expiry of the lease", async () => {
        const [j] = await insert(makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T }));
        expect(await store.extendLease(j!.id, "tok", T + 5000, T + 1)).toBe(true);
        expect(await get(j!.id)).toMatchObject({ leaseExpiresAt: T + 5000, updatedAt: T + 1 });
      });

      it("updateProgress stores the progress", async () => {
        const [j] = await insert(makeJob({ state: "active", leaseToken: "tok" }));
        expect(await store.updateProgress(j!.id, "tok", 0.42, T + 9)).toBe(true);
        expect(await get(j!.id)).toMatchObject({ progress: 0.42, updatedAt: T + 9 });
      });

      it("completeJob records the result and clears the lease and error", async () => {
        const [j] = await insert(makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 1, lastError: "earlier", workerId: "w1" }));
        const res = await store.completeJob(j!.id, "tok", { sum: 5 }, T + 10);
        expect(bare(res)).toEqual({ job: await get(j!.id), from: "active", dependents: [], flowOutcomes: [] });
        expect(await get(j!.id)).toMatchObject({
          state: "completed",
          result: { sum: 5 },
          finishedAt: T + 10,
          updatedAt: T + 10,
          progress: 1,
          leaseToken: null,
          leaseExpiresAt: null,
          lastError: null,
          workerId: "w1",
        });
      });

      it("completeJob stores a missing result as null", async () => {
        const [a, b] = await insert(makeJob({ state: "active", leaseToken: "a" }), makeJob({ state: "active", leaseToken: "b" }));
        await store.completeJob(a!.id, "a", null, T);
        await store.completeJob(b!.id, "b", undefined as never, T);
        expect((await get(a!.id)).result).toBeNull();
        expect((await get(b!.id)).result).toBeNull();
      });

      it("scheduleRetry delays the job and releases the lease", async () => {
        const [j] = await insert(makeJob({ state: "active", attempts: 1, workerId: "w1", leaseToken: "tok", leaseExpiresAt: T + 1 }));
        expect((await store.scheduleRetry(j!.id, "tok", "boom", T + 2000, T))?.job.state).toBe("delayed");
        expect(await get(j!.id)).toMatchObject({
          state: "delayed",
          runAt: T + 2000,
          lastError: "boom",
          updatedAt: T,
          attempts: 1,
          workerId: null,
          leaseToken: null,
          leaseExpiresAt: null,
        });
      });

      it("markDead finishes the job with the error", async () => {
        const [j] = await insert(makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 1 }));
        expect((await store.markDead(j!.id, "tok", "gave up", T + 3))?.from).toBe("active");
        expect(await get(j!.id)).toMatchObject({ state: "dead", lastError: "gave up", finishedAt: T + 3, leaseToken: null, leaseExpiresAt: null });
      });

      // A worker whose lease was taken away (expired and requeued, cancelled, or claimed by
      // another worker) must not be able to change the job.
      describe.each<[string, (id: string, token: string) => Promise<unknown>]>([
        ["extendLease", (id, t) => store.extendLease(id, t, T + 5000, T + 1)],
        ["updateProgress", (id, t) => store.updateProgress(id, t, 0.5, T + 1)],
        ["completeJob", (id, t) => store.completeJob(id, t, { late: true }, T + 1)],
        ["scheduleRetry", (id, t) => store.scheduleRetry(id, t, "late", T + 2000, T + 1)],
        ["markDead", (id, t) => store.markDead(id, t, "late", T + 1)],
        ["releaseLease", (id, t) => store.releaseLease(id, t, T + 1)],
      ])("%s without the lease", (_name, call) => {
        // The lease calls return false and the transitions undefined; either way, no change.
        const changed = async (id: string, token: string) => Boolean(await call(id, token));

        it("changes nothing when another lease token holds the job", async () => {
          const [j] = await insert(makeJob({ state: "active", attempts: 1, workerId: "w2", leaseToken: "current", leaseExpiresAt: T + 1000 }));
          expect(await changed(j!.id, "stale")).toBe(false);
          expect(await get(j!.id)).toEqual(j);
        });

        it("changes nothing when the job is no longer active", async () => {
          const jobs = await insert(
            makeJob({ state: "waiting", attempts: 1 }),
            makeJob({ state: "completed", finishedAt: T }),
            makeJob({ state: "cancelled", leaseToken: "tok", finishedAt: T }),
            // Not a state the broker leaves behind, but the token alone must not be enough.
            makeJob({ state: "delayed", leaseToken: "tok", runAt: T + 10 }),
          );
          for (const j of jobs) {
            expect(await changed(j.id, "tok")).toBe(false);
            expect(await get(j.id)).toEqual(j);
          }
        });

        it("changes nothing for a job that does not exist", async () => {
          expect(await changed("nope", "tok")).toBe(false);
        });
      });

      it("a leased transition succeeds for the holder of the lease", async () => {
        const ops = [
          (id: string, tok: string) => store.completeJob(id, tok, { r: 1 }, T + 1),
          (id: string, tok: string) => store.scheduleRetry(id, tok, "e", T + 100, T + 1),
          (id: string, tok: string) => store.markDead(id, tok, "e", T + 1),
          (id: string, tok: string) => store.releaseLease(id, tok, T + 1),
        ];
        for (const op of ops) {
          const [active] = await insert(makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T }));
          expect((await op(active!.id, "tok"))?.from).toBe("active");
        }
      });

      const eventsOf = async (id: string) => (await store.listJobEvents(id)).map(({ type, data, at }) => ({ type, data, at }));

      it("cancelJob cancels a blocked, delayed, waiting or active job, clears its lease and records it", async () => {
        for (const state of ["blocked", "delayed", "waiting", "active"] as JobState[]) {
          const [j] = await insert(makeJob({ state, leaseToken: state === "active" ? "tok" : null, leaseExpiresAt: state === "active" ? T + 1 : null }));
          expect((await store.cancelJob(j!.id, T + 4))?.from).toBe(state);
          expect(await get(j!.id)).toMatchObject({ state: "cancelled", finishedAt: T + 4, updatedAt: T + 4, leaseToken: null, leaseExpiresAt: null });
          expect(await eventsOf(j!.id)).toEqual([{ type: "cancelled", data: { previousState: state }, at: T + 4 }]);
        }
        expect(await store.cancelJob("nope", T)).toBeUndefined();
      });

      // Regression (was KB-13): cancelJob updated by id only, so a cancel that raced a
      // completion turned a completed job into a cancelled one.
      it("cancelJob leaves a job that already finished alone [KB-13]", async () => {
        const finished = await insert(
          makeJob({ state: "completed", result: { ok: 1 }, finishedAt: T }),
          makeJob({ state: "dead", lastError: "boom", finishedAt: T }),
          makeJob({ state: "cancelled", finishedAt: T }),
        );
        for (const j of finished) {
          expect(await store.cancelJob(j.id, T + 1)).toBeUndefined();
          expect(await get(j.id)).toEqual(j);
          expect(await eventsOf(j.id)).toEqual([]);
        }
      });

      it("retryJob puts a dead or cancelled job back to waiting, due now, with no attempts used", async () => {
        for (const state of ["dead", "cancelled"] as JobState[]) {
          const [j] = await insert(makeJob({ state, attempts: 3, finishedAt: T, runAt: T - 500, lastError: "boom", workerId: "w1" }));
          expect((await store.retryJob(j!.id, T + 7))?.from).toBe(state);
          expect(await get(j!.id)).toMatchObject({ state: "waiting", attempts: 0, runAt: T + 7, updatedAt: T + 7, finishedAt: null, workerId: null });
          expect(await eventsOf(j!.id)).toEqual([{ type: "retried", data: { previousState: state, state: "waiting" }, at: T + 7 }]);
        }
        expect(await store.retryJob("nope", T)).toBeUndefined();
      });

      it("retryJob leaves every other job alone", async () => {
        const others = await insert(
          makeJob({ state: "delayed", runAt: T + 100 }),
          makeJob({ state: "waiting", attempts: 1 }),
          makeJob({ state: "active", attempts: 2, workerId: "w2", leaseToken: "tok", leaseExpiresAt: T + 1000 }),
          makeJob({ state: "completed", finishedAt: T }),
        );
        for (const j of others) {
          expect(await store.retryJob(j.id, T + 1)).toBeUndefined();
          expect(await get(j.id)).toEqual(j);
          expect(await eventsOf(j.id)).toEqual([]);
        }
      });

      // The unique key's unfinished holder (a newer job) refuses the retry: the job coming back
      // would be a second unfinished job with the key.
      it("retryJob refuses a job whose unique key an unfinished job holds, and changes nothing", async () => {
        for (const state of ["blocked", "delayed", "waiting", "active"] as JobState[]) {
          const [old] = await insert(makeJob({ state: "dead", uniqueKey: `k-${state}`, finishedAt: T }));
          const [holder] = await insert(makeJob({ state, uniqueKey: `k-${state}` }));
          await expect(store.retryJob(old!.id, T + 1)).rejects.toThrow(
            new ConflictError(`job ${old!.id} cannot be retried: job ${holder!.id} with the same unique key "k-${state}" is unfinished`),
          );
          expect(await get(old!.id)).toEqual(old);
          expect(await eventsOf(old!.id)).toEqual([]);
        }
      });

      describe("expireLease", () => {
        const lease = { leaseToken: "tok", leaseExpiresAt: T - 1 };
        const expiredJob = () => makeJob({ state: "active", attempts: 2, workerId: "w1", ...lease });

        it("schedules a retry: delayed until retryAt, lease and worker cleared, event recorded", async () => {
          const [j] = await insert(expiredJob());
          const res = await store.expireLease({ id: j!.id, ...lease, now: T, error: "lease expired", retryAt: T + 500, event: { outcome: "retry" } });
          expect(bare(res)).toEqual({ job: await get(j!.id), from: "active", dependents: [], flowOutcomes: [] });
          expect(await get(j!.id)).toMatchObject({
            state: "delayed",
            runAt: T + 500,
            lastError: "lease expired",
            updatedAt: T,
            attempts: 2,
            workerId: null,
            leaseToken: null,
            leaseExpiresAt: null,
          });
          expect(await eventsOf(j!.id)).toEqual([{ type: "lease_expired", data: { outcome: "retry" }, at: T }]);
        });

        it("moves the job to dead when retryAt is null", async () => {
          const [j] = await insert(expiredJob());
          const res = await store.expireLease({ id: j!.id, ...lease, now: T, error: "lease expired twice", retryAt: null, event: null });
          expect(res?.job.state).toBe("dead");
          expect(await get(j!.id)).toMatchObject({ state: "dead", lastError: "lease expired twice", finishedAt: T, leaseToken: null, leaseExpiresAt: null, workerId: "w1" });
        });

        // Regression (was KB-1): a job that kept expiring was requeued forever, so its
        // dependents stayed blocked. Dying here goes through the same settling as markDead.
        it("settles the dependents of a job that goes to dead, like markDead", async () => {
          const [j] = await insert(expiredJob());
          const kid = makeJob({ state: "blocked" });
          await store.insertJobs([kid], [], [{ childId: kid.id, parentId: j!.id, onFailure: "fail" }]);
          const res = await store.expireLease({ id: j!.id, ...lease, now: T, error: "lease expired twice", retryAt: null, event: null });
          expect(res?.dependents.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([[kid.id, "cancelled", j!.id]]);
          expect(await get(kid.id)).toMatchObject({ state: "cancelled", terminatedBy: j!.id });
        });

        it("changes nothing unless the job still has exactly the lease that was read", async () => {
          const changedSince = await insert(
            makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 1000 }), // renewed by a heartbeat
            makeJob({ state: "active", leaseToken: "other", leaseExpiresAt: T - 1 }), // claimed again
            makeJob({ state: "completed", finishedAt: T }),
            makeJob({ state: "delayed", leaseToken: "tok", leaseExpiresAt: T - 1 }), // failed (odd leftovers)
            makeJob({ state: "cancelled", finishedAt: T }),
          );
          for (const j of changedSince) {
            expect(await store.expireLease({ id: j.id, ...lease, now: T, error: "x", retryAt: T + 1, event: null })).toBeUndefined();
            expect(await get(j.id)).toEqual(j);
            expect(await eventsOf(j.id)).toEqual([]);
          }
          expect(await store.expireLease({ id: "nope", ...lease, now: T, error: "x", retryAt: T + 1, event: null })).toBeUndefined();
        });

        it("reaps an expired active job that has no lease token", async () => {
          const [j] = await insert(makeJob({ state: "active", leaseToken: null, leaseExpiresAt: T - 1 }));
          const res = await store.expireLease({ id: j!.id, leaseToken: null, leaseExpiresAt: T - 1, now: T, error: "x", retryAt: T + 1, event: null });
          expect(res?.job.state).toBe("delayed");
        });

        it("ends a lease only once: of two reapers at the same moment, one ends it", async () => {
          const [j] = await insert(expiredJob());
          const params = { id: j!.id, ...lease, now: T, error: "x", retryAt: T + 1, event: null };
          const results = await Promise.all([store.expireLease(params), store.expireLease(params)]);
          const winners = results.filter((r) => r !== undefined);
          expect(winners).toHaveLength(1);
          // The stored row is the one the winner reported.
          expect(await get(j!.id)).toEqual(winners[0]!.job);
          expect(winners[0]!.job).toMatchObject({ state: "delayed", runAt: T + 1, leaseToken: null });
          expect(await eventsOf(j!.id)).toHaveLength(1);
        });
      });

      it("findExpiredLeases returns active jobs whose lease ended before now, oldest first", async () => {
        const [late, early] = await insert(
          makeJob({ state: "active", leaseExpiresAt: T - 10 }),
          makeJob({ state: "active", leaseExpiresAt: T - 20 }),
          makeJob({ state: "active", leaseExpiresAt: T }), // expires exactly now: not yet
          makeJob({ state: "active", leaseExpiresAt: T + 10 }),
          makeJob({ state: "waiting", leaseExpiresAt: T - 50 }),
        );
        expect((await system.findExpiredLeases(T, 10)).map((j) => j.id)).toEqual([early!.id, late!.id]);
        expect((await system.findExpiredLeases(T, 1)).map((j) => j.id)).toEqual([early!.id]);
      });

      // Releasing is a clean hand-back, not a failure, so the attempt it used is given back.
      it("releaseLease makes the job waiting again and gives back the attempt", async () => {
        const [j] = await insert(makeJob({ runAt: T - 100 }));
        await store.claimNext({ queues: ["q"], workerId: "w1", leaseToken: "tok", leaseExpiresAt: T + 1000, now: T });
        expect((await store.releaseLease(j!.id, "tok", T + 1))?.from).toBe("active");
        expect(await get(j!.id)).toMatchObject({
          state: "waiting",
          attempts: 0,
          updatedAt: T + 1,
          workerId: null,
          leaseToken: null,
          leaseExpiresAt: null,
          runAt: T - 100, // keeps its place in the queue
        });
      });

      it("releaseLease never takes attempts below zero", async () => {
        const [j] = await insert(makeJob({ state: "active", attempts: 0, leaseToken: "tok" }));
        await store.releaseLease(j!.id, "tok", T);
        expect((await get(j!.id)).attempts).toBe(0);
      });
    });

    describe("dependencies", () => {
      /** A leased, running job. */
      const running = (over: Partial<Job> = {}) => makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 1000, attempts: 1, ...over });

      type Dep = string | [string, FailurePolicy];
      /** Insert a blocked job that depends on `deps` (default policy fail). */
      async function child(deps: Dep[], over: Partial<Job> = {}) {
        const job = makeJob({ state: "blocked", ...over });
        const { settled } = await store.insertJobs(
          [job],
          [],
          deps.map((d) => (typeof d === "string" ? { childId: job.id, parentId: d, onFailure: "fail" } : { childId: job.id, parentId: d[0], onFailure: d[1] })),
        );
        return { id: job.id, settled };
      }

      const events = async (id: string) => (await store.listJobEvents(id)).map((e) => [e.type, e.data]);
      const states = async (...ids: string[]) => Promise.all(ids.map(async (id) => (await get(id)).state));

      describe("insertJobs with dependencies", () => {
        it("stores the edges and leaves the job blocked while a dependency is unfinished", async () => {
          const [a, b] = await insert(running(), makeJob({ state: "delayed" }));
          const c = await child([a!.id, [b!.id, "continue"]]);
          expect(c.settled).toEqual([]);
          expect((await get(c.id)).state).toBe("blocked");
          expect(await store.listDependencies(c.id)).toEqual(
            [
              { jobId: a!.id, onFailure: "fail" },
              { jobId: b!.id, onFailure: "continue" },
            ].sort((x, y) => x.jobId.localeCompare(y.jobId)),
          );
          expect(await store.listDependencies(a!.id)).toEqual([]);
        });

        it("releases the job at once when every dependency has already completed", async () => {
          const [a] = await insert(makeJob({ state: "completed", finishedAt: T - 5 }));
          const c = await child([a!.id], { createdAt: T + 3, updatedAt: T + 3, runAt: T + 3 });
          expect(c.settled).toEqual([{ job: await get(c.id), from: "blocked", cause: null, blockedMs: 0 }]);
          expect(await get(c.id)).toMatchObject({ state: "waiting", runAt: T + 3 });
          expect(await events(c.id)).toEqual([["unblocked", { state: "waiting" }]]);
        });

        it("accepts an ignore or continue dependency that already failed, as settled", async () => {
          const [dead, cancelled] = await insert(makeJob({ state: "dead" }), makeJob({ state: "cancelled" }));
          const c = await child([
            [dead!.id, "ignore"],
            [cancelled!.id, "continue"],
          ]);
          expect(c.settled.map((t) => t.job.state)).toEqual(["waiting"]);
        });

        it.each(["dead", "cancelled"] as JobState[])("rejects a fail dependency that is already %s, storing nothing", async (state) => {
          const [p] = await insert(makeJob({ state }));
          const job = makeJob({ state: "blocked" });
          await expect(store.insertJobs([job], [{ jobId: job.id, type: "enqueued", data: null, at: T }], [{ childId: job.id, parentId: p!.id, onFailure: "fail" }])).rejects.toThrow(
            new ConflictError(`dependency ${p!.id} is already ${state}`),
          );
          expect(await store.getJob(job.id)).toBeUndefined();
          expect(await store.listJobEvents(job.id)).toEqual([]);
        });

        it("rejects a dependency that doesn't exist, storing nothing", async () => {
          const [ok] = await insert(makeJob());
          const job = makeJob({ state: "blocked" });
          const deps = [ok!.id, "nope"].map((parentId) => ({ childId: job.id, parentId, onFailure: "fail" as const }));
          await expect(store.insertJobs([job], [], deps)).rejects.toThrow(new ValidationError("dependency nope not found"));
          expect(await store.getJob(job.id)).toBeUndefined();
          expect(await store.listDependencies(job.id)).toEqual([]);
        });

        it("rejects an edge from a job to itself, a repeated edge and an unknown policy", async () => {
          const [p] = await insert(makeJob());
          for (const deps of [
            (id: string) => [{ childId: id, parentId: id, onFailure: "fail" as const }],
            (id: string) => [
              { childId: id, parentId: p!.id, onFailure: "fail" as const },
              { childId: id, parentId: p!.id, onFailure: "ignore" as const },
            ],
            (id: string) => [{ childId: id, parentId: p!.id, onFailure: "sometimes" as FailurePolicy }],
          ]) {
            const job = makeJob({ state: "blocked" });
            await expect(store.insertJobs([job], [], deps(job.id))).rejects.toThrow();
            expect(await store.getJob(job.id)).toBeUndefined();
          }
        });

        it("lets jobs in the same batch depend on each other", async () => {
          const parent = makeJob();
          const kid = makeJob({ state: "blocked" });
          expect(bare(await store.insertJobs([parent, kid], [], [{ childId: kid.id, parentId: parent.id, onFailure: "fail" }]))).toEqual({ jobs: [parent, kid], settled: [] });
          expect((await get(kid.id)).state).toBe("blocked");
        });
      });

      describe("completion", () => {
        it("releases a job when its last dependency completes, in the same call, and not before", async () => {
          const [a, b] = await insert(running({ leaseToken: "a" }), running({ leaseToken: "b" }));
          const c = await child([a!.id, b!.id], { runAt: T - 100 });
          expect((await store.completeJob(a!.id, "a", null, T + 10))!.dependents).toEqual([]);
          expect((await get(c.id)).state).toBe("blocked");
          const res = await store.completeJob(b!.id, "b", null, T + 20);
          // Blocked from its insert (updatedAt T) until now.
          expect(res!.dependents).toEqual([{ job: await get(c.id), from: "blocked", cause: b!.id, blockedMs: 20 }]);
          // run_at moves to the release time: time spent blocked isn't time spent in the queue
          expect(await get(c.id)).toMatchObject({ state: "waiting", runAt: T + 20, updatedAt: T + 20 });
          expect(await events(c.id)).toEqual([["unblocked", { state: "waiting" }]]);
        });

        it("releases a job with a later run time as delayed, keeping that time", async () => {
          const [a] = await insert(running());
          const c = await child([a!.id], { runAt: T + 5000 });
          await store.completeJob(a!.id, "tok", null, T + 10);
          expect(await get(c.id)).toMatchObject({ state: "delayed", runAt: T + 5000 });
          expect(await events(c.id)).toEqual([["unblocked", { state: "delayed" }]]);
        });

        it("releases the join of a diamond exactly once", async () => {
          const [root] = await insert(running({ leaseToken: "root" }));
          const left = await child([root!.id]);
          const right = await child([root!.id]);
          const join = await child([left.id, right.id]);
          const res = await store.completeJob(root!.id, "root", null, T + 1);
          expect(res!.dependents.map((t) => t.job.id)).toEqual([left.id, right.id].sort());
          for (const token of ["a", "b"]) {
            const claimed = await store.claimNext({ queues: ["q"], workerId: "w", leaseToken: token, leaseExpiresAt: T + 1000, now: T + 2 });
            await store.completeJob(claimed!.job.id, token, null, T + 3);
          }
          expect((await get(join.id)).state).toBe("waiting");
          expect((await events(join.id)).filter(([type]) => type === "unblocked")).toHaveLength(1);
        });

        it("leaves a dependent that was cancelled in the meantime alone", async () => {
          const [a] = await insert(running());
          const c = await child([a!.id]);
          await store.cancelJob(c.id, T + 1);
          expect((await store.completeJob(a!.id, "tok", null, T + 2))!.dependents).toEqual([]);
          expect((await get(c.id)).state).toBe("cancelled");
        });
      });

      // markDead is the one method every path to dead goes through (workers failing a job, and
      // the reaper once it dead-letters), so propagation is tested on it directly.
      describe("markDead propagates to dependents", () => {
        it("cancels fail dependents transitively, and releases ignore and continue ones", async () => {
          const [p, other] = await insert(running({ lastError: "old" }), running({ leaseToken: "other" }));
          const a = await child([p!.id]);
          const a2 = await child([a.id]);
          const a3 = await child([[a2.id, "fail"], [other!.id, "continue"]]);
          const ignoring = await child([[p!.id, "ignore"]]);
          const continuing = await child([[p!.id, "continue"]]);
          const waitsForOther = await child([[p!.id, "continue"], other!.id]);
          const failsDespiteOther = await child([p!.id, other!.id]);

          const res = await store.markDead(p!.id, "tok", "boom", T + 7);
          expect(res!.job).toMatchObject({ state: "dead", lastError: "boom", finishedAt: T + 7 });
          expect(await events(p!.id)).toEqual([["dead", { error: "boom", attempts: 1 }]]);

          expect(await get(a.id)).toMatchObject({ state: "cancelled", terminatedBy: p!.id, lastError: `dependency ${p!.id} is dead: boom`, finishedAt: T + 7 });
          expect(await get(a2.id)).toMatchObject({ state: "cancelled", terminatedBy: a.id, lastError: `dependency ${a.id} was cancelled` });
          expect(await get(a3.id)).toMatchObject({ state: "cancelled", terminatedBy: a2.id });
          expect(await events(a.id)).toEqual([["cancelled", { previousState: "blocked", dependencyId: p!.id, dependencyState: "dead" }]]);
          expect(await states(ignoring.id, continuing.id, waitsForOther.id, failsDespiteOther.id)).toEqual(["waiting", "waiting", "blocked", "cancelled"]);

          // Breadth-first: direct dependents in id order, then theirs.
          expect(res!.dependents.map((t) => [t.job.id, t.from, t.job.state, t.cause])).toEqual([
            [a.id, "blocked", "cancelled", p!.id],
            [ignoring.id, "blocked", "waiting", p!.id],
            [continuing.id, "blocked", "waiting", p!.id],
            [failsDespiteOther.id, "blocked", "cancelled", p!.id],
            [a2.id, "blocked", "cancelled", a.id],
            [a3.id, "blocked", "cancelled", a2.id],
          ]);
          // The job that was still blocked on `other` is untouched by what happened to p.
          expect(await events(waitsForOther.id)).toEqual([]);
        });

        it("accepts the token of a lease that has already expired, as the reaper would use it", async () => {
          const [p] = await insert(running({ leaseToken: "expired", leaseExpiresAt: T - 1000 }));
          const c = await child([p!.id]);
          const res = await store.markDead(p!.id, "expired", "lease expired too often", T);
          expect(res!.dependents.map((t) => [t.job.id, t.job.state])).toEqual([[c.id, "cancelled"]]);
        });

        it("propagates nothing when the guard fails", async () => {
          const [p] = await insert(running());
          const c = await child([p!.id]);
          expect(await store.markDead(p!.id, "wrong", "e", T)).toBeUndefined();
          expect(await states(p!.id, c.id)).toEqual(["active", "blocked"]);
        });

        it("scheduling a retry is not a failure: dependents stay blocked", async () => {
          const [p] = await insert(running());
          const c = await child([p!.id]);
          expect((await store.scheduleRetry(p!.id, "tok", "e", T + 100, T))!.dependents).toEqual([]);
          expect((await get(c.id)).state).toBe("blocked");
        });
      });

      describe("cancellation propagates to dependents", () => {
        it.each(["blocked", "delayed", "waiting", "active"] as JobState[])("cancelling a %s job applies its dependents' policies", async (state) => {
          const [p] = await insert(makeJob({ state }));
          const failing = await child([p!.id]);
          const continuing = await child([[p!.id, "continue"]]);
          const res = await store.cancelJob(p!.id, T + 3);
          expect(res!.dependents.map((t) => [t.job.id, t.job.state])).toEqual([
            [failing.id, "cancelled"],
            [continuing.id, "waiting"],
          ]);
          expect(await get(failing.id)).toMatchObject({ terminatedBy: p!.id, lastError: `dependency ${p!.id} was cancelled` });
        });

        it("cancelling a blocked job leaves the jobs it waits for alone", async () => {
          const [p] = await insert(running());
          const c = await child([p!.id]);
          const grandchild = await child([c.id]);
          await store.cancelJob(c.id, T);
          expect(await states(p!.id, c.id, grandchild.id)).toEqual(["active", "cancelled", "cancelled"]);
          expect((await get(c.id)).terminatedBy).toBeNull(); // cancelled directly, not by a dependency
        });
      });

      describe("retryJob", () => {
        it("brings back, as blocked, the dependents a failure cancelled, transitively", async () => {
          const [p] = await insert(running());
          const a = await child([p!.id]);
          const a2 = await child([a.id]);
          const continuing = await child([[p!.id, "continue"]]);
          await store.markDead(p!.id, "tok", "boom", T);

          const res = await store.retryJob(p!.id, T + 50);
          expect(res!.job).toMatchObject({ state: "waiting", attempts: 0, runAt: T + 50 });
          expect(res!.dependents.map((t) => [t.job.id, t.from, t.job.state, t.cause])).toEqual([
            [a.id, "cancelled", "blocked", p!.id],
            [a2.id, "cancelled", "blocked", a.id],
          ]);
          for (const id of [a.id, a2.id]) {
            expect(await get(id)).toMatchObject({ state: "blocked", terminatedBy: null, lastError: null, finishedAt: null, attempts: 0 });
          }
          expect((await events(a2.id)).at(-1)).toEqual(["retried", { previousState: "cancelled", state: "blocked", dependencyId: a.id }]);
          // A dependent that already ran past the failure is not touched.
          expect((await get(continuing.id)).state).toBe("waiting");
        });

        it("cancels a revived dependent again if another fail dependency is still dead or cancelled", async () => {
          const [p, q] = await insert(running({ leaseToken: "p" }), makeJob({ state: "waiting" }));
          const c = await child([p!.id, q!.id]);
          await store.markDead(p!.id, "p", "boom", T);
          await store.cancelJob(q!.id, T + 1);
          const res = await store.retryJob(p!.id, T + 2);
          expect(res!.dependents.map((t) => [t.job.id, t.from, t.job.state])).toEqual([
            [c.id, "cancelled", "blocked"],
            [c.id, "blocked", "cancelled"],
          ]);
          expect(await get(c.id)).toMatchObject({ state: "cancelled", terminatedBy: q!.id });
        });

        it("refuses a job whose fail dependency is still dead or cancelled, and changes nothing", async () => {
          const [p] = await insert(running());
          const c = await child([p!.id]);
          await store.markDead(p!.id, "tok", "boom", T);
          const before = await get(c.id);
          await expect(store.retryJob(c.id, T + 1)).rejects.toThrow(new ConflictError(`dependency ${p!.id} is dead; retry it first`));
          expect(await get(c.id)).toEqual(before);
        });

        it("makes a job with dependencies blocked while one is unfinished, and waiting once all have completed", async () => {
          const [done, pending] = await insert(makeJob({ state: "completed" }), makeJob({ state: "waiting" }));
          const ran = await child([done!.id], { queue: "ran" }); // released at insert
          await store.claimNext({ queues: ["ran"], workerId: "w", leaseToken: "r", leaseExpiresAt: T + 1000, now: T });
          await store.markDead(ran.id, "r", "boom", T);
          const stillBlocked = await child([pending!.id]);
          await store.cancelJob(stillBlocked.id, T);
          expect((await store.retryJob(ran.id, T + 1))!.job.state).toBe("waiting");
          expect((await store.retryJob(stillBlocked.id, T + 1))!.job.state).toBe("blocked");
          expect((await events(stillBlocked.id)).at(-1)).toEqual(["retried", { previousState: "cancelled", state: "blocked" }]);
        });
      });

      it("reconcileBlocked finds nothing when every transition settled its dependents", async () => {
        const [p, q] = await insert(running({ leaseToken: "p" }), running({ leaseToken: "q" }));
        await child([p!.id]);
        await child([q!.id]);
        await child([[p!.id, "continue"], q!.id]);
        await store.completeJob(p!.id, "p", null, T);
        expect(await system.reconcileBlocked(T, 100)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
        await store.markDead(q!.id, "q", "e", T);
        expect(await system.reconcileBlocked(T, 100)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
      });

      it.each(["blocked", "delayed", "waiting", "active"] as JobState[])(
        "retention keeps a finished job while a dependent is %s, and deletes it once the dependent has finished",
        async (state) => {
          const [parent, other] = await insert(makeJob({ state: "completed", finishedAt: T - 10 }), makeJob({ state: "waiting" }));
          // Inserted in `state` directly; only a blocked job is settled at insert, and it stays
          // blocked on `other`.
          const kid = makeJob({ state, runAt: T + 1000, leaseToken: state === "active" ? "k" : null });
          await store.insertJobs([kid], [], [parent!, other!].map((p) => ({ childId: kid.id, parentId: p.id, onFailure: "fail" as const })));
          expect((await get(kid.id)).state).toBe(state);
          expect(await system.deleteFinishedBefore(T, 10)).toBe(0);
          expect(await get(parent!.id)).toEqual(parent);

          await store.cancelJob(kid.id, T + 5);
          expect(await system.deleteFinishedBefore(T, 10)).toBe(1); // the parent; the kid finished after the cutoff
          expect(await store.getJob(parent!.id)).toBeUndefined();
          // The edge outlives the parent, so the kid can never be retried without it.
          expect((await store.listDependencies(kid.id)).map((d) => d.jobId).sort()).toEqual([parent!.id, other!.id].sort());
          expect((await store.listDependencyJobs(kid.id)).map((l) => l.job.id)).toEqual([other!.id]);
          await expect(store.retryJob(kid.id, T + 6)).rejects.toThrow(new ConflictError(`job ${kid.id} can't be retried: its dependency ${parent!.id} no longer exists`));
          expect((await get(kid.id)).state).toBe("cancelled");
        },
      );

      it("retention doesn't keep a job for a dependent that is dead", async () => {
        const [parent] = await insert(makeJob({ state: "completed", finishedAt: T - 10 }));
        const kid = makeJob({ state: "dead", finishedAt: T - 10 });
        await store.insertJobs([kid], [], [{ childId: kid.id, parentId: parent!.id, onFailure: "fail" }]);
        expect(await system.deleteFinishedBefore(T, 10)).toBe(1);
        expect(await get(kid.id)).toEqual(kid);
      });
    });

    describe("flows", () => {
      /** Flow jobs for `flow`, in the order given, keyed k0, k1, ... */
      const flowJobs = (flow: string, ...over: Partial<Job>[]) => over.map((o, i) => makeJob({ flowId: flow, flowKey: `k${i}`, ...o }));
      const edge = (child: Job, parent: Job | string, onFailure: FailurePolicy = "fail") => ({
        childId: child.id,
        parentId: typeof parent === "string" ? parent : parent.id,
        onFailure,
      });
      const everything = async () => ({
        jobs: (await store.listJobs({ limit: 500 })).items,
        events: (await Promise.all((await store.listJobs({ limit: 500 })).items.map((j) => store.listJobEvents(j.id)))).flat(),
      });

      it("inserts the jobs, edges and history, and settles jobs whose outside dependencies completed", async () => {
        const [done] = await insert(makeJob({ state: "completed" }));
        const [a, b, c] = flowJobs("f1", {}, { state: "blocked" }, { state: "blocked" });
        const { settled } = await store.insertFlow({
          id: "f1",
          jobs: [a!, b!, c!],
          dependencies: [edge(b!, a!), edge(b!, done!), edge(c!, done!, "continue")],
          events: [a!, b!, c!].map((j) => ({ jobId: j.id, type: "enqueued", data: { state: j.state }, at: T })),
        });
        expect(settled.map((t) => [t.job.id, t.job.state])).toEqual([[c!.id, "waiting"]]);
        expect((await store.listFlowJobs("f1")).map((j) => [j.flowKey, j.state])).toEqual([
          ["k0", "waiting"],
          ["k1", "blocked"],
          ["k2", "waiting"],
        ]);
        expect(await store.listFlowDependencies("f1")).toEqual(
          [edge(b!, a!), edge(b!, done!), edge(c!, done!, "continue")].sort((x, y) => `${x.childId}${x.parentId}`.localeCompare(`${y.childId}${y.parentId}`)),
        );
        expect((await store.listJobEvents(b!.id)).map((e) => e.type)).toEqual(["enqueued"]);
        expect(await store.listFlowJobs("other")).toEqual([]);
        expect(await store.listFlowDependencies("other")).toEqual([]);
      });

      it.each<[string, (jobs: Job[], existing: Job[]) => { jobs: Job[]; dependencies: ReturnType<typeof edge>[] }, RegExp]>([
        ["jobs out of dependency order", ([a, b]) => ({ jobs: [a!, b!], dependencies: [edge(a!, b!)] }), /not in dependency order/],
        ["a cycle", ([a, b]) => ({ jobs: [a!, b!], dependencies: [edge(b!, a!), edge(a!, b!)] }), /not in dependency order/],
        ["a self-dependency", ([a]) => ({ jobs: [a!], dependencies: [edge(a!, a!)] }), /not in dependency order/],
        ["an edge from a job outside the flow", ([a], [x]) => ({ jobs: [a!], dependencies: [edge(x!, a!)] }), /not in flow/],
        ["a job of another flow", ([a, b]) => ({ jobs: [a!, { ...b!, flowId: "other" }], dependencies: [] }), /does not belong to flow/],
        ["a repeated key", ([a, b]) => ({ jobs: [a!, { ...b!, flowKey: "k0" }], dependencies: [] }), /keys must be present and unique/],
        ["a missing key", ([a]) => ({ jobs: [{ ...a!, flowKey: null }], dependencies: [] }), /keys must be present and unique/],
        ["an unknown outside dependency", ([a]) => ({ jobs: [a!], dependencies: [edge(a!, "nope")] }), /dependency nope not found/],
        ["a fail dependency that is already dead", ([a], [, dead]) => ({ jobs: [a!], dependencies: [edge(a!, dead!)] }), /is already dead/],
        ["a repeated edge", ([a, b]) => ({ jobs: [a!, b!], dependencies: [edge(b!, a!), edge(b!, a!, "ignore")] }), /./],
      ])("stores nothing for %s", async (_label, build, message) => {
        const existing = await insert(makeJob({ state: "active", leaseToken: "t" }), makeJob({ state: "dead" }));
        const before = await everything();
        const jobs = flowJobs("f", { state: "blocked" }, { state: "blocked" });
        const { jobs: flowJobsToInsert, dependencies } = build(jobs, existing);
        await expect(
          store.insertFlow({ id: "f", jobs: flowJobsToInsert, dependencies, events: flowJobsToInsert.map((j) => ({ jobId: j.id, type: "enqueued", data: null, at: T })) }),
        ).rejects.toThrow(message);
        expect(await everything()).toEqual(before);
        expect(await store.listFlowJobs("f")).toEqual([]);
      });

      it("the ConflictError for a dead fail dependency is the conflict, not a validation error", async () => {
        const [dead] = await insert(makeJob({ state: "cancelled" }));
        const [a] = flowJobs("f", { state: "blocked" });
        await expect(store.insertFlow({ id: "f", jobs: [a!], dependencies: [edge(a!, dead!)], events: [] })).rejects.toThrow(ConflictError);
      });

      it("cancelFlow cancels every unfinished job directly, and settles dependents outside the flow", async () => {
        const [a, b, c, d] = flowJobs("f", { state: "completed" }, { state: "active", leaseToken: "t" }, { state: "blocked" }, { state: "waiting" });
        await store.insertFlow({ id: "f", jobs: [a!, b!, c!, d!], dependencies: [edge(c!, b!)], events: [] });
        const outsideFail = makeJob({ state: "blocked" });
        const outsideContinue = makeJob({ state: "blocked" });
        await store.insertJobs([outsideFail, outsideContinue], [], [edge(outsideFail, c!), edge(outsideContinue, d!, "continue")]);

        const res = await store.cancelFlow("f", T + 9);
        expect(res!.jobs.map((t) => [t.job.flowKey, t.from, t.job.state, t.cause])).toEqual([
          ["k1", "active", "cancelled", null],
          ["k2", "blocked", "cancelled", null],
          ["k3", "waiting", "cancelled", null],
        ]);
        // c was cancelled directly, not by b's cancellation.
        expect(await get(c!.id)).toMatchObject({ terminatedBy: null, leaseToken: null, finishedAt: T + 9 });
        expect((await store.listJobEvents(c!.id)).at(-1)!.data).toEqual({ previousState: "blocked", flowId: "f" });
        expect((await get(a!.id)).state).toBe("completed");
        expect(res!.dependents.map((t) => [t.job.id, t.job.state])).toEqual([
          [outsideFail.id, "cancelled"],
          [outsideContinue.id, "waiting"],
        ]);
        expect(res!.flowOutcomes).toEqual([{ tenantId: DEFAULT_TENANT, flowId: "f", event: "flow.failed", reason: "cancelled", jobId: null, at: T + 9, dispatchedAt: null }]);
        expect(await store.cancelFlow("f", T + 10)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect(await store.cancelFlow("nope", T)).toBeUndefined();
      });

      it("pages a job's dependencies by id with after and limit", async () => {
        const parents = await insert(...Array.from({ length: 5 }, () => makeJob()));
        const kid = makeJob({ state: "blocked" });
        await store.insertJobs([kid], [], parents.map((p) => edge(kid, p)));
        const ids = parents.map((p) => p.id);
        expect((await store.listDependencyJobs(kid.id, { limit: 2 })).map((l) => l.job.id)).toEqual(ids.slice(0, 2));
        expect((await store.listDependencyJobs(kid.id, { after: ids[1], limit: 2 })).map((l) => l.job.id)).toEqual(ids.slice(2, 4));
        expect((await store.listDependencyJobs(kid.id, { after: ids[3] })).map((l) => l.job.id)).toEqual(ids.slice(4));
        expect(await store.listDependencyJobs(kid.id, { after: ids[4] })).toEqual([]);
      });

      // The database and isVisibleToDependent must agree, so that an HTTP worker (which pages
      // through the database) sees the same dependencies as an in-process handler (which
      // filters in JavaScript).
      it("visibleOnly leaves out exactly what isVisibleToDependent does, for every policy and state", async () => {
        const kid = makeJob({ state: "active", leaseToken: "k" });
        const links: { parent: Job; onFailure: FailurePolicy; end?: JobState }[] = [];
        for (const onFailure of FAILURE_POLICIES) {
          for (const state of JOB_STATES) {
            // A fail edge to a job that has already failed is refused at insert, so those
            // parents start out running (or, to expire, waiting with a deadline) and fail after
            // the edge exists. (The dependent is active, so settling leaves it alone.)
            const failsLater = state === "dead" || state === "cancelled" || state === "expired";
            const start: Partial<Job> = state === "expired" ? { state: "waiting", expiresAt: T + 1 } : failsLater ? { state: "active", leaseToken: "p" } : { state };
            links.push({ parent: makeJob(start), onFailure, end: failsLater ? state : undefined });
          }
        }
        await insert(...links.map((l) => l.parent));
        await store.insertJobs([kid], [], links.map((l) => edge(kid, l.parent, l.onFailure)));
        for (const l of links) {
          if (l.end === "dead") await store.markDead(l.parent.id, "p", "boom", T);
          if (l.end === "cancelled") await store.cancelJob(l.parent.id, T);
        }
        expect((await store.expireOverdue(T + 1, 100)).jobs.map((t) => t.job.id)).toEqual(links.filter((l) => l.end === "expired").map((l) => l.parent.id));
        expect((await get(kid.id)).state).toBe("active");
        const all = await store.listDependencyJobs(kid.id);
        expect(all).toHaveLength(FAILURE_POLICIES.length * JOB_STATES.length);
        const visible = (await store.listDependencyJobs(kid.id, { visibleOnly: true })).map((l) => l.job.id);
        expect(visible).toEqual(all.filter((l) => isVisibleToDependent({ onFailure: l.onFailure, state: l.job.state })).map((l) => l.job.id));
        expect(visible).toHaveLength(all.length - 3); // ignore + dead, ignore + cancelled, ignore + expired
      });

      describe("verdicts", () => {
        async function flowOf(...over: Partial<Job>[]) {
          const jobs = flowJobs("fv", ...over.map((o) => ({ state: "active" as const, leaseToken: "t", ...o })));
          await store.insertFlow({ id: "fv", jobs, dependencies: [], events: [] });
          return jobs;
        }

        it("records flow.completed when the last job completes, once", async () => {
          const [a, b] = await flowOf({}, {});
          expect((await store.completeJob(a!.id, "t", null, T + 1))!.flowOutcomes).toEqual([]);
          const res = await store.completeJob(b!.id, "t", null, T + 2);
          const outcome = { tenantId: DEFAULT_TENANT, flowId: "fv", event: "flow.completed", reason: null, jobId: null, at: T + 2, dispatchedAt: null };
          expect(res!.flowOutcomes).toEqual([outcome]);
          expect(await store.getFlowOutcome("fv")).toEqual(outcome);
          expect(await store.getFlowOutcome("other")).toBeUndefined();
        });

        it("records flow.failed when a job dies, and nothing more after that", async () => {
          const [a, b, c] = await flowOf({}, {}, {});
          expect((await store.markDead(a!.id, "t", "boom", T + 1))!.flowOutcomes).toEqual([
            { tenantId: DEFAULT_TENANT, flowId: "fv", event: "flow.failed", reason: "dead", jobId: a!.id, at: T + 1, dispatchedAt: null },
          ]);
          expect((await store.cancelJob(b!.id, T + 2))!.flowOutcomes).toEqual([]);
          expect((await store.completeJob(c!.id, "t", null, T + 3))!.flowOutcomes).toEqual([]);
          expect((await store.getFlowOutcome("fv"))!.reason).toBe("dead");
        });

        it("retention deletes a verdict once its flow has no jobs left, and not before", async () => {
          const [done, dead] = await flowOf({}, {});
          await store.completeJob(done!.id, "t", null, T - 100);
          await store.markDead(dead!.id, "t", "boom", T - 100);
          // The verdict is old enough, but the dead job is kept, so the verdict must stay.
          expect(await system.deleteFinishedBefore(T, 10)).toBe(1);
          expect(await store.getJob(done!.id)).toBeUndefined();
          expect(await store.getFlowOutcome("fv")).toBeDefined();

          const [other] = flowJobs("gone", { state: "active", leaseToken: "t" });
          await store.insertFlow({ id: "gone", jobs: [other!], dependencies: [], events: [] });
          await store.completeJob(other!.id, "t", null, T - 100);
          expect(await system.deleteFinishedBefore(T - 200, 10)).toBe(0); // too recent
          expect(await store.getFlowOutcome("gone")).toBeDefined();
          expect(await system.deleteFinishedBefore(T, 10)).toBe(1);
          expect(await store.getFlowOutcome("gone")).toBeUndefined();
        });
      });

      it("lists a job's dependencies and dependents with their jobs and policies", async () => {
        const [p1, p2] = await insert(makeJob(), makeJob({ state: "completed" }));
        const kids = Array.from({ length: 5 }, () => makeJob({ state: "blocked" }));
        await store.insertJobs(kids, [], [...kids.map((k) => edge(k, p1!, "continue")), edge(kids[0]!, p2!)]);

        expect(await store.listDependencyJobs(kids[0]!.id)).toEqual([
          { onFailure: "continue", job: await get(p1!.id) },
          { onFailure: "fail", job: await get(p2!.id) },
        ]);
        expect(await store.listDependencyJobs(p1!.id)).toEqual([]);

        const first = await store.listDependentJobs(p1!.id, { limit: 2 });
        expect(first.items.map((l) => [l.job.id, l.onFailure])).toEqual([
          [kids[4]!.id, "continue"],
          [kids[3]!.id, "continue"],
        ]);
        expect(first.nextCursor).toBe(kids[3]!.id);
        const rest = await store.listDependentJobs(p1!.id, { limit: 10, cursor: first.nextCursor! });
        expect(rest.items.map((l) => l.job.id)).toEqual([kids[2]!.id, kids[1]!.id, kids[0]!.id]);
        expect(rest.nextCursor).toBeNull();
        expect((await store.listDependentJobs(p2!.id, {})).items.map((l) => l.job.id)).toEqual([kids[0]!.id]);
        expect(await store.listDependentJobs("nope", {})).toEqual({ items: [], nextCursor: null });
      });
    });

    describe("promoteDelayed", () => {
      it("moves due delayed jobs to waiting and returns how many", async () => {
        const [due, exactlyDue, future, waiting] = await insert(
          makeJob({ state: "delayed", runAt: T - 1 }),
          makeJob({ state: "delayed", runAt: T }),
          makeJob({ state: "delayed", runAt: T + 1 }),
          makeJob({ state: "waiting", runAt: T - 1 }),
        );
        expect((await system.promoteDelayed(T, 100)).jobs.length).toBe(2);
        expect(await get(due!.id)).toMatchObject({ state: "waiting", updatedAt: T, runAt: T - 1 });
        expect((await get(exactlyDue!.id)).state).toBe("waiting");
        expect((await get(future!.id)).state).toBe("delayed");
        expect(await get(waiting!.id)).toEqual(waiting);
      });

      it("promotes at most `limit` jobs per call", async () => {
        await insert(...Array.from({ length: 5 }, () => makeJob({ state: "delayed", runAt: T - 1 })));
        expect((await system.promoteDelayed(T, 3)).jobs.length).toBe(3);
        expect((await system.promoteDelayed(T, 3)).jobs.length).toBe(2);
        expect((await system.promoteDelayed(T, 3)).jobs.length).toBe(0);
      });
    });

    describe("deleteFinishedBefore", () => {
      // The README promises dead jobs are kept for inspection, so retention only removes
      // completed and cancelled jobs.
      it("deletes completed and cancelled jobs that finished before the cutoff, and keeps dead ones", async () => {
        const [completed, cancelled, dead] = await insert(
          makeJob({ state: "completed", finishedAt: T - 10 }),
          makeJob({ state: "cancelled", finishedAt: T - 10 }),
          makeJob({ state: "dead", finishedAt: T - 10 }),
        );
        expect(await system.deleteFinishedBefore(T, 100)).toBe(2);
        expect(await store.getJob(completed!.id)).toBeUndefined();
        expect(await store.getJob(cancelled!.id)).toBeUndefined();
        expect(await store.getJob(dead!.id)).toEqual(dead);
      });

      it("keeps recently finished and unfinished jobs", async () => {
        const kept = await insert(
          makeJob({ state: "completed", finishedAt: T }), // exactly at the cutoff
          makeJob({ state: "completed", finishedAt: T + 1 }),
          makeJob({ state: "waiting" }),
          makeJob({ state: "delayed" }),
          makeJob({ state: "active" }),
        );
        expect(await system.deleteFinishedBefore(T, 100)).toBe(0);
        for (const j of kept) expect(await store.getJob(j.id)).toBeDefined();
      });

      it("deletes at most `limit` jobs per call", async () => {
        await insert(...Array.from({ length: 5 }, () => makeJob({ state: "completed", finishedAt: T - 1 })));
        expect(await system.deleteFinishedBefore(T, 2)).toBe(2);
        expect(await system.deleteFinishedBefore(T, 10)).toBe(3);
      });

      it("deletes the jobs' event history with them", async () => {
        const [j] = await insert(makeJob({ state: "completed", finishedAt: T - 1 }));
        await store.appendJobEvent(j!.id, "completed", null, T - 1);
        await system.deleteFinishedBefore(T, 10);
        expect(await store.listJobEvents(j!.id)).toEqual([]);
      });
    });

    // Regression (was KB-14): nothing in the store stopped two unfinished jobs with the same
    // unique key, so two concurrent enqueues that both passed Conveyor's check both got inserted.
    it("rejects a second unfinished job with the same queue and unique key", async () => {
      await insert(makeJob({ uniqueKey: "user:1" }));
      for (const state of ["delayed", "waiting", "active"] as JobState[]) {
        await expect(store.insertJob(makeJob({ uniqueKey: "user:1", state }))).rejects.toThrow();
      }
      // Finished jobs, other queues and jobs without a key are not constrained.
      await insert(
        makeJob({ uniqueKey: "user:1", state: "completed" }),
        makeJob({ uniqueKey: "user:1", state: "dead" }),
        makeJob({ uniqueKey: "user:1", state: "cancelled" }),
        makeJob({ uniqueKey: "user:1", queue: "other" }),
        makeJob(),
        makeJob(),
      );
    });

    describe("job events", () => {
      it("appends and lists events in order, with optional data", async () => {
        const [j, other] = await insert(makeJob(), makeJob());
        await store.appendJobEvent(j!.id, "enqueued", { state: "waiting" }, T);
        await store.appendJobEvent(j!.id, "claimed", null, T + 1);
        await store.appendJobEvent(other!.id, "enqueued", null, T);
        const events = await store.listJobEvents(j!.id);
        expect(events.map(({ jobId, type, data, at }) => ({ jobId, type, data, at }))).toEqual([
          { jobId: j!.id, type: "enqueued", data: { state: "waiting" }, at: T },
          { jobId: j!.id, type: "claimed", data: null, at: T + 1 },
        ]);
        expect(events[0]!.id).toBeLessThan(events[1]!.id);
      });

      it("lists nothing for an unknown job", async () => {
        expect(await store.listJobEvents("nope")).toEqual([]);
      });

      it("refuses events for a job that does not exist", async () => {
        await expect(store.appendJobEvent("nope", "enqueued", null, T)).rejects.toThrow();
      });
    });

    describe("queues", () => {
      it("getQueue returns undefined for a queue without settings", async () => {
        expect(await store.getQueue("q")).toBeUndefined();
      });

      it("updateQueue inserts the defaults with the patch, then changes every setting it is given, never createdAt", async () => {
        const first = await store.updateQueue("q", {}, T);
        expect(first).toMatchObject({ before: undefined, after: makeQueue({ name: "q" }) });
        expect(await store.getQueue("q")).toEqual(makeQueue({ name: "q" }));
        const patch = { paused: true, concurrency: 4, rateLimitMax: 10, rateLimitIntervalMs: 1000, defaultMaxAttempts: 9 };
        const res = await store.updateQueue("q", patch, T + 5);
        const changed = makeQueue({ name: "q", ...patch, createdAt: T, updatedAt: T + 5 });
        expect(res).toMatchObject({ before: makeQueue({ name: "q" }), after: changed });
        expect(await store.getQueue("q")).toEqual(changed);
      });

      it("updateQueue writes only the settings it is given", async () => {
        await store.updateQueue("q", { concurrency: 2, rateLimitMax: 5, rateLimitIntervalMs: 100 }, T);
        await store.updateQueue("q", { paused: true }, T + 1);
        expect(await store.getQueue("q")).toEqual(makeQueue({ name: "q", paused: true, concurrency: 2, rateLimitMax: 5, rateLimitIntervalMs: 100, updatedAt: T + 1 }));
        // An undefined value means "leave it", as in the API's patches.
        await store.updateQueue("q", { paused: undefined, concurrency: 3 }, T + 2);
        expect(await store.getQueue("q")).toMatchObject({ paused: true, concurrency: 3 });
      });

      it("updateQueue checks the settings against the current ones, and stores nothing it refuses", async () => {
        await store.updateQueue("q", { rateLimitMax: 5, rateLimitIntervalMs: 100 }, T);
        // Clearing the interval while a limit is set is refused: the check sees the stored limit.
        await expect(store.updateQueue("q", { rateLimitIntervalMs: 0 }, T + 1)).rejects.toThrow(ValidationError);
        await expect(store.updateQueue("q", { concurrency: -1 }, T + 1)).rejects.toThrow("concurrency must be a non-negative integer");
        await expect(store.updateQueue("q", { concurrency: 1.5 }, T + 1)).rejects.toThrow(ValidationError);
        await expect(store.updateQueue("q", { defaultMaxAttempts: 0 }, T + 1)).rejects.toThrow("defaultMaxAttempts must be a positive integer");
        await expect(store.updateQueue("q", { paused: "yes" as unknown as boolean }, T + 1)).rejects.toThrow("paused must be true or false");
        await expect(store.updateQueue("new", { rateLimitMax: 1 }, T + 1)).rejects.toThrow("rateLimitIntervalMs is required when rateLimitMax is set");
        expect(await store.getQueue("q")).toEqual(makeQueue({ name: "q", rateLimitMax: 5, rateLimitIntervalMs: 100 }));
        expect(await store.getQueue("new")).toBeUndefined();
        // Clearing both at once is fine.
        await store.updateQueue("q", { rateLimitMax: 0, rateLimitIntervalMs: 0 }, T + 2);
        expect(await store.getQueue("q")).toMatchObject({ rateLimitMax: 0, rateLimitIntervalMs: 0 });
      });

      it("listQueues includes queues that only exist through their jobs, sorted by name", async () => {
        await store.updateQueue("m", { concurrency: 2 }, T);
        await insert(
          makeJob({ queue: "z", createdAt: T + 5 }),
          makeJob({ queue: "z", createdAt: T + 2 }),
          makeJob({ queue: "a", createdAt: T + 1 }),
          makeJob({ queue: "m" }),
        );
        const queues = await store.listQueues();
        expect(queues.map((q) => q.name)).toEqual(["a", "m", "z"]);
        expect(queues[1]).toMatchObject({ name: "m", concurrency: 2 });
        expect(queues[2]).toEqual({
          name: "z",
          paused: false,
          concurrency: 0,
          rateLimitMax: 0,
          rateLimitIntervalMs: 0,
          defaultMaxAttempts: 3,
          breaker: null,
          hours: null,
          createdAt: T + 2,
          updatedAt: T + 2,
        });
      });
    });

    describe("schedules", () => {
      it("inserts and reads by id and by name", async () => {
        const s = makeSchedule({ payload: { n: 1 }, timezone: "Europe/London", overlap: "skip", enabled: false, lastRunAt: T - 60_000, lastJobId: "j1" });
        await store.insertSchedule(s);
        expect(await store.getSchedule(s.id)).toEqual(s);
        expect(await store.getScheduleByName(s.name)).toEqual(s);
        expect(await store.getSchedule("nope")).toBeUndefined();
        expect(await store.getScheduleByName("nope")).toBeUndefined();
      });

      it("rejects a duplicate name with a ConflictError", async () => {
        await store.insertSchedule(makeSchedule({ name: "nightly" }));
        await expect(store.insertSchedule(makeSchedule({ name: "nightly" }))).rejects.toThrow(new ConflictError("schedule nightly already exists"));
        expect(await store.listSchedules()).toHaveLength(1);
      });

      it("rejects a rename to a name another schedule has with a ConflictError, changing nothing", async () => {
        const a = makeSchedule({ name: "a" });
        await store.insertSchedule(a);
        await store.insertSchedule(makeSchedule({ name: "b" }));
        await expect(store.updateSchedule(a.id, { name: "b", enabled: false })).rejects.toThrow(new ConflictError("schedule b already exists"));
        expect(await store.getSchedule(a.id)).toEqual(a);
      });

      it("of two inserts of one name at once, exactly one succeeds and the other is a ConflictError", async () => {
        const results = await Promise.allSettled([store.insertSchedule(makeSchedule({ name: "race" })), store.insertSchedule(makeSchedule({ name: "race" }))]);
        expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
        expect((results.find((r) => r.status === "rejected") as PromiseRejectedResult).reason).toBeInstanceOf(ConflictError);
      });

      it("updates every field except id and createdAt", async () => {
        const s = makeSchedule();
        await store.insertSchedule(s);
        const patch = {
          name: "renamed",
          queue: "q2",
          jobName: "j2",
          payload: [1],
          cron: "0 0 * * *",
          timezone: "Asia/Tokyo",
          enabled: false,
          overlap: "skip" as const,
          nextRunAt: T + 1,
          lastRunAt: T,
          lastJobId: "j9",
          updatedAt: T + 2,
        };
        expect(await store.updateSchedule(s.id, patch)).toBe(true);
        expect(await store.getSchedule(s.id)).toEqual({ ...s, ...patch });
      });

      it("writes only the given columns", async () => {
        const s = makeSchedule({ payload: { a: 1 }, lastRunAt: T - 5, lastJobId: "j1" });
        await store.insertSchedule(s);
        expect(await store.updateSchedule(s.id, { enabled: false, updatedAt: T + 1 })).toBe(true);
        expect(await store.updateSchedule(s.id, { payload: null })).toBe(true);
        expect(await store.getSchedule(s.id)).toEqual({ ...s, enabled: false, payload: null, updatedAt: T + 1 });
        expect(await store.updateSchedule(s.id, {})).toBe(true);
        expect(await store.updateSchedule("nope", { enabled: false })).toBe(false);
        expect(await store.updateSchedule("nope", {})).toBe(false);
      });

      describe("fireSchedule", () => {
        const due = (over: Partial<Schedule> = {}) => makeSchedule({ cron: "* * * * *", timezone: "UTC", nextRunAt: T, payload: { p: 1 }, ...over });
        const fire = (s: Schedule, job: Job, over: Partial<Parameters<TenantStore["fireSchedule"]>[0]> = {}) =>
          store.fireSchedule({ scheduleId: s.id, slot: s.nextRunAt, cron: s.cron, timezone: s.timezone, nextRunAt: T + 60_000, now: T + 5, job, ...over }).then((r) => r.outcome);
        const jobsOf = async (s: Schedule) => (await store.listJobs({ scheduleId: s.id })).items.map((j) => j.id);

        it("enqueues the job with its event and moves on, writing only the timing columns", async () => {
          const s = due();
          await store.insertSchedule(s);
          const job = makeJob({ scheduleId: s.id });
          expect(await fire(s, job)).toBe("fired");
          expect(await get(job.id)).toEqual(job);
          expect((await store.listJobEvents(job.id)).map(({ type, data, at }) => ({ type, data, at }))).toEqual([
            { type: "enqueued", data: { state: "waiting" }, at: T + 5 },
          ]);
          expect(await store.getSchedule(s.id)).toEqual({ ...s, lastRunAt: T, nextRunAt: T + 60_000, lastJobId: job.id, updatedAt: T + 5 });
        });

        it("fires a slot once: of two fires at the same moment, one fires and the other is stale", async () => {
          const s = due();
          await store.insertSchedule(s);
          const jobs = [makeJob({ scheduleId: s.id }), makeJob({ scheduleId: s.id })];
          const results = await Promise.all(jobs.map((job) => fire(s, job)));
          expect(results.toSorted()).toEqual(["fired", "stale"]);
          const winner = jobs[results.indexOf("fired")]!;
          // The stored rows are the winner's: its job, and the schedule moved on by it.
          expect(await jobsOf(s)).toEqual([winner.id]);
          expect(await get(winner.id)).toEqual(winner);
          expect(await store.getSchedule(s.id)).toEqual({ ...s, lastRunAt: T, nextRunAt: T + 60_000, lastJobId: winner.id, updatedAt: T + 5 });
        });

        it("is stale, changing nothing, when the schedule was disabled, retimed or deleted since it was read", async () => {
          for (const [what, change] of [
            ["disabled", { enabled: false }],
            ["moved to another slot", { nextRunAt: T + 1 }],
            ["given another cron", { cron: "0 * * * *" }],
            ["given another timezone", { timezone: "Asia/Tokyo" }],
          ] as const) {
            const s = due();
            await store.insertSchedule(s);
            await store.updateSchedule(s.id, change);
            const before = await store.getSchedule(s.id);
            expect({ what, outcome: await fire(s, makeJob({ scheduleId: s.id })) }).toEqual({ what, outcome: "stale" });
            expect(await jobsOf(s)).toEqual([]);
            expect(await store.getSchedule(s.id)).toEqual(before);
          }
          expect(await fire(due(), makeJob())).toBe("stale"); // never stored
        });

        it("overlap skip: skips while a run is delayed, waiting or active, and still moves on", async () => {
          for (const state of ["delayed", "waiting", "active"] as JobState[]) {
            const s = due({ overlap: "skip", lastJobId: "earlier" });
            await store.insertSchedule(s);
            const [running] = await insert(makeJob({ scheduleId: s.id, state }));
            const job = makeJob({ scheduleId: s.id });
            expect(await fire(s, job)).toBe("skipped");
            expect(await jobsOf(s)).toEqual([running!.id]);
            expect(await store.getSchedule(s.id)).toMatchObject({ lastRunAt: T, nextRunAt: T + 60_000, lastJobId: "earlier" });
          }
        });

        it("overlap skip: finished runs and other schedules' runs don't count; allow ignores unfinished runs", async () => {
          const skip = due({ overlap: "skip" });
          const allow = due({ overlap: "allow" });
          await store.insertSchedule(skip);
          await store.insertSchedule(allow);
          await insert(
            makeJob({ scheduleId: skip.id, state: "completed" }),
            makeJob({ scheduleId: skip.id, state: "dead" }),
            makeJob({ scheduleId: skip.id, state: "cancelled" }),
            makeJob({ scheduleId: "other", state: "waiting" }),
            makeJob({ scheduleId: allow.id, state: "active" }),
          );
          expect(await fire(skip, makeJob({ scheduleId: skip.id }))).toBe("fired");
          expect(await fire(allow, makeJob({ scheduleId: allow.id }))).toBe("fired");
        });
      });

      it("lists by name and deletes", async () => {
        const b = makeSchedule({ name: "b" });
        const a = makeSchedule({ name: "a" });
        await store.insertSchedule(b);
        await store.insertSchedule(a);
        expect((await store.listSchedules()).map((s) => s.name)).toEqual(["a", "b"]);
        expect(await store.deleteSchedule(a.id)).toBe(true);
        expect(await store.deleteSchedule(a.id)).toBe(false);
        expect((await store.listSchedules()).map((s) => s.name)).toEqual(["b"]);
      });

      it("finds enabled schedules that are due, soonest first, up to a limit", async () => {
        const later = makeSchedule({ nextRunAt: T - 1 });
        const sooner = makeSchedule({ nextRunAt: T - 5 });
        const exactly = makeSchedule({ nextRunAt: T });
        await store.insertSchedule(later);
        await store.insertSchedule(sooner);
        await store.insertSchedule(exactly);
        await store.insertSchedule(makeSchedule({ nextRunAt: T + 1 }));
        await store.insertSchedule(makeSchedule({ nextRunAt: T - 100, enabled: false }));
        expect((await system.findDueSchedules(T, 10)).map((s) => s.id)).toEqual([sooner.id, later.id, exactly.id]);
        expect((await system.findDueSchedules(T, 1)).map((s) => s.id)).toEqual([sooner.id]);
      });
    });

    describe("webhooks and deliveries", () => {
      it("inserts, lists in creation order, gets and deletes webhooks", async () => {
        const w1 = makeWebhook({ events: ["job.completed", "job.dead"], queues: ["a", "b"], enabled: false, createdAt: T + 1 });
        const w0 = makeWebhook({ createdAt: T });
        await store.insertWebhook(w1);
        await store.insertWebhook(w0);
        expect(await store.listWebhooks()).toEqual([w0, w1]);
        expect(await store.getWebhook(w1.id)).toEqual(w1);
        expect(await store.getWebhook("nope")).toBeUndefined();
        expect(await store.deleteWebhook(w1.id)).toBe(true);
        expect(await store.deleteWebhook(w1.id)).toBe(false);
        expect(await store.listWebhooks()).toEqual([w0]);
      });

      it("stores, updates and lists deliveries newest first, per webhook, up to a limit", async () => {
        const w = makeWebhook();
        const other = makeWebhook();
        await store.insertWebhook(w);
        await store.insertWebhook(other);
        const d1 = makeDelivery(w.id, { createdAt: T });
        const d2 = makeDelivery(w.id, { createdAt: T + 1 });
        await store.insertDelivery(d1);
        await store.insertDelivery(d2);
        await store.insertDelivery(makeDelivery(other.id));
        const updated: WebhookDelivery = {
          ...d1,
          status: "failed",
          attempts: 5,
          lastStatusCode: 503,
          lastError: "HTTP 503",
          nextAttemptAt: null,
          updatedAt: T + 60_000,
        };
        await store.updateDelivery(updated);
        expect(await store.listDeliveries(w.id, 10)).toEqual([d2, updated]);
        expect(await store.listDeliveries(w.id, 1)).toEqual([d2]);
      });

      it("finds pending deliveries across webhooks, soonest next attempt first, up to a limit", async () => {
        const a = makeWebhook();
        const b = makeWebhook();
        await store.insertWebhook(a);
        await store.insertWebhook(b);
        const later = makeDelivery(a.id, { nextAttemptAt: T + 500, attempts: 1 });
        const sooner = makeDelivery(b.id, { nextAttemptAt: T - 500, attempts: 2 });
        const never = makeDelivery(a.id, { nextAttemptAt: T, attempts: 0 });
        await store.insertDelivery(later);
        await store.insertDelivery(sooner);
        await store.insertDelivery(never);
        await store.insertDelivery(makeDelivery(a.id, { status: "succeeded", nextAttemptAt: null }));
        await store.insertDelivery(makeDelivery(b.id, { status: "failed", nextAttemptAt: null }));
        const withTenant = (d: WebhookDelivery) => ({ ...d, tenantId: DEFAULT_TENANT });
        expect(await system.findPendingDeliveries(10)).toEqual([sooner, never, later].map(withTenant));
        expect(await system.findPendingDeliveries(1)).toEqual([sooner].map(withTenant));
        await store.updateDelivery({ ...sooner, status: "succeeded", nextAttemptAt: null });
        expect(await system.findPendingDeliveries(10)).toEqual([never, later].map(withTenant));
      });

      it("finds no pending deliveries when there are none", async () => {
        expect(await system.findPendingDeliveries(10)).toEqual([]);
      });

      it("deletes a webhook's deliveries with it", async () => {
        const w = makeWebhook();
        await store.insertWebhook(w);
        await store.insertDelivery(makeDelivery(w.id));
        await store.deleteWebhook(w.id);
        expect(await store.listDeliveries(w.id, 10)).toEqual([]);
      });

      it("refuses deliveries for a webhook that does not exist", async () => {
        await expect(store.insertDelivery(makeDelivery("nope"))).rejects.toThrow();
      });

      it("keeps a previous secret and when it stops signing", async () => {
        const w = makeWebhook({ previousSecret: "whsec_old", previousSecretExpiresAt: T + 5 });
        await store.insertWebhook(w);
        expect(await store.getWebhook(w.id)).toEqual(w);
      });

      it("rotates a secret in one statement: the current one becomes the previous one until the given time", async () => {
        const w = makeWebhook({ secret: "whsec_one" });
        await store.insertWebhook(w);
        expect(await store.rotateWebhookSecret(w.id, "whsec_two", T + 1000)).toEqual({ ...w, secret: "whsec_two", previousSecret: "whsec_one", previousSecretExpiresAt: T + 1000 });
        // Rotating again keeps only the secret it replaces.
        expect(await store.rotateWebhookSecret(w.id, "whsec_three", T + 2000)).toMatchObject({ secret: "whsec_three", previousSecret: "whsec_two", previousSecretExpiresAt: T + 2000 });
        // Without a grace period the previous secret is dropped.
        expect(await store.rotateWebhookSecret(w.id, "whsec_four", null)).toMatchObject({ secret: "whsec_four", previousSecret: null, previousSecretExpiresAt: null });
        expect(await store.getWebhook(w.id)).toMatchObject({ secret: "whsec_four", previousSecret: null });
        expect(await store.rotateWebhookSecret("nope", "whsec_x", T)).toBeUndefined();
      });

      it("of two rotations at once, each replaces the secret the other left: none is lost half-way", async () => {
        const w = makeWebhook({ secret: "whsec_start" });
        await store.insertWebhook(w);
        await Promise.all([store.rotateWebhookSecret(w.id, "whsec_a", T + 1), store.rotateWebhookSecret(w.id, "whsec_b", T + 1)]);
        const after = (await store.getWebhook(w.id))!;
        // One ran first: the other's previous secret is the first one's new secret.
        expect([["whsec_a", "whsec_b"], ["whsec_b", "whsec_a"]]).toContainEqual([after.previousSecret, after.secret]);
      });
    });

    describe("api tokens", () => {
      it("inserts, finds by hash and lists in creation order", async () => {
        const t1 = makeToken({ scopes: ["admin", "workers"], createdAt: T + 1 });
        const t0 = makeToken({ createdAt: T });
        await store.insertToken(t1);
        await store.insertToken(t0);
        expect(await system.findTokenByHash(t1.hash)).toEqual(t1);
        expect(await system.findTokenByHash("nope")).toBeUndefined();
        expect(await store.listTokens()).toEqual([t0, t1]);
      });

      it("rejects a duplicate hash", async () => {
        await store.insertToken(makeToken({ hash: "same" }));
        await expect(store.insertToken(makeToken({ hash: "same" }))).rejects.toThrow();
      });

      it("revokes once", async () => {
        const t = makeToken();
        await store.insertToken(t);
        expect(await store.revokeToken(t.id, T + 1)).toBe(true);
        expect(await store.revokeToken(t.id, T + 2)).toBe(false);
        expect(await store.revokeToken("nope", T)).toBe(false);
        expect((await system.findTokenByHash(t.hash))?.revokedAt).toBe(T + 1);
      });

      it("records when a token was last used", async () => {
        const t = makeToken();
        await store.insertToken(t);
        await store.touchToken(t.id, T + 99);
        expect((await system.findTokenByHash(t.hash))?.lastUsedAt).toBe(T + 99);
      });

      it("keeps an expiry and the token that replaced it", async () => {
        const t = makeToken({ expiresAt: T + 60_000, replacedBy: "token-x" });
        await store.insertToken(t);
        expect(await system.findTokenByHash(t.hash)).toEqual(t);
      });

      it("rotates: marks the old token replaced, brings its expiry forward (never later), and inserts the new one", async () => {
        const old = makeToken({ expiresAt: null });
        const capped = makeToken({ expiresAt: T + 10 });
        await store.insertToken(old);
        await store.insertToken(capped);
        const next = makeToken();
        expect(await store.rotateToken(old.id, next, T + 500, T)).toBe(true);
        expect(await system.findTokenByHash(old.hash)).toEqual({ ...old, replacedBy: next.id, expiresAt: T + 500 });
        expect(await system.findTokenByHash(next.hash)).toEqual(next);
        const next2 = makeToken();
        expect(await store.rotateToken(capped.id, next2, T + 500, T)).toBe(true);
        expect((await system.findTokenByHash(capped.hash))?.expiresAt).toBe(T + 10);
      });

      it("does not rotate a token that is revoked, expired, already rotated or missing, and then inserts nothing", async () => {
        const revoked = makeToken({ revokedAt: T - 1 });
        const expired = makeToken({ expiresAt: T });
        const rotated = makeToken({ replacedBy: "token-y" });
        for (const t of [revoked, expired, rotated]) await store.insertToken(t);
        for (const id of [revoked.id, expired.id, rotated.id, "nope"]) {
          const replacement = makeToken();
          expect(await store.rotateToken(id, replacement, T + 1, T)).toBe(false);
          expect(await system.findTokenByHash(replacement.hash)).toBeUndefined();
        }
      });

      it("of two rotations of one token at once, exactly one succeeds: one new token, not two", async () => {
        const t = makeToken();
        await store.insertToken(t);
        const a = makeToken();
        const b = makeToken();
        const results = await Promise.all([store.rotateToken(t.id, a, T + 1, T), store.rotateToken(t.id, b, T + 1, T)]);
        expect(results.filter(Boolean)).toHaveLength(1);
        const winner = results[0] ? a : b;
        const loser = results[0] ? b : a;
        expect((await system.findTokenByHash(t.hash))?.replacedBy).toBe(winner.id);
        expect(await system.findTokenByHash(loser.hash)).toBeUndefined();
        expect(await store.listTokens()).toHaveLength(2);
      });
    });

    // ---------------------------------------------------------------------------------------
    // The guarantees below are the ones a backend without SQLite's single writer has to
    // provide some other way (see docs/architecture.md, "Concurrency and delivery
    // guarantees"). Calls started together may land in any order or at the same time.

    /** A claim by worker `workerId` with a fresh lease token, at T unless `now` is given. */
    let claims = 0;
    const claimFrom = (queues: string[], over: Partial<ClaimParams> = {}) =>
      store.claimNext({ queues, workerId: `w${++claims}`, leaseToken: `lease-${claims}`, leaseExpiresAt: T + 1000, now: T, ...over }).then((r) => r?.job);
    const eventTypes = async (id: string) => (await store.listJobEvents(id)).map((e) => e.type);

    describe("claim order", () => {
      it("takes the highest priority across all the given queues, however they are listed", async () => {
        const [low, high, mid] = await insert(
          makeJob({ queue: "a", priority: 1, runAt: T - 50 }),
          makeJob({ queue: "c", priority: 9 }),
          makeJob({ queue: "b", priority: 5, runAt: T - 100 }),
        );
        const order: string[] = [];
        for (let c = await claimFrom(["a", "b", "c"]); c; c = await claimFrom(["a", "b", "c"])) order.push(c.id);
        expect(order).toEqual([high!.id, mid!.id, low!.id]);
      });

      it("within a priority takes the earliest run_at, then the smallest id (first in, first out)", async () => {
        const [late, early1, early2] = await insert(
          makeJob({ queue: "a", runAt: T - 1 }),
          makeJob({ queue: "b", runAt: T - 5 }),
          makeJob({ queue: "a", runAt: T - 5 }),
        );
        const order: string[] = [];
        for (let c = await claimFrom(["a", "b"]); c; c = await claimFrom(["a", "b"])) order.push(c.id);
        expect(order).toEqual([early1!.id, early2!.id, late!.id]);
      });

      it("claims made at the same moment take the best jobs, each once", async () => {
        const jobs = await insert(...Array.from({ length: 10 }, (_, i) => makeJob({ priority: i })));
        const leased = await Promise.all(Array.from({ length: 4 }, () => claimFrom(["q"])));
        const best = jobs.slice(6).map((j) => j.id);
        expect(leased.map((j) => j!.id).toSorted()).toEqual(best.toSorted());
        for (const j of jobs) expect((await get(j.id)).state).toBe(best.includes(j.id) ? "active" : "waiting");
      });
    });

    describe("queue concurrency limit", () => {
      it("is never exceeded by claims made at the same moment", async () => {
        await store.updateQueue("lim", { concurrency: 3 }, T);
        await insert(...Array.from({ length: 10 }, () => makeJob({ queue: "lim" })));
        const leased = await Promise.all(Array.from({ length: 8 }, () => claimFrom(["lim"])));
        expect(leased.filter(Boolean)).toHaveLength(3);
        expect(await store.countActive("lim")).toBe(3);
        expect((await store.countJobs("lim")).waiting).toBe(7);
      });

      it("counts active jobs only: a slot is free again once its job completes, retries, dies or is released or cancelled", async () => {
        await store.updateQueue("lim", { concurrency: 1 }, T);
        await insert(...Array.from({ length: 6 }, () => makeJob({ queue: "lim", maxAttempts: 1 })));
        const frees: ((j: Job) => Promise<unknown>)[] = [
          (j) => store.completeJob(j.id, j.leaseToken!, null, T),
          (j) => store.scheduleRetry(j.id, j.leaseToken!, "e", T + 60_000, T),
          (j) => store.markDead(j.id, j.leaseToken!, "e", T),
          (j) => store.releaseLease(j.id, j.leaseToken!, T),
          (j) => store.cancelJob(j.id, T),
        ];
        for (const free of frees) {
          const running = (await claimFrom(["lim"]))!;
          expect(await claimFrom(["lim"])).toBeUndefined();
          expect(await free(running)).toBeTruthy();
          expect(await claimFrom(["lim"]).then((j) => j && store.releaseLease(j.id, j.leaseToken!, T))).toBeTruthy();
        }
      });

      it("applies a changed limit to the next claim", async () => {
        await store.updateQueue("lim", { concurrency: 1 }, T);
        await insert(...Array.from({ length: 4 }, () => makeJob({ queue: "lim" })));
        expect(await claimFrom(["lim"])).toBeDefined();
        expect(await claimFrom(["lim"])).toBeUndefined();
        await store.updateQueue("lim", { concurrency: 2 }, T);
        expect(await claimFrom(["lim"])).toBeDefined();
        expect(await claimFrom(["lim"])).toBeUndefined();
        await store.updateQueue("lim", { concurrency: 0 }, T); // no limit
        expect(await claimFrom(["lim"])).toBeDefined();
        expect(await store.countActive("lim")).toBe(3);
      });
    });

    describe("pause", () => {
      it("stops claims from the queue until it is resumed, which restores the order", async () => {
        const [first, second] = await insert(makeJob({ queue: "p", priority: 2 }), makeJob({ queue: "p", priority: 1 }));
        await store.updateQueue("p", { paused: true }, T);
        expect(await claimFrom(["p"])).toBeUndefined();
        await store.updateQueue("p", { paused: false }, T);
        expect((await claimFrom(["p"]))?.id).toBe(first!.id);
        expect((await claimFrom(["p"]))?.id).toBe(second!.id);
      });

      it("once a pause has returned, no claim takes a job from the queue, even with claims in flight", async () => {
        await insert(...Array.from({ length: 20 }, () => makeJob({ queue: "p" })));
        const inFlight = Array.from({ length: 5 }, () => claimFrom(["p"]));
        await store.updateQueue("p", { paused: true }, T);
        const activeAtPause = await store.countActive("p");
        const after = await Promise.all(Array.from({ length: 5 }, () => claimFrom(["p"])));
        expect(after.filter(Boolean)).toEqual([]);
        const before = (await Promise.all(inFlight)).filter(Boolean);
        // Claims that were in flight either landed before the pause or took nothing.
        expect(before).toHaveLength(activeAtPause);
        expect(await store.countActive("p")).toBe(activeAtPause);
      });

      it("leaves running jobs alone: they can still heartbeat and complete", async () => {
        await insert(makeJob({ queue: "p" }));
        const running = (await claimFrom(["p"]))!;
        await store.updateQueue("p", { paused: true }, T);
        expect(await store.extendLease(running.id, running.leaseToken!, T + 5000, T + 1)).toBe(true);
        expect((await store.completeJob(running.id, running.leaseToken!, null, T + 2))?.job.state).toBe("completed");
      });
    });

    // Every call that needs the lease, after the lease was lost in each way it can be lost. The
    // job must be exactly as the current holder (or whatever took the lease) left it.
    describe.each<[string, (id: string, token: string) => Promise<unknown>]>([
      ["extendLease", (id, t) => store.extendLease(id, t, T + 5000, T + 2)],
      ["updateProgress", (id, t) => store.updateProgress(id, t, 0.5, T + 2)],
      ["completeJob", (id, t) => store.completeJob(id, t, { stale: true }, T + 2)],
      ["scheduleRetry", (id, t) => store.scheduleRetry(id, t, "stale", T + 2000, T + 2)],
      ["markDead", (id, t) => store.markDead(id, t, "stale", T + 2)],
      ["releaseLease", (id, t) => store.releaseLease(id, t, T + 2)],
    ])("%s with a lost lease", (_name, call) => {
      /** Claim the job as w-old, lose the lease with `lose`, and check `call` changes nothing. */
      async function staleCallChangesNothing(lose: (job: Job) => Promise<unknown>) {
        await insert(makeJob({ backoff: { type: "fixed", delayMs: 0 } }));
        const old = (await claimFrom(["q"]))!;
        await lose(old);
        const before = await get(old.id);
        const history = await eventTypes(old.id);
        expect(Boolean(await call(old.id, old.leaseToken!))).toBe(false);
        expect(await get(old.id)).toEqual(before);
        expect(await eventTypes(old.id)).toEqual(history);
      }

      it("changes nothing after the lease expired, was reaped and another worker claimed the job", async () => {
        await staleCallChangesNothing(async (old) => {
          const reaped = await store.expireLease({ id: old.id, leaseToken: old.leaseToken, leaseExpiresAt: old.leaseExpiresAt!, now: T + 1001, error: "lease expired", retryAt: T + 1001, event: null });
          expect(reaped?.job.state).toBe("delayed");
          expect((await system.promoteDelayed(T + 1001, 10)).jobs.length).toBe(1);
          expect((await claimFrom(["q"], { now: T + 1001 }))?.id).toBe(old.id);
        });
      });

      it("changes nothing after the job was released and claimed again", async () => {
        await staleCallChangesNothing(async (old) => {
          expect(await store.releaseLease(old.id, old.leaseToken!, T + 1)).toBeDefined();
          expect((await claimFrom(["q"], { now: T + 1 }))?.id).toBe(old.id);
        });
      });

      it("changes nothing after the job was cancelled", async () => {
        await staleCallChangesNothing((old) => store.cancelJob(old.id, T + 1));
      });

      it("changes nothing after the job was cancelled and retried", async () => {
        await staleCallChangesNothing(async (old) => {
          await store.cancelJob(old.id, T + 1);
          expect((await store.retryJob(old.id, T + 1))?.job.state).toBe("waiting");
        });
      });
    });

    describe("unique keys under concurrency", () => {
      const enqueued = (job: Job) => ({ jobId: job.id, type: "enqueued", data: null, at: T });

      it("inserts made at the same moment with one key store one job, and every caller gets it back", async () => {
        const candidates = Array.from({ length: 5 }, () => makeJob({ uniqueKey: "k" }));
        const results = await Promise.all(candidates.map((job) => store.insertJobs([job], [enqueued(job)])));
        const holders = results.map((r) => r.jobs[0]!);
        const winner = candidates.find((c) => c.id === holders[0]!.id)!;
        expect(holders).toEqual(candidates.map(() => winner));
        expect((await store.listJobs({})).items).toEqual([winner]);
        for (const c of candidates) expect(await eventTypes(c.id)).toEqual(c === winner ? ["enqueued"] : []);
      });

      it("a retry and an insert racing for one key leave exactly one unfinished job with it", async () => {
        const [old] = await insert(makeJob({ state: "dead", uniqueKey: "k", finishedAt: T }));
        const fresh = makeJob({ uniqueKey: "k" });
        const [retried, inserted] = await Promise.allSettled([store.retryJob(old!.id, T + 1), store.insertJobs([fresh], [enqueued(fresh)])]);
        const unfinished = (await store.listJobs({})).items.filter((j) => j.uniqueKey === "k" && j.state === "waiting");
        expect(unfinished).toHaveLength(1);
        expect(inserted.status).toBe("fulfilled");
        const holder = (inserted as PromiseFulfilledResult<Awaited<ReturnType<TenantStore["insertJobs"]>>>).value.jobs[0]!;
        expect(holder.id).toBe(unfinished[0]!.id);
        if (retried.status === "fulfilled") {
          // The retry landed first: the insert got the revived job back.
          expect(holder.id).toBe(old!.id);
          expect(await store.getJob(fresh.id)).toBeUndefined();
        } else {
          // The insert landed first: the retry was refused.
          expect(retried.reason).toBeInstanceOf(ConflictError);
          expect(holder.id).toBe(fresh.id);
          expect((await get(old!.id)).state).toBe("dead");
        }
      });

      it("frees the key once its holder finishes, however it finishes", async () => {
        const finishes: ((j: Job) => Promise<unknown>)[] = [
          (j) => store.completeJob(j.id, j.leaseToken!, null, T),
          (j) => store.markDead(j.id, j.leaseToken!, "e", T),
          (j) => store.cancelJob(j.id, T),
        ];
        for (const [i, finish] of finishes.entries()) {
          // A queue per round, so that each claim takes this round's job.
          const [key, queue] = [`k${i}`, `q${i}`];
          await insert(makeJob({ queue, uniqueKey: key }));
          const holder = (await claimFrom([queue]))!;
          expect((await store.insertJobs([makeJob({ queue, uniqueKey: key })], [])).jobs[0]!.id).toBe(holder.id);
          await finish(holder);
          const next = makeJob({ queue, uniqueKey: key });
          expect((await store.insertJobs([next], [])).jobs[0]!.id).toBe(next.id);
        }
      });
    });

    describe("a dependent is settled exactly once", () => {
      const edge = (child: Job, parent: Job, onFailure: FailurePolicy = "fail") => ({ childId: child.id, parentId: parent.id, onFailure });
      /** Every job id a set of results reports as changed. */
      const changed = (...lists: { job: Job }[][]) => lists.flat().map((t) => t.job.id);

      it("two dependencies completing at the same moment release their dependent once", async () => {
        const [a, b] = await insert(makeJob({ state: "active", leaseToken: "a" }), makeJob({ state: "active", leaseToken: "b" }));
        const kid = makeJob({ state: "blocked" });
        await store.insertJobs([kid], [], [edge(kid, a!), edge(kid, b!)]);
        const [ra, rb] = await Promise.all([store.completeJob(a!.id, "a", null, T + 1), store.completeJob(b!.id, "b", null, T + 1)]);
        expect((await get(kid.id)).state).toBe("waiting");
        expect(await eventTypes(kid.id)).toEqual(["unblocked"]);
        expect(changed(ra!.dependents, rb!.dependents)).toEqual([kid.id]);
      });

      // The process that releases a dependent may read its clock a little earlier than the one
      // that created it did (reading the clock and taking the lock are separate steps; processes
      // and hosts have their own clocks). A dependent that was due when it was created is still
      // released as waiting; only one given a later run time is delayed.
      it("releases a due dependent as waiting even when the releasing clock is behind its creator's", async () => {
        const [a, b] = await insert(makeJob({ state: "active", leaseToken: "a" }), makeJob({ state: "active", leaseToken: "b" }));
        const due = makeJob({ state: "blocked", createdAt: T + 5, updatedAt: T + 5, runAt: T + 5 });
        const later = makeJob({ state: "blocked", createdAt: T + 5, updatedAt: T + 5, runAt: T + 9 });
        await store.insertJobs([due, later], [], [edge(due, a!), edge(later, b!)]);
        const res = await store.completeJob(a!.id, "a", null, T + 3);
        expect(res!.dependents).toEqual([{ job: await get(due.id), from: "blocked", cause: a!.id, blockedMs: 0 }]);
        expect(await get(due.id)).toMatchObject({ state: "waiting", runAt: T + 5, updatedAt: T + 3 });
        expect(await store.listJobEvents(due.id).then((e) => e.map((x) => x.data))).toEqual([{ state: "waiting" }]);
        await store.completeJob(b!.id, "b", null, T + 3);
        expect(await get(later.id)).toMatchObject({ state: "delayed", runAt: T + 9 });
      });

      it("two fail dependencies dying at the same moment cancel their dependent once", async () => {
        const [a, b] = await insert(makeJob({ state: "active", leaseToken: "a" }), makeJob({ state: "active", leaseToken: "b" }));
        const kid = makeJob({ state: "blocked" });
        await store.insertJobs([kid], [], [edge(kid, a!), edge(kid, b!)]);
        const [ra, rb] = await Promise.all([store.markDead(a!.id, "a", "boom", T + 1), store.markDead(b!.id, "b", "boom", T + 1)]);
        expect((await get(kid.id)).state).toBe("cancelled");
        expect(await eventTypes(kid.id)).toEqual(["cancelled"]);
        expect(changed(ra!.dependents, rb!.dependents)).toEqual([kid.id]);
      });

      it("a dependent inserted while its dependency completes is released once, whichever lands first", async () => {
        const [a] = await insert(makeJob({ state: "active", leaseToken: "a" }));
        const kid = makeJob({ state: "blocked" });
        const [inserted, completed] = await Promise.all([store.insertJobs([kid], [], [edge(kid, a!)]), store.completeJob(a!.id, "a", null, T + 1)]);
        expect((await get(kid.id)).state).toBe("waiting");
        expect(await eventTypes(kid.id)).toEqual(["unblocked"]);
        expect(changed(inserted.settled, completed!.dependents)).toEqual([kid.id]);
      });

      it("the last two jobs of a flow finishing at the same moment record one verdict", async () => {
        const jobs = ["k0", "k1"].map((flowKey, i) => makeJob({ flowId: "fc", flowKey, state: "active", leaseToken: `t${i}` }));
        await store.insertFlow({ id: "fc", jobs, dependencies: [], events: [] });
        const results = await Promise.all(jobs.map((j, i) => store.completeJob(j.id, `t${i}`, null, T + 1)));
        const verdicts = results.flatMap((r) => r!.flowOutcomes);
        expect(verdicts).toEqual([{ tenantId: DEFAULT_TENANT, flowId: "fc", event: "flow.completed", reason: null, jobId: null, at: T + 1, dispatchedAt: null }]);
        expect(await store.getFlowOutcome("fc")).toEqual(verdicts[0]);
      });
    });

    // Equal sort keys are ordered by id, the same way on every backend (not, say, by insertion,
    // which only some databases keep). Everything is inserted in reverse id order.
    describe("ties are ordered by id", () => {
      const ids = ["b-2", "b-1", "a-2", "a-1"];
      const sorted = [...ids].sort();

      it("webhooks, API tokens and a webhook's deliveries (newest first, then by id descending)", async () => {
        for (const id of ids) await store.insertWebhook(makeWebhook({ id, createdAt: T }));
        expect((await store.listWebhooks()).map((w) => w.id)).toEqual(sorted);
        for (const id of ids) await store.insertToken(makeToken({ id, hash: `h-${id}`, createdAt: T }));
        expect((await store.listTokens()).map((t) => t.id)).toEqual(sorted);
        for (const id of ids) await store.insertDelivery(makeDelivery("a-1", { id: `d-${id}`, createdAt: T, nextAttemptAt: T }));
        expect((await store.listDeliveries("a-1", 10)).map((d) => d.id)).toEqual(sorted.map((id) => `d-${id}`).reverse());
        expect((await system.findPendingDeliveries(10)).map((d) => d.id)).toEqual(sorted.map((id) => `d-${id}`));
        expect((await system.findPendingDeliveries(1)).map((d) => d.id)).toEqual(["d-a-1"]);
      });

      it("expired leases and due schedules", async () => {
        for (const id of ids) await store.insertJob(makeJob({ id, state: "active", leaseToken: id, leaseExpiresAt: T - 1 }));
        expect((await system.findExpiredLeases(T, 10)).map((j) => j.id)).toEqual(sorted);
        expect((await system.findExpiredLeases(T, 2)).map((j) => j.id)).toEqual(sorted.slice(0, 2));
        for (const id of ids) await store.insertSchedule(makeSchedule({ id, name: `s-${id}`, nextRunAt: T }));
        expect((await system.findDueSchedules(T, 10)).map((x) => x.id)).toEqual(sorted);
        expect((await system.findDueSchedules(T, 1)).map((x) => x.id)).toEqual(["a-1"]);
      });

      it("the promoter's and retention's batches", async () => {
        for (const id of ids) await store.insertJob(makeJob({ id: `p-${id}`, state: "delayed", runAt: T - 1 }));
        expect((await system.promoteDelayed(T, 1)).jobs.length).toBe(1);
        expect((await get("p-a-1")).state).toBe("waiting");
        for (const id of ids) await store.insertJob(makeJob({ id: `r-${id}`, state: "completed", finishedAt: T - 1 }));
        expect(await system.deleteFinishedBefore(T, 1)).toBe(1);
        expect(await store.getJob("r-a-1")).toBeUndefined();
        expect(await store.getJob("r-a-2")).toBeDefined();
      });
    });

    describe("NUL characters", () => {
      const NUL_ERROR = "bad\0byte";
      const STORED = "bad\uFFFDbyte";

      it.each<[string, (j: Job) => Promise<unknown>, Record<string, unknown>]>([
        ["markDead", (j) => store.markDead(j.id, "tok", NUL_ERROR, T), { state: "dead" }],
        ["scheduleRetry", (j) => store.scheduleRetry(j.id, "tok", NUL_ERROR, T + 10, T), { state: "delayed" }],
        [
          "expireLease",
          (j) => store.expireLease({ id: j.id, leaseToken: "tok", leaseExpiresAt: T - 1, now: T, error: NUL_ERROR, retryAt: null, event: null }),
          { state: "dead" },
        ],
      ])("%s stores error text with NUL replaced by U+FFFD", async (_name, fail, expected) => {
        const [j] = await insert(makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T - 1, attempts: 1 }));
        expect(await fail(j!)).toBeDefined();
        expect(await get(j!.id)).toMatchObject({ ...expected, lastError: STORED });
        for (const e of await store.listJobEvents(j!.id)) expect(JSON.stringify(e.data)).not.toContain("\\u0000");
      });

      it("a dependent cancelled by a dead job gets that job's error without NUL", async () => {
        const [p] = await insert(makeJob({ state: "active", leaseToken: "tok" }));
        const kid = makeJob({ state: "blocked" });
        await store.insertJobs([kid], [], [{ childId: kid.id, parentId: p!.id, onFailure: "fail" }]);
        await store.markDead(p!.id, "tok", NUL_ERROR, T);
        expect((await get(kid.id)).lastError).toBe(`dependency ${p!.id} is dead: ${STORED}`);
      });

      it("refuses a claim by a worker id with NUL with a ValidationError, leasing nothing", async () => {
        const [j] = await insert(makeJob());
        await expect(claimFrom(["q"], { workerId: "w\0" })).rejects.toThrow(new ValidationError("workerId must not contain NUL characters"));
        expect(await get(j!.id)).toEqual(j);
      });

      it("refuses a NUL in a unique key with a ValidationError, storing nothing, on every insert path", async () => {
        const bad = () => makeJob({ uniqueKey: "a\0b" });
        const schedule = makeSchedule({ nextRunAt: T });
        await store.insertSchedule(schedule);
        const attempts: (() => Promise<unknown>)[] = [
          () => store.insertJob(bad()),
          () => store.insertJobs([makeJob(), bad()], []),
          () => store.insertFlow({ id: "fn", jobs: [{ ...bad(), flowId: "fn", flowKey: "k" }], dependencies: [], events: [] }),
          () => store.fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T, job: bad() }),
        ];
        for (const attempt of attempts) {
          const err = await attempt().then(() => undefined, (e: unknown) => e);
          expect(err).toBeInstanceOf(ValidationError);
          expect((err as Error).message).toMatch(/uniqueKey must not contain NUL characters$/);
        }
        expect((await store.listJobs({})).items).toEqual([]);
        expect((await store.getSchedule(schedule.id))?.nextRunAt).toBe(T);
      });
    });

    describe("numbers", () => {
      it("stores the extremes Conveyor accepts exactly", async () => {
        const lowest = makeJob({
          priority: -1000,
          runAt: 0,
          createdAt: 0,
          updatedAt: 0,
          timeoutMs: 0,
          progress: 0.1 + 0.2, // not representable as a float4
        });
        const highest = makeJob({
          state: "active",
          priority: 1000,
          attempts: Number.MAX_SAFE_INTEGER - 1,
          maxAttempts: Number.MAX_SAFE_INTEGER,
          timeoutMs: MAX_TIMEOUT_MS,
          runAt: MAX_RUN_AT,
          createdAt: MAX_RUN_AT,
          updatedAt: MAX_RUN_AT,
          startedAt: MAX_RUN_AT,
          finishedAt: MAX_RUN_AT,
          leaseToken: "tok",
          leaseExpiresAt: MAX_RUN_AT,
          progress: 1 / 3,
        });
        await insert(lowest, highest);
        expect(await get(lowest.id)).toEqual(lowest);
        expect(await get(highest.id)).toEqual(highest);

        const queue = makeQueue({ name: "big", concurrency: Number.MAX_SAFE_INTEGER, rateLimitMax: Number.MAX_SAFE_INTEGER, rateLimitIntervalMs: MAX_DELAY_MS, defaultMaxAttempts: Number.MAX_SAFE_INTEGER, createdAt: MAX_RUN_AT, updatedAt: MAX_RUN_AT });
        const { name: _name, createdAt: _c, updatedAt: _u, ...settings } = queue;
        await store.updateQueue("big", settings, MAX_RUN_AT);
        expect(await store.getQueue("big")).toEqual(queue);
        const schedule = makeSchedule({ nextRunAt: MAX_RUN_AT, lastRunAt: MAX_RUN_AT, createdAt: MAX_RUN_AT, updatedAt: MAX_RUN_AT });
        await store.insertSchedule(schedule);
        expect(await store.getSchedule(schedule.id)).toEqual(schedule);
        const hook = makeWebhook({ createdAt: MAX_RUN_AT });
        await store.insertWebhook(hook);
        const delivery = makeDelivery(hook.id, { attempts: Number.MAX_SAFE_INTEGER, nextAttemptAt: MAX_RUN_AT, createdAt: MAX_RUN_AT, updatedAt: MAX_RUN_AT });
        await store.insertDelivery(delivery);
        expect(await store.listDeliveries(hook.id, 1)).toEqual([delivery]);
        await store.appendJobEvent(lowest.id, "x", null, MAX_RUN_AT);
        expect((await store.listJobEvents(lowest.id))[0]!.at).toBe(MAX_RUN_AT);
      });

      it("compares times exactly at the extremes", async () => {
        const [latest] = await insert(makeJob({ runAt: MAX_RUN_AT }));
        expect(await claimFrom(["q"], { now: MAX_RUN_AT - 1 })).toBeUndefined();
        const leased = (await claimFrom(["q"], { now: MAX_RUN_AT, leaseExpiresAt: MAX_RUN_AT }))!;
        expect(leased.id).toBe(latest!.id);
        expect(await system.findExpiredLeases(MAX_RUN_AT, 10)).toEqual([]);
        const lost = { id: latest!.id, leaseToken: leased.leaseToken, now: MAX_RUN_AT, error: "x", retryAt: MAX_RUN_AT, event: null };
        expect(await store.expireLease({ ...lost, leaseExpiresAt: MAX_RUN_AT - 1 })).toBeUndefined();
        expect((await store.expireLease({ ...lost, leaseExpiresAt: MAX_RUN_AT }))?.job.state).toBe("delayed");
      });
    });

    // Conveyor normalises what it is given before the store sees it. These run through the
    // store under test, so that what is stored and read back is checked on every backend.
    describe("through Conveyor: whole milliseconds, limits and NUL", () => {
      let conveyor: Conveyor;
      let broker: Broker;
      const enqueue = (over: Partial<EnqueueRequest> = {}) => conveyor.enqueue({ queue: "q", name: "x", ...over });

      beforeEach(() => {
        conveyor = new Conveyor({ store: system, clock: new ManualClock(T) });
        broker = new Broker(conveyor, { random: () => 0.5 });
      });

      it("rounds delayMs, runAt, timeoutMs and backoff values to whole milliseconds, and stores them so", async () => {
        const cases: [Partial<EnqueueRequest>, Partial<Job>][] = [
          [{ delayMs: 1.4 }, { runAt: T + 1, state: "delayed" }],
          [{ delayMs: 1.5 }, { runAt: T + 2 }],
          [{ delayMs: 0.4 }, { runAt: T, state: "waiting" }],
          [{ runAt: T + 0.5 }, { runAt: T + 1, state: "delayed" }],
          [{ runAt: 0.4 }, { runAt: 0, state: "waiting" }],
          [{ timeoutMs: 2.5 }, { timeoutMs: 3 }],
          [{ timeoutMs: 0.2 }, { timeoutMs: 0 }],
          [{ backoff: { type: "fixed", delayMs: 10.4 } }, { backoff: { type: "fixed", delayMs: 10 } }],
          [{ backoff: { type: "linear", stepMs: 2.5, maxMs: 7.49 } }, { backoff: { type: "linear", stepMs: 3, maxMs: 7 } }],
          [
            { backoff: { type: "exponential", baseMs: 0.6, maxMs: 99.5, jitter: false } },
            { backoff: { type: "exponential", baseMs: 1, maxMs: 100, jitter: false } },
          ],
        ];
        for (const [request, expected] of cases) {
          const job = await enqueue(request);
          expect({ request, job }).toMatchObject({ request, job: expected });
          expect(await get(job.id)).toEqual(job);
        }
      });

      it("rounds the times of a flow's jobs too", async () => {
        const flow = await conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x", delayMs: 2.6, timeoutMs: 0.5 }] });
        expect(flow.jobs[0]).toMatchObject({ runAt: T + 3, timeoutMs: 1 });
      });

      it("rounds retryInMs", async () => {
        const job = await enqueue();
        const lease = (await broker.claim(["q"], "w"))!;
        expect((await broker.fail(job.id, lease.token, "e", { retryInMs: 2.5 })).runAt).toBe(T + 3);
      });

      it("accepts values that round to the limits", async () => {
        expect((await enqueue({ delayMs: MAX_DELAY_MS + 0.4 })).runAt).toBe(T + MAX_DELAY_MS);
        expect((await enqueue({ runAt: MAX_RUN_AT + 0.4 })).runAt).toBe(MAX_RUN_AT);
        expect((await enqueue({ timeoutMs: MAX_TIMEOUT_MS + 0.4 })).timeoutMs).toBe(MAX_TIMEOUT_MS);
        expect((await enqueue({ maxAttempts: Number.MAX_SAFE_INTEGER })).maxAttempts).toBe(Number.MAX_SAFE_INTEGER);
      });

      it.each<[string, Partial<EnqueueRequest>, string]>([
        ["a negative delay that would round to 0", { delayMs: -0.4 }, "delayMs must be a non-negative number"],
        ["a delay that rounds past 100 years", { delayMs: MAX_DELAY_MS + 0.5 }, `delayMs must be at most ${MAX_DELAY_MS} (100 years)`],
        ["a runAt before 1970 that would round to 0", { runAt: -0.1 }, "runAt must be between"],
        ["a runAt that rounds past 9999", { runAt: MAX_RUN_AT + 0.5 }, "runAt must be between"],
        // A timer can't wait longer (was KB-29: such a timeout fired at once).
        ["a timeout longer than a timer can wait", { timeoutMs: MAX_TIMEOUT_MS + 1 }, `timeoutMs must be at most ${MAX_TIMEOUT_MS} (about 24.8 days)`],
        ["a timeout that rounds past that", { timeoutMs: MAX_TIMEOUT_MS + 0.5 }, `timeoutMs must be at most ${MAX_TIMEOUT_MS} (about 24.8 days)`],
        ["a timeout of 1e300", { timeoutMs: 1e300 }, "timeoutMs must be at most"],
        ["a negative timeout", { timeoutMs: -0.4 }, "timeoutMs must be a non-negative number"],
        ["maxAttempts beyond the safe integers", { maxAttempts: 2 ** 53 }, "maxAttempts must be a positive integer"],
        ["maxAttempts of 1e300", { maxAttempts: 1e300 }, "maxAttempts must be a positive integer"],
        ["a backoff cap that rounds past 100 years", { backoff: { type: "exponential", baseMs: 1, maxMs: MAX_DELAY_MS + 0.5 } }, "backoff.maxMs must be at most"],
        ["a NUL in the unique key", { uniqueKey: "user\0:1" }, "uniqueKey must not contain NUL characters"],
      ])("rejects %s with a ValidationError, storing nothing", async (_label, request, message) => {
        await expect(enqueue(request)).rejects.toThrow(ValidationError);
        await expect(enqueue(request)).rejects.toThrow(message);
        await expect(conveyor.enqueueBulk([{ queue: "q", name: "ok" }, { queue: "q", name: "x", ...request }])).rejects.toThrow(message);
        expect((await store.listJobs({})).items).toEqual([]);
      });

      it("refuses a worker id with NUL, claiming nothing", async () => {
        await enqueue();
        await expect(broker.claim(["q"], "w\0")).rejects.toThrow(new ValidationError("workerId must not contain NUL characters"));
        expect((await store.countJobs()).active).toBe(0);
      });

      it("rejects a retryInMs that rounds past 100 years, changing nothing", async () => {
        const job = await enqueue();
        const lease = (await broker.claim(["q"], "w"))!;
        await expect(broker.fail(job.id, lease.token, "e", { retryInMs: MAX_DELAY_MS + 0.5 })).rejects.toThrow(ValidationError);
        expect(await get(job.id)).toMatchObject({ state: "active", leaseToken: lease.token, lastError: null });
      });

      it("records a failure whose message contains NUL with U+FFFD, in the job, its history and the events emitted", async () => {
        const job = await enqueue({ maxAttempts: 1 });
        const emitted: string[] = [];
        conveyor.events.on("job.dead", (_j, message) => emitted.push(message));
        const lease = (await broker.claim(["q"], "w"))!;
        const dead = await broker.fail(job.id, lease.token, new Error("disk\0full"));
        expect(dead).toMatchObject({ state: "dead", lastError: "disk\uFFFDfull" });
        expect(await get(job.id)).toEqual(dead);
        expect((await store.listJobEvents(job.id)).at(-1)!.data).toEqual({ error: "disk\uFFFDfull", attempts: 1 });
        expect(emitted).toEqual(["disk\uFFFDfull"]);
      });
    });

    // Concurrency groups (docs/concurrency-groups.md): the key a job is enqueued with, and the
    // limits stored per tenant, queue and key. Claims don't read either yet.
    describe("concurrency groups: keys and limits", () => {
      let conveyor: Conveyor;
      const enqueue = (over: Partial<EnqueueRequest> = {}) => conveyor.enqueue({ queue: "q", name: "x", ...over });
      const limit = (over: Partial<GroupLimit> = {}): GroupLimit => ({ tenantId: DEFAULT_TENANT, queue: "q", concurrencyKey: "k", limit: 1, createdAt: T, updatedAt: T, ...over });

      beforeEach(() => {
        conveyor = new Conveyor({ store: system, clock: new ManualClock(T) });
      });

      describe("enqueue", () => {
        it("stores a job's key and reads it back; a job enqueued without one (or with null) has none", async () => {
          const keyed = await enqueue({ concurrencyKey: "customer:42" });
          const plain = await enqueue();
          const explicitNull = await enqueue({ concurrencyKey: null });
          expect(keyed.concurrencyKey).toBe("customer:42");
          expect(plain.concurrencyKey).toBeNull();
          expect(explicitNull.concurrencyKey).toBeNull();
          for (const job of [keyed, plain, explicitNull]) expect(await get(job.id)).toEqual(job);
          expect((await store.listJobs({})).items.map((j) => j.concurrencyKey)).toEqual([null, null, "customer:42"]);
        });

        it("stores each job's own key in a bulk enqueue and in a flow", async () => {
          const bulk = await conveyor.enqueueBulk([
            { queue: "q", name: "x", concurrencyKey: "a" },
            { queue: "q", name: "x" },
            { queue: "other", name: "x", concurrencyKey: "a" },
          ]);
          expect(bulk.map((j) => [j.queue, j.concurrencyKey])).toEqual([["q", "a"], ["q", null], ["other", "a"]]);
          const flow = await conveyor.enqueueFlow({
            jobs: [
              { key: "first", queue: "q", name: "x", concurrencyKey: "api:stripe" },
              { key: "then", queue: "q", name: "x", dependsOn: ["first"] },
            ],
          });
          expect(flow.jobs.map((j) => j.concurrencyKey)).toEqual(["api:stripe", null]);
          for (const job of [...bulk, ...flow.jobs]) expect((await get(job.id)).concurrencyKey).toBe(job.concurrencyKey);
        });

        it("keeps the key through a claim, a failure and a retry (the same row)", async () => {
          const job = await enqueue({ concurrencyKey: "k", maxAttempts: 1 });
          const broker = new Broker(conveyor, { random: () => 0.5 });
          const lease = (await broker.claim(["q"], "w"))!;
          expect(lease.job.concurrencyKey).toBe("k");
          expect((await broker.fail(job.id, lease.token, "boom")).concurrencyKey).toBe("k");
          expect((await conveyor.retry(job.id)).concurrencyKey).toBe("k");
          expect(await get(job.id)).toMatchObject({ state: "waiting", concurrencyKey: "k" });
        });

        it("accepts a key of exactly 256 characters, and any characters but NUL", async () => {
          for (const key of ["k".repeat(256), "ä 📨 \u00a0/:?#", "a"]) expect((await get((await enqueue({ concurrencyKey: key })).id)).concurrencyKey).toBe(key);
        });

        it.each<[string, unknown, string]>([
          ["an empty key", "", "concurrencyKey must be 1-256 characters"],
          ["a key of 257 characters", "k".repeat(257), "concurrencyKey must be 1-256 characters"],
          ["a NUL in the key", "customer\0:1", "concurrencyKey must not contain NUL characters"],
          ["a key that isn't a string", 42, "concurrencyKey must be a string"],
        ])("rejects %s with a ValidationError, storing nothing", async (_label, concurrencyKey, message) => {
          const request = { concurrencyKey } as Partial<EnqueueRequest>;
          await expect(enqueue(request)).rejects.toThrow(new ValidationError(message));
          await expect(conveyor.enqueueBulk([{ queue: "q", name: "ok" }, { queue: "q", name: "x", ...request }])).rejects.toThrow(message);
          await expect(conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x", ...request }] })).rejects.toThrow(message);
          expect((await store.listJobs({})).items).toEqual([]);
        });

        it("the store refuses a NUL in a key with a ValidationError, storing nothing, on every insert path", async () => {
          const bad = () => makeJob({ concurrencyKey: "a\0b" });
          const schedule = makeSchedule({ nextRunAt: T });
          await store.insertSchedule(schedule);
          const attempts: (() => Promise<unknown>)[] = [
            () => store.insertJob(bad()),
            () => store.insertJobs([makeJob(), bad()], []),
            () => store.insertFlow({ id: "fn", jobs: [{ ...bad(), flowId: "fn", flowKey: "k" }], dependencies: [], events: [] }),
            () => store.fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T, job: bad() }),
          ];
          for (const attempt of attempts) {
            const err = await attempt().then(() => undefined, (e: unknown) => e);
            expect(err).toBeInstanceOf(ValidationError);
            expect((err as Error).message).toMatch(/concurrencyKey must not contain NUL characters$/);
          }
          expect((await store.listJobs({})).items).toEqual([]);
          expect((await store.getSchedule(schedule.id))?.nextRunAt).toBe(T);
        });
      });

      describe("limits", () => {
        it("stores a limit and reads it back; a group without one has none", async () => {
          expect(await store.getGroupLimit("q", "k")).toBeUndefined();
          expect(bare(await store.setGroupLimit("q", "k", 3, T))).toEqual({ before: undefined, after: limit({ limit: 3 }) });
          expect(await store.getGroupLimit("q", "k")).toEqual(limit({ limit: 3 }));
          // The same key in another queue, or another key in the queue, is another group.
          expect(await store.getGroupLimit("other", "k")).toBeUndefined();
          expect(await store.getGroupLimit("q", "K")).toBeUndefined();
        });

        it("updating replaces limit and updatedAt and keeps createdAt, touching no other group", async () => {
          await store.setGroupLimit("q", "k", 3, T);
          await store.setGroupLimit("q", "other", 5, T);
          await store.setGroupLimit("q2", "k", 7, T);
          expect(bare(await store.setGroupLimit("q", "k", 1, T + 10))).toEqual({ before: limit({ limit: 3 }), after: limit({ limit: 1, updatedAt: T + 10 }) });
          expect(await store.getGroupLimit("q", "k")).toEqual(limit({ limit: 1, updatedAt: T + 10 }));
          expect(await store.getGroupLimit("q", "other")).toEqual(limit({ concurrencyKey: "other", limit: 5 }));
          expect(await store.getGroupLimit("q2", "k")).toEqual(limit({ queue: "q2", limit: 7 }));
        });

        it("removes a limit once: true, then false; the group has none afterwards and the others keep theirs", async () => {
          await store.setGroupLimit("q", "k", 3, T);
          await store.setGroupLimit("q", "kept", 2, T);
          expect(bare(await store.deleteGroupLimit("q", "k", T + 1))).toEqual({ removed: limit({ limit: 3 }) });
          expect(await store.deleteGroupLimit("q", "k", T + 2)).toEqual({ removed: undefined, events: [] });
          expect(await store.deleteGroupLimit("q", "never", T + 2)).toEqual({ removed: undefined, events: [] });
          expect(await store.getGroupLimit("q", "k")).toBeUndefined();
          expect(await store.getGroupLimit("q", "kept")).toEqual(limit({ concurrencyKey: "kept", limit: 2 }));
          // Set again after removal: a new limit, created now.
          expect((await store.setGroupLimit("q", "k", 4, T + 20)).after).toEqual(limit({ limit: 4, createdAt: T + 20, updatedAt: T + 20 }));
        });

        it("lists a queue's limits in byte order of their keys, a page at a time", async () => {
          for (const key of ["ä", "b", "B", "a", "a1"]) await store.setGroupLimit("q", key, 1, T);
          await store.setGroupLimit("other", "a", 1, T);
          const all = await store.listGroupLimits({ queue: "q" });
          expect(all).toEqual({ items: ["B", "a", "a1", "b", "ä"].map((k) => limit({ concurrencyKey: k })), nextCursor: null });
          const first = await store.listGroupLimits({ queue: "q", limit: 2 });
          expect(first).toEqual({ items: [limit({ concurrencyKey: "B" }), limit({ concurrencyKey: "a" })], nextCursor: JSON.stringify(["q", "a"]) });
          const second = await store.listGroupLimits({ queue: "q", cursor: first.nextCursor!, limit: 2 });
          expect(second.items.map((l) => l.concurrencyKey)).toEqual(["a1", "b"]);
          const third = await store.listGroupLimits({ queue: "q", cursor: second.nextCursor!, limit: 2 });
          expect(third).toEqual({ items: [limit({ concurrencyKey: "ä" })], nextCursor: null });
          // Clamped to 1..500; a queue without limits lists none.
          expect((await store.listGroupLimits({ queue: "q", limit: 0 })).items).toHaveLength(1);
          expect(await store.listGroupLimits({ queue: "none" })).toEqual({ items: [], nextCursor: null });
        });

        it("lists every queue's limits without a queue, in queue then key order, paging across queues", async () => {
          for (const [queue, key] of [["b", "x"], ["a", "z"], ["a", "y"], ["c", "a"]]) await store.setGroupLimit(queue!, key!, 1, T);
          const seen: string[] = [];
          let cursor: string | undefined;
          for (let i = 0; i < 10; i++) {
            const page = await store.listGroupLimits({ cursor, limit: 3 });
            seen.push(...page.items.map((l) => `${l.queue}/${l.concurrencyKey}`));
            if (!page.nextCursor) break;
            cursor = page.nextCursor;
          }
          expect(seen).toEqual(["a/y", "a/z", "b/x", "c/a"]);
          await expect(store.listGroupLimits({ cursor: "not json" })).rejects.toThrow(new ValidationError("invalid cursor"));
          await expect(store.listGroupLimits({ cursor: "[1,2]" })).rejects.toThrow(ValidationError);
        });

        it("stores limit up to the largest safe integer exactly", async () => {
          await store.setGroupLimit("q", "k", Number.MAX_SAFE_INTEGER, MAX_RUN_AT);
          expect(await store.getGroupLimit("q", "k")).toEqual(limit({ limit: Number.MAX_SAFE_INTEGER, createdAt: MAX_RUN_AT, updatedAt: MAX_RUN_AT }));
        });

        it.each<[string, [string, string, number], string]>([
          ["limit 0 (no limit is deleteGroupLimit)", ["q", "k", 0], "limit must be a positive integer"],
          ["a negative limit", ["q", "k", -1], "limit must be a positive integer"],
          ["a fractional limit", ["q", "k", 1.5], "limit must be a positive integer"],
          ["a NaN limit", ["q", "k", Number.NaN], "limit must be a positive integer"],
          ["limit beyond the safe integers", ["q", "k", 2 ** 53], "limit must be a positive integer"],
          ["an empty key", ["q", "", 1], "concurrencyKey must be 1-256 characters"],
          ["a key of 257 characters", ["q", "k".repeat(257), 1], "concurrencyKey must be 1-256 characters"],
          ["a NUL in the key", ["q", "k\0", 1], "concurrencyKey must not contain NUL characters"],
          ["an invalid queue name", ["bad queue", "k", 1], "invalid queue name"],
        ])("refuses %s with a ValidationError, storing nothing", async (_label, [queue, key, value], message) => {
          await store.setGroupLimit("q", "k", 2, T);
          await expect(store.setGroupLimit(queue, key, value, T + 1)).rejects.toThrow(new ValidationError(message));
          expect(await store.listGroupLimits({ queue: "q" })).toEqual({ items: [limit({ limit: 2 })], nextCursor: null });
        });

        it("setting or changing a limit records group.limit_set with the limit before, and an audit entry with both values", async () => {
          const who = { actor: { kind: "tenant" as const, tokenId: "tok-1", requestId: "req-1" }, action: "group_limit.set" as const, targetId: "q", at: T + 1 };
          const first = await store.setGroupLimit("q", "k", 2, T + 1, who);
          expect(first.events.map((e) => e.type === "group.limit_set" && [e.limit, e.previous])).toEqual([[limit({ limit: 2, createdAt: T + 1, updatedAt: T + 1 }), null]]);
          const second = await store.setGroupLimit("q", "k", 5, T + 2, { ...who, at: T + 2 });
          expect(second.events.map((e) => e.type === "group.limit_set" && [e.limit.limit, e.previous])).toEqual([[5, 2]]);
          // In the log too, with the tenant, queue, key and values.
          await system.sequenceEvents(100);
          expect((await store.listEvents()).map((e) => [e.type, e.queue, e.data])).toEqual([
            ["group.limit_set", "q", { queue: "q", concurrencyKey: "k", limit: 2, previousLimit: null }],
            ["group.limit_set", "q", { queue: "q", concurrencyKey: "k", limit: 5, previousLimit: 2 }],
          ]);
          expect((await store.listAudit({})).items.map(({ actor, action, targetId, at, requestId, details }) => ({ actor, action, targetId, at, requestId, details }))).toEqual([
            { actor: { kind: "tenant", tokenId: "tok-1" }, action: "group_limit.set", targetId: "q", at: T + 2, requestId: "req-1", details: { concurrencyKey: "k", before: 2, after: 5 } },
            { actor: { kind: "tenant", tokenId: "tok-1" }, action: "group_limit.set", targetId: "q", at: T + 1, requestId: "req-1", details: { concurrencyKey: "k", before: null, after: 2 } },
          ]);
        });

        it("removing a limit records group.limit_removed with the limit it had, and an audit entry; removing none records nothing", async () => {
          await store.setGroupLimit("q", "k", 3, T);
          const who = { actor: { kind: "cli" as const, tokenId: null, requestId: null }, action: "group_limit.delete" as const, targetId: "q", at: T + 1 };
          const removed = await store.deleteGroupLimit("q", "k", T + 1, who);
          expect(removed.events.map((e) => e.type === "group.limit_removed" && e.limit)).toEqual([limit({ limit: 3 })]);
          expect(await store.deleteGroupLimit("q", "k", T + 2, { ...who, at: T + 2 })).toEqual({ removed: undefined, events: [] });
          await system.sequenceEvents(100);
          expect((await store.listEvents()).map((e) => [e.type, e.data])).toEqual([
            ["group.limit_set", { queue: "q", concurrencyKey: "k", limit: 3, previousLimit: null }],
            ["group.limit_removed", { queue: "q", concurrencyKey: "k", limit: null, previousLimit: 3 }],
          ]);
          expect((await store.listAudit({})).items.map((e) => [e.action, e.details])).toEqual([["group_limit.delete", { concurrencyKey: "k", before: 3, after: null }]]);
        });

        it("group events written before the rename (maxActive, previousMaxActive) read in today's shape: the log is never rewritten", async () => {
          await store.setGroupLimit("q", "k", 2, T);
          await store.setGroupLimit("q", "k", 5, T + 1);
          await store.deleteGroupLimit("q", "k", T + 2);
          await system.sequenceEvents(100);
          await writeGroupEventsAsBeforeRename(system);
          const stored = await raw(system, "SELECT data FROM {events} ORDER BY id");
          expect(stored.map((r) => JSON.parse(r.data as string))).toEqual([
            { queue: "q", concurrencyKey: "k", maxActive: 2, previousMaxActive: null },
            { queue: "q", concurrencyKey: "k", maxActive: 5, previousMaxActive: 2 },
            { queue: "q", concurrencyKey: "k", maxActive: null, previousMaxActive: 5 },
          ]);
          expect((await store.listEvents()).map((e) => [e.type, e.data])).toEqual([
            ["group.limit_set", { queue: "q", concurrencyKey: "k", limit: 2, previousLimit: null }],
            ["group.limit_set", { queue: "q", concurrencyKey: "k", limit: 5, previousLimit: 2 }],
            ["group.limit_removed", { queue: "q", concurrencyKey: "k", limit: null, previousLimit: 5 }],
          ]);
        });

        it("through Conveyor: the actor is audited (the library by default), and the events are published once committed", async () => {
          const seen: unknown[] = [];
          conveyor.events.on("group.limit_set", (l, previous) => seen.push(["set", l.limit, previous]));
          conveyor.events.on("group.limit_removed", (l) => seen.push(["removed", l.limit]));
          expect(await conveyor.setGroupLimit("q", "k", 2)).toEqual(limit({ limit: 2 }));
          await conveyor.setGroupLimit("q", "k", 4, { kind: "system", tokenId: "sys-1", requestId: "r" });
          expect(await conveyor.deleteGroupLimit("q", "k")).toEqual(limit({ limit: 4 }));
          expect(await conveyor.deleteGroupLimit("q", "k")).toBeUndefined();
          expect(seen).toEqual([["set", 2, null], ["set", 4, 2], ["removed", 4]]);
          expect((await store.listAudit({})).items.map((e) => [e.action, e.actor.kind, e.details])).toEqual([
            ["group_limit.delete", "library", { concurrencyKey: "k", before: 4, after: null }],
            ["group_limit.set", "system", { concurrencyKey: "k", before: 2, after: 4 }],
            ["group_limit.set", "library", { concurrencyKey: "k", before: null, after: 2 }],
          ]);
        });

        it("is independent of jobs: setting or removing a limit changes no job, and jobs need no limit", async () => {
          const job = await enqueue({ concurrencyKey: "k" });
          await store.setGroupLimit("q", "k", 1, T + 1);
          await store.deleteGroupLimit("q", "k", T + 2);
          expect(await get(job.id)).toEqual(job);
        });

        it("through the system store: in the named tenant, whatever its status; setting one for no such tenant is a NotFoundError", async () => {
          const acme = tenantId("acme");
          await system.insertTenant({ id: acme, name: "acme", status: "suspended", createdAt: T, updatedAt: T });
          expect((await system.setGroupLimit(acme, "q", "k", 2, T)).after).toEqual(limit({ tenantId: acme, limit: 2 }));
          expect(await system.getGroupLimit(acme, "q", "k")).toEqual(limit({ tenantId: acme, limit: 2 }));
          expect(await system.listGroupLimits(acme, { queue: "q" })).toEqual({ items: [limit({ tenantId: acme, limit: 2 })], nextCursor: null });
          // Another tenant's group of the same name is its own.
          expect(await store.getGroupLimit("q", "k")).toBeUndefined();
          await system.setGroupLimit(DEFAULT_TENANT, "q", "k", 5, T);
          expect(await store.getGroupLimit("q", "k")).toEqual(limit({ limit: 5 }));
          expect((await system.deleteGroupLimit(acme, "q", "k", T)).removed).toEqual(limit({ tenantId: acme, limit: 2 }));
          expect(await system.getGroupLimit(acme, "q", "k")).toBeUndefined();
          expect(await store.getGroupLimit("q", "k")).toEqual(limit({ limit: 5 }));
          await expect(system.setGroupLimit(tenantId("nobody"), "q", "k", 1, T)).rejects.toThrow(new NotFoundError("tenant nobody not found"));
          expect(await system.listGroupLimits(tenantId("nobody"), { queue: "q" })).toEqual({ items: [], nextCursor: null });
        });
      });

      // What a queue's full groups hold back (heldGroups): only full groups, their waiting jobs
      // counted, with a cap on the groups returned and on each count.
      describe("held back", () => {
        const running = (key: string, over: Partial<Job> = {}) => makeJob({ concurrencyKey: key, state: "active", leaseToken: `t-${Math.random()}`, attempts: 1, startedAt: T, ...over });
        const waiting = (key: string | null, over: Partial<Job> = {}) => makeJob({ concurrencyKey: key, ...over });
        const held = (concurrencyKey: string, limit: number, active: number, n: number, waitingCapped = false) => ({ concurrencyKey, limit, active, waiting: n, waitingCapped });

        it("reports each full group with its waiting jobs, and nothing else: groups with room, groups without a limit, jobs without a key, other queues", async () => {
          await store.setGroupLimit("q", "full1", 1, T);
          await store.setGroupLimit("q", "full2", 2, T);
          await store.setGroupLimit("q", "roomy", 5, T);
          await store.setGroupLimit("r", "full1", 1, T);
          await insert(
            running("full1"), waiting("full1"), waiting("full1"), waiting("full1"),
            waiting("full1", { state: "delayed", runAt: T + 60_000 }), // not waiting: not counted
            running("full2"), running("full2"), waiting("full2"),
            running("roomy"), waiting("roomy"), waiting("roomy"),
            running("free"), waiting("free"), // no limit: never full
            waiting(null), waiting(null), waiting(null),
            running("full1", { queue: "r" }), waiting("full1", { queue: "r" }),
          );
          expect(await store.heldGroups("q")).toEqual({ queue: "q", groups: [held("full1", 1, 1, 3), held("full2", 2, 2, 1)], truncated: false });
          expect(await store.heldGroups("r")).toEqual({ queue: "r", groups: [held("full1", 1, 1, 1)], truncated: false });
          expect(await store.heldGroups("empty")).toEqual({ queue: "empty", groups: [], truncated: false });
        });

        it("a group with a lowered limit and more running than it is full; a group with a limit and nothing running is not", async () => {
          await store.setGroupLimit("q", "over", 1, T);
          await store.setGroupLimit("q", "idle", 1, T);
          await insert(running("over"), running("over"), running("over"), waiting("over"), waiting("idle"), waiting("idle"));
          expect((await store.heldGroups("q")).groups).toEqual([held("over", 1, 3, 1)]);
        });

        it("returns at most `limit` groups, in key order (truncated: there are more), and counts each group's waiting jobs up to the cap", async () => {
          for (const key of ["c", "a", "b"]) {
            await store.setGroupLimit("q", key, 1, T);
            await insert(running(key), waiting(key), waiting(key), waiting(key));
          }
          expect(await store.heldGroups("q", { limit: 2 })).toEqual({ queue: "q", groups: [held("a", 1, 1, 3), held("b", 1, 1, 3)], truncated: true });
          expect(await store.heldGroups("q", { countCap: 2 })).toEqual({ queue: "q", groups: ["a", "b", "c"].map((k) => held(k, 1, 1, 2, true)), truncated: false });
          expect((await store.heldGroups("q", { countCap: 3 })).groups.every((g) => g.waiting === 3 && g.waitingCapped)).toBe(true); // at the cap: "at least"
          expect((await store.heldGroups("q", { countCap: 4 })).groups.every((g) => g.waiting === 3 && !g.waitingCapped)).toBe(true);
        });

        it("through Conveyor: validates the queue and the bounds", async () => {
          await expect(conveyor.heldBack("bad queue")).rejects.toThrow(new ValidationError("invalid queue name"));
          await expect(conveyor.heldBack("q", { limit: 0 })).rejects.toThrow(new ValidationError("limit must be a whole number from 1 to 500"));
          await expect(conveyor.heldBack("q", { limit: 501 })).rejects.toThrow(ValidationError);
          await expect(conveyor.heldBack("q", { countCap: 100_001 })).rejects.toThrow(new ValidationError("countCap must be a whole number from 1 to 100000"));
          expect(await conveyor.heldBack("q", { limit: 500, countCap: 100_000 })).toEqual({ queue: "q", groups: [], truncated: false });
        });
      });

      describe("schedules and lists", () => {
        it("a schedule keeps its key (set, changed, removed), and the jobs it fires or triggers carry it", async () => {
          const clock = new ManualClock(T);
          const c = new Conveyor({ store: system, clock });
          const scheduler = new Scheduler(c);
          const s = await scheduler.create({ name: "every-minute", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: "customer:1" });
          expect(s.concurrencyKey).toBe("customer:1");
          expect(await store.getSchedule(s.id)).toEqual(s);
          const triggered = await c.getJob(await scheduler.trigger(s.id));
          expect(triggered).toMatchObject({ concurrencyKey: "customer:1", scheduleId: s.id });
          clock.advance(s.nextRunAt - T);
          const [fired] = await scheduler.tick();
          expect((await c.getJob(fired!)).concurrencyKey).toBe("customer:1");
          expect((await scheduler.update(s.id, { concurrencyKey: "customer:2" })).concurrencyKey).toBe("customer:2");
          expect((await scheduler.update(s.id, { enabled: true })).concurrencyKey).toBe("customer:2"); // a patch without it keeps it
          expect((await scheduler.update(s.id, { concurrencyKey: null })).concurrencyKey).toBeNull();
          expect((await c.getJob(await scheduler.trigger(s.id))).concurrencyKey).toBeNull();
          await expect(scheduler.create({ name: "bad", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: "" })).rejects.toThrow(new ValidationError("concurrencyKey must be 1-256 characters"));
          await expect(scheduler.update(s.id, { concurrencyKey: "k\0" })).rejects.toThrow(new ValidationError("concurrencyKey must not contain NUL characters"));
          // The store refuses a NUL too, on insert and on update.
          await expect(store.insertSchedule(makeSchedule({ concurrencyKey: "a\0" }))).rejects.toThrow(ValidationError);
          await expect(store.updateSchedule(s.id, { concurrencyKey: "a\0" })).rejects.toThrow(ValidationError);
        });

        it("lists jobs by concurrency key (with the other filters, and paged)", async () => {
          const [a1, , a2] = await insert(makeJob({ concurrencyKey: "a" }), makeJob({ concurrencyKey: "b" }), makeJob({ concurrencyKey: "a", queue: "r" }), makeJob());
          expect((await store.listJobs({ concurrencyKey: "a" })).items.map((j) => j.id)).toEqual([a2!.id, a1!.id]);
          expect((await store.listJobs({ concurrencyKey: "a", queue: "q" })).items.map((j) => j.id)).toEqual([a1!.id]);
          const first = await store.listJobs({ concurrencyKey: "a", limit: 1 });
          expect((await store.listJobs({ concurrencyKey: "a", limit: 1, cursor: first.nextCursor! })).items.map((j) => j.id)).toEqual([a1!.id]);
          expect((await store.listJobs({ concurrencyKey: "none" })).items).toEqual([]);
        });
      });

      // What watchers see: the key in job events, the group gauges behind /metrics, and where a job
      // stands (explainJob).
      describe("visibility", () => {
        /** A job's snapshot fields in job events, as they were before concurrency groups (a job without a key gets exactly these). */
        const SNAPSHOT_FIELDS = [
          "tenantId", "id", "queue", "name", "state", "priority", "attempts", "maxAttempts", "backoff", "timeoutMs", "runAt", "createdAt",
          "updatedAt", "startedAt", "finishedAt", "workerId", "leaseExpiresAt", "progress", "lastError", "uniqueKey", "scheduleId",
          "flowId", "flowKey", "terminatedBy", "traceparent",
        ].sort(); // prettier-ignore

        it("every job event of a job with a key carries it; a job without one has exactly the fields it had before", async () => {
          const broker = new Broker(conveyor, { random: () => 0.5 });
          const keyed = await conveyor.enqueue({ queue: "q", name: "x", concurrencyKey: "customer:1", priority: 1 });
          const plain = await conveyor.enqueue({ queue: "q", name: "x" });
          for (let i = 0; i < 2; i++) {
            const lease = (await broker.claim(["q"], "w"))!;
            await broker.complete(lease.job.id, lease.token, null);
          }
          await system.sequenceEvents(100);
          const events = (await store.listEvents()).filter((e) => e.type.startsWith("job."));
          const of = (id: string) => events.filter((e) => e.jobId === id).map((e) => (e.data as { job: Record<string, unknown> }).job);
          expect(of(keyed.id).map((j) => j.concurrencyKey)).toEqual(["customer:1", "customer:1", "customer:1"]); // enqueued, claimed, completed
          for (const j of of(plain.id)) {
            expect("concurrencyKey" in j).toBe(false);
            expect(Object.keys(j).filter((k) => k !== "result").sort()).toEqual(SNAPSHOT_FIELDS);
          }
          expect(Object.keys(of(keyed.id)[0]!).sort()).toEqual([...SNAPSHOT_FIELDS, "concurrencyKey"].sort());
        });

        it("groupGauges: the tenant's groups with a limit, full ones first, each with its running and waiting jobs; at most the limit, and whether more were left out", async () => {
          const running = (queue: string, key: string) => makeJob({ queue, concurrencyKey: key, state: "active", leaseToken: `t-${Math.random()}`, attempts: 1 });
          const waiting = (queue: string, key: string | null) => makeJob({ queue, concurrencyKey: key });
          for (const [queue, key, max] of [["a", "x", 5], ["a", "y", 5], ["b", "full", 1], ["c", "z", 2]] as const) await store.setGroupLimit(queue, key, max, T);
          await insert(
            running("b", "full"), waiting("b", "full"), waiting("b", "full"),
            running("a", "x"), waiting("a", "x"),
            waiting("c", "z"), waiting("c", "z"), waiting("c", "z"),
            waiting("a", "free"), waiting("a", null), running("a", "unlimited"),
          );
          const gauge = (queue: string, concurrencyKey: string, limit: number, active: number, n: number) => ({ queue, concurrencyKey, limit, active, waiting: n });
          expect(await store.groupGauges({ limit: 10, countCap: 100 })).toEqual({
            groups: [gauge("a", "x", 5, 1, 1), gauge("a", "y", 5, 0, 0), gauge("b", "full", 1, 1, 2), gauge("c", "z", 2, 0, 3)],
            truncated: false,
          });
          // At most 2: the full group first, then the first in queue and key order; more were left out.
          expect(await store.groupGauges({ limit: 2, countCap: 100 })).toEqual({ groups: [gauge("a", "x", 5, 1, 1), gauge("b", "full", 1, 1, 2)], truncated: true });
          // Waiting jobs counted up to the cap.
          expect((await store.groupGauges({ limit: 10, countCap: 2 })).groups.find((g) => g.concurrencyKey === "z")).toEqual(gauge("c", "z", 2, 0, 2));
          expect(await store.groupGauges({ limit: 4, countCap: 100 })).toMatchObject({ truncated: false });
        });

        it("countGroupActive and waitingAhead: a group's running jobs, and a job's place among its queue's waiting, due jobs in claim order", async () => {
          await insert(makeJob({ concurrencyKey: "k", state: "active", leaseToken: "t" }), makeJob({ concurrencyKey: "k", state: "active", leaseToken: "u" }), makeJob({ concurrencyKey: "k" }));
          expect(await store.countGroupActive("q", "k")).toBe(2);
          expect(await store.countGroupActive("q", "other")).toBe(0);
          const [high, , mine, , notDue] = await insert(
            makeJob({ queue: "w", priority: 5 }),
            makeJob({ queue: "w", priority: 0, runAt: T - 10 }),
            makeJob({ queue: "w", priority: 0 }),
            makeJob({ queue: "w", priority: -1 }),
            makeJob({ queue: "w", runAt: T + 60_000 }),
          );
          expect(await store.waitingAhead(high!, T, 100)).toEqual({ ahead: 0, capped: false });
          expect(await store.waitingAhead(mine!, T, 100)).toEqual({ ahead: 2, capped: false });
          expect(await store.waitingAhead(mine!, T, 1)).toEqual({ ahead: 1, capped: true });
          expect(await store.waitingAhead(mine!, T, 2)).toEqual({ ahead: 2, capped: false });
          // Not due yet: every due job is ahead of it.
          expect(await store.waitingAhead(notDue!, T, 100)).toEqual({ ahead: 4, capped: false });
        });

        describe("explainJob: why a job hasn't started", () => {
          const codes = async (id: string) => (await conveyor.explainJob(id)).reasons.map((r) => `${r.blocking ? "*" : "-"}${r.code}`);

          it("a waiting job nothing holds back: ready, and claimable", async () => {
            const job = await enqueue();
            const e = await conveyor.explainJob(job.id);
            expect(e).toMatchObject({ jobId: job.id, state: "waiting", queue: "q", concurrencyKey: null, claimable: true, checkedAt: T });
            expect(e.reasons.map((r) => r.code)).toEqual(["ready", "workers"]);
          });

          it("behind other jobs: how many (capped at 1000), not blocking", async () => {
            await enqueue({ priority: 5 });
            await enqueue({ priority: 5 });
            const job = await enqueue();
            const e = await conveyor.explainJob(job.id);
            expect(e.claimable).toBe(true);
            expect(e.reasons[0]).toMatchObject({ code: "jobs_ahead", blocking: false, details: { ahead: 2, capped: false } });
          });

          it("a paused queue, a full queue and a full group: each named, blocking, with its numbers", async () => {
            const broker = new Broker(conveyor, { random: () => 0.5 });
            await conveyor.setGroupLimit("q", "k", 1);
            await conveyor.updateQueue("q", { concurrency: 2 });
            await enqueue({ concurrencyKey: "k", priority: 9 });
            await enqueue({ priority: 8 });
            await broker.claim(["q"], "w");
            await broker.claim(["q"], "w");
            const held = await enqueue({ concurrencyKey: "k" });
            expect(await codes(held.id)).toEqual(["*queue_full", "*group_full"]); // no workers note while something blocks it
            const e = await conveyor.explainJob(held.id);
            expect(e.claimable).toBe(false);
            expect(e.reasons.find((r) => r.code === "group_full")?.details).toEqual({ concurrencyKey: "k", active: 1, limit: 1 });
            expect(e.reasons.find((r) => r.code === "queue_full")?.details).toEqual({ active: 2, concurrency: 2 });
            await conveyor.pause("q");
            expect(await codes(held.id)).toEqual(["*queue_paused", "*queue_full", "*group_full"]);
            await conveyor.updateQueue("q", { paused: false, concurrency: 0, rateLimitMax: 5, rateLimitIntervalMs: 1000 });
            expect(await codes(held.id)).toEqual(["*group_full", "-rate_limit"]);
          });

          it("blocked on dependencies (with the unfinished ones), delayed, retrying after a failure, running, and finished", async () => {
            const broker = new Broker(conveyor, { random: () => 0.5 });
            const parent = await enqueue({ queue: "p" });
            const child = await enqueue({ dependsOn: [parent.id] });
            const blocked = await conveyor.explainJob(child.id);
            expect(blocked.reasons).toMatchObject([{ code: "blocked", blocking: true, details: { unfinished: [{ jobId: parent.id, state: "waiting", onFailure: "fail" }] } }]);
            const later = await enqueue({ delayMs: 60_000 });
            expect(await codes(later.id)).toEqual(["*delayed"]);
            const flaky = await enqueue({ queue: "f", maxAttempts: 3 });
            const lease = (await broker.claim(["f"], "w"))!;
            expect((await conveyor.explainJob(flaky.id)).reasons).toMatchObject([{ code: "running", details: { workerId: "w" } }]);
            await broker.fail(flaky.id, lease.token, "boom", { retryInMs: 5000 });
            const retry = await conveyor.explainJob(flaky.id);
            expect(retry.reasons).toMatchObject([{ code: "retry_backoff", blocking: true }]);
            expect(retry.reasons[0]!.message).toContain("boom");
            const p = (await broker.claim(["p"], "w"))!;
            await broker.complete(parent.id, p.token, null);
            expect(await codes(parent.id)).toEqual(["*finished"]);
          });

          it("a running job whose lease expired: its worker stopped, and the reaper will retry it", async () => {
            const [job] = await insert(makeJob({ state: "active", leaseToken: "t", leaseExpiresAt: T - 1, workerId: "gone", attempts: 1 }));
            expect(await codes(job!.id)).toEqual(["*running", "*lease_expired"]);
          });

          it("an unknown job is a NotFoundError", async () => {
            await expect(conveyor.explainJob("nope")).rejects.toThrow(NotFoundError);
          });
        });
      });

      // Claims and group limits: a job whose group is full is never leased; the claim passes over
      // it to the next claimable job. A job counts against its group only while it is active.
      describe("claims", () => {
        /** A waiting job in queue q (unless given), with a key (or null). */
        const job = (key: string | null, over: Partial<Job> = {}) => makeJob({ concurrencyKey: key, ...over });
        const claimedIds = async (queues = ["q"]) => {
          const out: string[] = [];
          for (let c = await claimFrom(queues); c; c = await claimFrom(queues)) out.push(c.id);
          return out;
        };
        const activeIn = async (key: string, queue = "q") => (await store.listJobs({ queue, state: "active", limit: 500 })).items.filter((j) => j.concurrencyKey === key).length;

        it("a limit of one lets one claim in and holds the group's next job back, waiting", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          const [a, b] = await insert(job("k"), job("k"));
          expect((await claimFrom(["q"]))?.id).toBe(a!.id);
          expect(await claimFrom(["q"])).toBeUndefined();
          expect(await get(b!.id)).toEqual(b);
          expect(await activeIn("k")).toBe(1);
        });

        it("passes over a full group to other keys and to jobs without a key, whatever their priority", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          await store.setGroupLimit("q", "k2", 1, T);
          const [a, , other, plain, k2] = await insert(
            job("k", { priority: 10 }),
            job("k", { priority: 10 }),
            job("other", { priority: 5 }),
            job(null, { priority: 1 }),
            job("k2", { priority: 0 }),
          );
          expect(await claimedIds()).toEqual([a!.id, other!.id, plain!.id, k2!.id]);
        });

        it("a full group doesn't hide a ready job behind it: many held jobs first, then one that can run", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          const held = await insert(...Array.from({ length: 30 }, (_, i) => job("k", { priority: 100, runAt: T - 1000 + i })));
          const [ready] = await insert(job(null, { priority: -100 }));
          expect((await claimFrom(["q"]))?.id).toBe(held[0]!.id);
          expect((await claimFrom(["q"]))?.id).toBe(ready!.id);
          expect(await claimFrom(["q"])).toBeUndefined();
        });

        it("across several queues too: the full group's queue doesn't hold up another queue's job", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          const [first] = await insert(job("k", { priority: 9 }), job("k", { priority: 9 }));
          const [elsewhere] = await insert(job("k", { queue: "r", priority: 1 }));
          expect(await claimedIds(["q", "r"])).toEqual([first!.id, elsewhere!.id]);
        });

        it("raising the limit lets the held job through; removing it lifts the limit", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          const [a, b, c, d] = await insert(job("k"), job("k"), job("k"), job("k"));
          expect(await claimedIds()).toEqual([a!.id]);
          await store.setGroupLimit("q", "k", 2, T + 1);
          expect(await claimedIds()).toEqual([b!.id]);
          expect((await store.deleteGroupLimit("q", "k", T + 2)).removed).toBeDefined();
          expect(await claimedIds()).toEqual([c!.id, d!.id]);
          expect(await activeIn("k")).toBe(4);
        });

        it("lowering the limit below the jobs running stops none of them, and takes no new job until the group is below it", async () => {
          await store.setGroupLimit("q", "k", 3, T);
          const jobs = await insert(job("k"), job("k"), job("k"), job("k"));
          const leased = [(await claimFrom(["q"]))!, (await claimFrom(["q"]))!, (await claimFrom(["q"]))!];
          await store.setGroupLimit("q", "k", 1, T + 1);
          expect(await claimFrom(["q"])).toBeUndefined();
          await store.completeJob(leased[0]!.id, leased[0]!.leaseToken!, null, T + 2);
          expect(await claimFrom(["q"])).toBeUndefined(); // 2 running, limit 1
          await store.completeJob(leased[1]!.id, leased[1]!.leaseToken!, null, T + 2);
          expect(await claimFrom(["q"])).toBeUndefined(); // 1 running, limit 1
          await store.completeJob(leased[2]!.id, leased[2]!.leaseToken!, null, T + 2);
          expect((await claimFrom(["q"]))?.id).toBe(jobs[3]!.id);
        });

        it("limits are per tenant and per queue: the same key elsewhere is another group", async () => {
          const acme = tenantId("acme");
          await system.insertTenant({ id: acme, name: "acme", status: "active", createdAt: T, updatedAt: T });
          const theirs = system.forTenant(acme);
          await store.setGroupLimit("q", "k", 1, T);
          await insert(job("k"), job("k"));
          const [otherQueue] = await insert(job("k", { queue: "r" }), job("k", { queue: "r" }));
          for (const j of [job("k", { tenantId: acme }), job("k", { tenantId: acme })]) await theirs.insertJob(j);
          expect(await claimFrom(["q"])).toBeDefined();
          expect(await claimFrom(["q"])).toBeUndefined();
          // Queue r has no limit for k; acme's q/k has none either.
          expect((await claimFrom(["r"]))?.id).toBe(otherQueue!.id);
          expect(await claimFrom(["r"])).toBeDefined();
          const acmeClaim = () => theirs.claimNext({ queues: ["q"], workerId: "wa", leaseToken: `a-${Math.random()}`, leaseExpiresAt: T + 1000, now: T });
          expect(await acmeClaim()).toBeDefined();
          expect(await acmeClaim()).toBeDefined();
          // acme's own limit holds acme's jobs only.
          await theirs.setGroupLimit("q", "k", 1, T);
          await theirs.insertJob(job("k", { tenantId: acme }));
          expect(await acmeClaim()).toBeUndefined();
          expect(await store.getGroupLimit("q", "k")).toMatchObject({ limit: 1 });
        });

        it("only active jobs count: the group's waiting, delayed, blocked and finished jobs hold no slot", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          await insert(
            job("k", { state: "delayed", runAt: T + 60_000 }),
            job("k", { state: "blocked" }),
            job("k", { state: "completed", finishedAt: T }),
            job("k", { state: "dead", finishedAt: T }),
            job("k", { state: "cancelled", finishedAt: T }),
          );
          const [ready] = await insert(job("k"));
          expect((await claimFrom(["q"]))?.id).toBe(ready!.id);
        });

        it("a job still active after its lease was renewed counts once", async () => {
          await store.setGroupLimit("q", "k", 2, T);
          const [a, b, c] = await insert(job("k"), job("k"), job("k"));
          const leased = (await claimFrom(["q"]))!;
          expect(leased.id).toBe(a!.id);
          for (let i = 1; i <= 3; i++) expect(await store.extendLease(a!.id, leased.leaseToken!, T + 1000 * (i + 1), T + i)).toBe(true);
          expect(await activeIn("k")).toBe(1);
          expect((await claimFrom(["q"]))?.id).toBe(b!.id);
          expect(await claimFrom(["q"])).toBeUndefined();
          expect(await get(c!.id)).toMatchObject({ state: "waiting" });
        });

        it("a job claimed, failed and claimed again (retried) counts once each time, never twice", async () => {
          await store.setGroupLimit("q", "k", 2, T);
          const [a, b, c] = await insert(job("k", { priority: 1 }), job("k"), job("k"));
          // Failed with attempts left: delayed until its retry, holding no slot meanwhile.
          let lease = (await claimFrom(["q"]))!;
          expect(lease.id).toBe(a!.id);
          await store.scheduleRetry(a!.id, lease.leaseToken!, "boom", T, T + 1);
          expect(await activeIn("k")).toBe(0);
          await system.promoteDelayed(T + 2, 10);
          lease = (await claimFrom(["q"]))!;
          expect(lease).toMatchObject({ id: a!.id, attempts: 2 });
          expect(await activeIn("k")).toBe(1);
          expect((await claimFrom(["q"]))?.id).toBe(b!.id);
          expect(await claimFrom(["q"])).toBeUndefined();
          // Dead, retried from dead, claimed again: still one slot.
          await store.markDead(a!.id, lease.leaseToken!, "gave up", T + 3);
          await store.retryJob(a!.id, T + 4); // waiting again, due from T + 4
          expect(await activeIn("k")).toBe(1);
          expect((await claimFrom(["q"], { now: T + 4 }))?.id).toBe(a!.id);
          expect(await activeIn("k")).toBe(2);
          expect(await claimFrom(["q"], { now: T + 4 })).toBeUndefined();
          expect(await get(c!.id)).toMatchObject({ state: "waiting" });
        });

        it.each<[string, (j: Job) => Promise<unknown>]>([
          ["completed", (j) => store.completeJob(j.id, j.leaseToken!, null, T + 1)],
          ["failed with attempts left", (j) => store.scheduleRetry(j.id, j.leaseToken!, "x", T + 60_000, T + 1)],
          ["dead", (j) => store.markDead(j.id, j.leaseToken!, "x", T + 1)],
          ["released", (j) => store.releaseLease(j.id, j.leaseToken!, T + 1)],
          ["cancelled", (j) => store.cancelJob(j.id, T + 1)],
          ["reaped", (j) => store.expireLease({ id: j.id, leaseToken: j.leaseToken!, leaseExpiresAt: j.leaseExpiresAt!, now: T + 5000, error: "lease expired", retryAt: T + 60_000, event: null })],
        ])("the slot comes back when the running job is %s", async (_how, leave) => {
          await store.setGroupLimit("q", "k", 1, T);
          await insert(job("k", { priority: 1 }), job("k"));
          const running = (await claimFrom(["q"]))!;
          expect(await claimFrom(["q"])).toBeUndefined();
          expect(await leave(running)).toBeTruthy();
          expect(await activeIn("k")).toBe(0);
          // The next claim gets the slot (a released job, back to waiting, may be that one), and only one does.
          expect(await claimFrom(["q"])).toBeDefined();
          expect(await claimFrom(["q"])).toBeUndefined();
          expect(await activeIn("k")).toBe(1);
        });

        // The ways a job stops running, end to end (Conveyor, Broker, Maintenance), each giving its slot back.
        describe("every way a running job stops gives its slot back", () => {
          let clock: ManualClock;
          let c: Conveyor;
          let broker: Broker;
          let maintenance: Maintenance;
          beforeEach(async () => {
            clock = new ManualClock(T);
            c = new Conveyor({ store: system, clock, config: { leaseMs: 1000, heartbeatMs: 100 } });
            broker = new Broker(c, { random: () => 0.5 });
            maintenance = new Maintenance(c, { random: () => 0.5 });
            await c.setGroupLimit("q", "k", 1);
          });

          it("a worker that crashes holding the slot: its lease runs out, the reaper ends it, and the held job gets the slot", async () => {
            const first = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
            const held = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
            expect((await broker.claim(["q"], "doomed"))?.job.id).toBe(first.id); // then the worker dies: no heartbeat, no completion
            clock.advance(999);
            expect(await maintenance.reap()).toBe(0);
            expect(await broker.claim(["q"], "w")).toBeUndefined(); // still counted while its lease lasts
            clock.advance(2);
            expect(await maintenance.reap()).toBe(1);
            expect(await activeIn("k")).toBe(0);
            expect((await broker.claim(["q"], "w"))?.job.id).toBe(held.id);
            expect(await broker.claim(["q"], "w")).toBeUndefined();
          });

          it("a job cancelled while it runs: the slot comes back at once, and its worker's lease is lost", async () => {
            const first = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
            const held = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
            const lease = (await broker.claim(["q"], "w1"))!;
            await c.cancel(first.id);
            expect((await broker.claim(["q"], "w2"))?.job.id).toBe(held.id);
            expect(await broker.heartbeat(first.id, lease.token).then(() => "kept", () => "lost")).toBe("lost");
          });

          it("a flow cancelled while its job with a key runs gives the slot back", async () => {
            const flow = await c.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x", concurrencyKey: "k", priority: 1 }] });
            const held = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
            expect((await broker.claim(["q"], "w1"))?.job.flowId).toBe(flow.id);
            await c.cancelFlow(flow.id);
            expect((await broker.claim(["q"], "w2"))?.job.id).toBe(held.id);
          });

          it("retention never removes a job that still counts; once finished it may go, and the slot is free already", async () => {
            const first = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
            const held = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
            const lease = (await broker.claim(["q"], "w"))!;
            // However old, an active job is not retention's: it stays, and keeps its slot.
            expect(await system.deleteFinishedBefore(MAX_RUN_AT, 100)).toBe(0);
            expect(await get(first.id)).toMatchObject({ state: "active" });
            expect(await broker.claim(["q"], "w")).toBeUndefined();
            await broker.complete(first.id, lease.token, null);
            expect(await system.deleteFinishedBefore(MAX_RUN_AT, 100)).toBe(1);
            expect(await store.getJob(first.id)).toBeUndefined();
            expect((await broker.claim(["q"], "w"))?.job.id).toBe(held.id);
            expect(await activeIn("k")).toBe(1);
          });

          it("a worker that shuts down hands its job back: the slot is free, and the job is claimable again", async () => {
            const first = await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
            const lease = (await broker.claim(["q"], "w1"))!;
            await broker.release(first.id, lease.token);
            expect(await activeIn("k")).toBe(0);
            expect((await broker.claim(["q"], "w2"))?.job).toMatchObject({ id: first.id, attempts: 1 });
          });

          it("a limit lowered below the jobs running stops none of them, and the group takes no job until it is below the new limit", async () => {
            await c.setGroupLimit("q", "k", 3);
            for (let i = 0; i < 4; i++) await c.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
            const leases = [(await broker.claim(["q"], "w"))!, (await broker.claim(["q"], "w"))!, (await broker.claim(["q"], "w"))!];
            await c.setGroupLimit("q", "k", 1);
            for (const l of leases) expect(await broker.heartbeat(l.job.id, l.token).then(() => "running", () => "stopped")).toBe("running");
            for (const l of leases.slice(0, 2)) {
              await broker.complete(l.job.id, l.token, null);
              expect(await broker.claim(["q"], "w")).toBeUndefined();
            }
            await broker.complete(leases[2]!.job.id, leases[2]!.token, null);
            expect(await broker.claim(["q"], "w")).toBeDefined();
          });
        });

        it("queue limits, pauses and excluded (rate-limited) queues still apply on top", async () => {
          await store.setGroupLimit("q", "k", 5, T);
          await store.updateQueue("q", { concurrency: 1 }, T);
          await insert(job("k"), job("k"));
          expect(await claimFrom(["q"])).toBeDefined();
          expect(await claimFrom(["q"])).toBeUndefined(); // the queue's limit, not the group's
          await store.setGroupLimit("p", "k", 5, T);
          await store.updateQueue("p", { paused: true }, T);
          await insert(job("k", { queue: "p" }));
          expect(await claimFrom(["p"])).toBeUndefined();
          await insert(job("k", { queue: "x" }));
          expect(await claimFrom(["x"], { exclude: ["x"] })).toBeUndefined();
          expect(await claimFrom(["x"])).toBeDefined();
        });

        it("jobs without a key are claimed exactly as before, whatever limits their queue's groups have", async () => {
          await store.setGroupLimit("q", "k", 1, T);
          const plain = await insert(job(null, { priority: 2 }), job(null, { priority: 1 }), job(null));
          expect(await claimedIds()).toEqual(plain.map((j) => j.id));
        });
      });
    });

    // Job tags (docs/tags.md): what is stored, what is read back, what is refused.
    describe("tags", () => {
      const TOO_MANY = Array.from({ length: MAX_TAGS + 1 }, (_, i) => `t${i}`);
      let conveyor: Conveyor;
      let broker: Broker;
      const enqueue = (over: Partial<EnqueueRequest> = {}) => conveyor.enqueue({ queue: "q", name: "x", ...over });

      beforeEach(() => {
        conveyor = new Conveyor({ store: system, clock: new ManualClock(T) });
        broker = new Broker(conveyor, { random: () => 0.5 });
      });

      it("gives a job enqueued without tags none, on every read path: omitted, empty and null are the same", async () => {
        const jobs = [await enqueue(), await enqueue({ tags: [] }), await enqueue({ tags: null as never })];
        for (const job of jobs) {
          expect(job.tags).toEqual([]);
          expect(await get(job.id)).toEqual(job);
        }
        expect((await store.listJobs({})).items.map((j) => j.tags)).toEqual([[], [], []]);
        const lease = (await broker.claim(["q"], "w"))!;
        expect(lease.job.tags).toEqual([]);
        expect((await broker.complete(lease.job.id, lease.token, null)).tags).toEqual([]);
      });

      it("keeps a repeated tag once, in the order first given (tags are case-sensitive), and accepts the limits", async () => {
        expect((await enqueue({ tags: ["b", "a", "b", "A", "a"] })).tags).toEqual(["b", "a", "A"]);
        const most = Array.from({ length: MAX_TAGS }, (_, i) => `${i}`.padEnd(MAX_TAG_LENGTH, "x"));
        // MAX_TAGS counts distinct tags.
        expect((await enqueue({ tags: [...most, ...most] })).tags).toEqual(most);
        expect((await enqueue({ tags: ["customer:42", "Spring_Sale-2026.v2"] })).tags).toEqual(["customer:42", "Spring_Sale-2026.v2"]);
      });

      it("stores a job's tags and returns them wherever the job is read", async () => {
        const tags = ["customer:42", "spring-sale", "Acme"];
        const job = await enqueue({ tags });
        expect(job.tags).toEqual(tags);
        expect(await get(job.id)).toEqual(job);
        expect(await conveyor.getJob(job.id)).toEqual(job);
        expect((await store.listJobs({})).items).toEqual([job]);
        const lease = (await broker.claim(["q"], "w"))!;
        expect(lease.job).toMatchObject({ id: job.id, state: "active", tags });
        expect((await broker.complete(job.id, lease.token, null)).tags).toEqual(tags);
        expect((await get(job.id)).tags).toEqual(tags);
        // As Conveyor left them: repeats dropped, the limits kept.
        const deduped = await enqueue({ tags: ["b", "a", "b"] });
        const most = Array.from({ length: MAX_TAGS }, (_, i) => `${i}`.padEnd(MAX_TAG_LENGTH, "x"));
        const full = await enqueue({ tags: most });
        for (const j of [deduped, full]) expect(await get(j.id)).toEqual(j);
      });

      it("stores the tags of jobs handed to the store directly, on every insert path", async () => {
        const one = makeJob({ tags: ["customer:42", "spring-sale"] });
        await store.insertJob(one);
        const batch = [makeJob({ tags: ["b"] }), makeJob()];
        await store.insertJobs(batch, []);
        const flowJob = { ...makeJob({ tags: ["flow"] }), flowId: "f1", flowKey: "k" };
        await store.insertFlow({ id: "f1", jobs: [flowJob], dependencies: [], events: [] });
        const schedule = makeSchedule({ nextRunAt: T });
        await store.insertSchedule(schedule);
        const fired = makeJob({ tags: ["nightly"], scheduleId: schedule.id });
        await store.fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T, job: fired });
        for (const j of [one, ...batch, flowJob, fired]) expect(await get(j.id)).toEqual(j);
      });

      it("keeps a job's tags through failure and retry; a taken unique key gives back its holder, with the holder's tags", async () => {
        const first = await enqueue({ uniqueKey: "k", tags: ["first"], maxAttempts: 1 });
        expect(await enqueue({ uniqueKey: "k", tags: ["second"] })).toEqual(first);
        const lease = (await broker.claim(["q"], "w"))!;
        expect(await broker.fail(first.id, lease.token, "boom")).toMatchObject({ state: "dead", tags: ["first"] });
        expect(await conveyor.retry(first.id)).toMatchObject({ state: "waiting", tags: ["first"] });
        expect((await get(first.id)).tags).toEqual(["first"]);
      });

      it("keeps each flow job's own tags", async () => {
        const flow = await conveyor.enqueueFlow({
          jobs: [
            { key: "a", queue: "q", name: "x", tags: ["campaign:spring"] },
            { key: "b", queue: "q", name: "x", dependsOn: ["a"] },
          ],
        });
        expect(flow.jobs.map((j) => [j.flowKey, j.tags])).toEqual([
          ["a", ["campaign:spring"]],
          ["b", []],
        ]);
      });

      it.each<[string, unknown, string]>([
        ["a string instead of an array", "customer:42", "tags must be an array of strings"],
        ["a tag that isn't a string", ["ok", 42], "tags must be an array of strings"],
        ["an empty tag", [""], `each tag must be 1-${MAX_TAG_LENGTH} characters, got 0`],
        ["a tag that is too long", ["x".repeat(MAX_TAG_LENGTH + 1)], `each tag must be 1-${MAX_TAG_LENGTH} characters, got ${MAX_TAG_LENGTH + 1}`],
        ["a space", ["spring sale"], 'invalid tag "spring sale"'],
        ["a comma", ["a,b"], 'invalid tag "a,b"'],
        ["a leading dash", ["-x"], 'invalid tag "-x"'],
        ["a trailing newline", ["a\n"], 'invalid tag "a\\n"'],
        ["a NUL character", ["a\0b"], 'invalid tag "a\\u0000b"'],
        ["a letter outside ASCII", ["café"], 'invalid tag "café"'],
        ["more distinct tags than MAX_TAGS", TOO_MANY, `a job can have at most ${MAX_TAGS} tags`],
      ])("rejects %s with a ValidationError, storing nothing, on every enqueue path", async (_label, tags, message) => {
        const request = { queue: "q", name: "x", tags: tags as string[] };
        await expect(conveyor.enqueue(request)).rejects.toThrow(ValidationError);
        await expect(conveyor.enqueue(request)).rejects.toThrow(message);
        await expect(conveyor.enqueueBulk([{ queue: "q", name: "ok" }, request])).rejects.toThrow(message);
        await expect(conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "ok" }, { key: "b", ...request }] })).rejects.toThrow(`job b: ${message}`);
        expect((await store.listJobs({})).items).toEqual([]);
      });

      describe("listJobs: tag filters and a time range", () => {
        /** Insert a job with these tags (and more fields) and return it. Ids grow with each call. */
        const tagged = async (tags: string[], over: Partial<Job> = {}) => (await insert(makeJob({ tags, ...over })))[0]!;
        const ids = (jobs: Job[]) => jobs.map((j) => j.id);
        /** Newest first, as listJobs returns them. */
        const newest = (...jobs: Job[]) => ids(jobs).sort().reverse();
        const list = async (filter: JobFilter) => ids((await store.listJobs(filter)).items);
        /** Every page of a filter, following nextCursor, with `between` run after each page (given the ids seen so far). */
        async function pages(filter: JobFilter, between: (page: number, seen: string[]) => Promise<void> = async () => {}): Promise<string[][]> {
          const out: string[][] = [];
          let cursor: string | undefined;
          do {
            const page = await store.listJobs({ ...filter, cursor });
            out.push(ids(page.items));
            cursor = page.nextCursor ?? undefined;
            await between(out.length, out.flat());
          } while (cursor && out.length < 100);
          return out;
        }

        it("all (the default): only jobs with every tag, newest first, whatever the tags' order", async () => {
          const x = await tagged(["x"]);
          const xy = await tagged(["x", "y"]);
          const yx = await tagged(["y", "x"]);
          const y = await tagged(["y"]);
          const late = await tagged(["a", "b", "c", "d", "e", "f", "g", "h", "y", "x"]);
          await tagged([]);
          expect(await list({ tags: ["x"] })).toEqual(newest(x, xy, yx, late));
          expect(await list({ tags: ["x", "y"] })).toEqual(newest(xy, yx, late));
          expect(await list({ tags: ["y", "x"], tagMatch: "all" })).toEqual(newest(xy, yx, late));
          expect(await list({ tags: ["y"] })).toEqual(newest(xy, yx, y, late));
          expect(await list({ tags: ["x", "nosuch"] })).toEqual([]);
          expect(await list({ tags: ["nosuch"] })).toEqual([]);
        });

        it("any: jobs with at least one of the tags, each once, newest first", async () => {
          const x = await tagged(["x"]);
          const xy = await tagged(["x", "y"]);
          const yx = await tagged(["y", "x"]);
          const y = await tagged(["y"]);
          const z = await tagged(["z"]);
          await tagged([]);
          expect(await list({ tags: ["x", "y"], tagMatch: "any" })).toEqual(newest(x, xy, yx, y));
          expect(await list({ tags: ["y", "x"], tagMatch: "any" })).toEqual(newest(x, xy, yx, y));
          expect(await list({ tags: ["nosuch", "z", "x"], tagMatch: "any" })).toEqual(newest(x, xy, yx, z));
          expect(await list({ tags: ["x"], tagMatch: "any" })).toEqual(newest(x, xy, yx));
          expect(await list({ tags: ["nosuch"], tagMatch: "any" })).toEqual([]);
        });

        it("finds a tag in any of a job's ten slots, in both modes", async () => {
          const filler = Array.from({ length: MAX_TAGS }, (_, i) => `f${i}`);
          const jobs: Job[] = [];
          for (let k = 0; k < MAX_TAGS; k++) jobs.push(await tagged(filler.map((f, i) => (i === k ? "needle" : f))));
          expect(await list({ tags: ["needle"] })).toEqual(newest(...jobs));
          expect(await list({ tags: ["nosuch", "needle"], tagMatch: "any" })).toEqual(newest(...jobs));
          // With another tag that every one of them has, in each mode.
          expect(await list({ tags: ["needle", "f0"] })).toEqual(newest(...jobs.slice(1)));
          expect(await list({ tags: ["f0", "needle"], tagMatch: "any" })).toEqual(newest(...jobs));
        });

        it("matches tags exactly: case-sensitive, no prefixes or parts of a tag", async () => {
          const lower = await tagged(["acme"]);
          const upper = await tagged(["Acme"]);
          const prefixed = await tagged(["acme:1"]);
          await tagged(["xacme"]);
          const both = await tagged(["acme:1", "acme"]);
          expect(await list({ tags: ["acme"] })).toEqual(newest(lower, both));
          expect(await list({ tags: ["Acme"] })).toEqual(newest(upper));
          expect(await list({ tags: ["acme", "acme:1"] })).toEqual(newest(both));
          expect(await list({ tags: ["acme:1", "acme"], tagMatch: "any" })).toEqual(newest(lower, prefixed, both));
          expect(await list({ tags: ["acm"] })).toEqual([]);
        });

        it("combines the tag filter with queue, state, name, schedule and the time range (from inclusive, before exclusive)", async () => {
          const at = (n: number) => T + n * 10;
          const a = await tagged(["t"], { queue: "q1", createdAt: at(1) });
          const b = await tagged(["t"], { queue: "q2", createdAt: at(2) });
          const c = await tagged(["t"], { queue: "q2", state: "delayed", createdAt: at(3) });
          const d = await tagged(["t", "u"], { queue: "q2", createdAt: at(4), name: "special" });
          const e = await tagged(["t"], { queue: "q2", createdAt: at(5), scheduleId: "s1" });
          const onlyU = await tagged(["u"], { queue: "q2", createdAt: at(3) });
          await tagged([], { queue: "q2", createdAt: at(3) });
          expect(await list({ tags: ["t"], queue: "q2" })).toEqual(newest(b, c, d, e));
          expect(await list({ tags: ["t"], state: "waiting" })).toEqual(newest(a, b, d, e));
          expect(await list({ tags: ["t"], queue: "q2", state: "waiting" })).toEqual(newest(b, d, e));
          expect(await list({ tags: ["t"], name: "special" })).toEqual(newest(d));
          expect(await list({ tags: ["t"], scheduleId: "s1" })).toEqual(newest(e));
          expect(await list({ tags: ["t"], createdFrom: at(2), createdBefore: at(4) })).toEqual(newest(b, c));
          expect(await list({ tags: ["t"], createdFrom: at(4) })).toEqual(newest(d, e));
          expect(await list({ tags: ["t"], createdBefore: at(2) })).toEqual(newest(a));
          expect(await list({ tags: ["t"], queue: "q2", state: "waiting", createdFrom: at(2), createdBefore: at(5) })).toEqual(newest(b, d));
          expect(await list({ tags: ["t", "u"], queue: "q2", createdFrom: at(3) })).toEqual(newest(d));
          expect(await list({ tags: ["u", "t"], tagMatch: "any", queue: "q2", state: "waiting", createdFrom: at(3), createdBefore: at(5) })).toEqual(newest(d, onlyU));
          // The time range without tags.
          expect(await list({ createdFrom: at(2), createdBefore: at(3) })).toEqual(newest(b));
          expect(await list({ queue: "q1", createdFrom: at(1), createdBefore: at(2) })).toEqual(newest(a));
        });

        it.each<[string, JobFilter]>([
          ["all", { tags: ["t", "u"] }],
          ["any", { tags: ["u", "t"], tagMatch: "any" }],
          ["no tags", {}],
        ])("pages through %s with a cursor: every job once, newest first", async (_label, filter) => {
          const all: Job[] = [];
          for (let i = 0; i < 23; i++) {
            all.push(await tagged(i % 3 === 0 ? ["u"] : i % 3 === 1 ? ["t", "v"] : ["v", "u", "t"]));
            all.push(await tagged(["v"]));
          }
          const matches = (j: Job) =>
            !filter.tags ? true : filter.tagMatch === "any" ? filter.tags.some((t) => j.tags.includes(t)) : filter.tags.every((t) => j.tags.includes(t));
          const expected = newest(...all.filter(matches));
          const got = await pages({ ...filter, limit: 5 });
          expect(got.flat()).toEqual(expected);
          expect(got.map((p) => p.length)).toEqual([...Array(Math.floor(expected.length / 5)).fill(5), ...(expected.length % 5 ? [expected.length % 5] : [])]);
        });

        it.each<[string, JobFilter]>([
          ["all", { tags: ["t", "u"] }],
          ["any", { tags: ["u", "t"], tagMatch: "any" }],
          ["all, waiting only", { tags: ["t"], state: "waiting" }],
        ])("pages through %s while jobs are added, changed and deleted between pages: no job twice, none skipped that matched throughout", async (_label, filter) => {
          const jobs: Job[] = [];
          for (let i = 0; i < 20; i++) jobs.push(await tagged(i % 2 ? ["t", "u"] : ["u", "t", "w"]));
          const byAge = newest(...jobs); // newest first: the order pages go in
          const deleted = new Set<string>();
          const changed = new Set<string>();
          const added: string[] = [];
          const got = await pages({ ...filter, limit: 4 }, async (page, seen) => {
            if (page > 3) return;
            // Newer jobs (their ids are above every cursor): on no later page.
            for (let i = 0; i < 2; i++) added.push((await tagged(["t", "u"])).id);
            // Of the jobs not reached yet, one is cancelled and deleted by retention (cancelled
            // before the cutoff), one only cancelled (after it: kept, but no longer waiting); of
            // those already seen, one is deleted.
            const unseen = byAge.filter((id) => id < seen.at(-1)! && !deleted.has(id) && !changed.has(id));
            const [gone, cancelled] = [unseen[1]!, unseen[2]!];
            const earlier = seen.find((id) => !deleted.has(id) && !changed.has(id) && !added.includes(id))!;
            for (const id of [gone, earlier]) {
              await store.cancelJob(id, T - 100);
              deleted.add(id);
            }
            await store.cancelJob(cancelled, T + 1000);
            changed.add(cancelled);
            expect(await system.deleteFinishedBefore(T, 100)).toBe(2);
          });
          const flat = got.flat();
          expect(new Set(flat).size, "no job twice").toBe(flat.length);
          expect([...flat].sort().reverse(), "newest first, page after page").toEqual(flat);
          expect(flat.filter((id) => added.includes(id)), "added after the first page").toEqual([]);
          const matchedThroughout = byAge.filter((id) => !deleted.has(id) && !(filter.state && changed.has(id)));
          for (const id of matchedThroughout) expect(flat, `job ${id} skipped`).toContain(id);
          // The rest: a deleted job only on a page read before it was deleted; a cancelled job only if the filter doesn't exclude it.
          for (const id of flat.filter((i) => !matchedThroughout.includes(i))) expect(deleted.has(id) || !filter.state, `job ${id} returned`).toBe(true);
        });

        it.each<[string, Record<string, unknown>, string]>([
          ["tags that aren't an array", { tags: "customer:42" }, "tags must be an array of strings"],
          ["a tag that isn't a string", { tags: ["ok", 1] }, "tags must be an array of strings"],
          ["an empty tag", { tags: [""] }, `each tag must be 1-${MAX_TAG_LENGTH} characters, got 0`],
          ["a tag no job can have", { tags: ["spring sale"] }, 'invalid tag "spring sale": use A-Z a-z 0-9 _ . : -, starting with a letter or digit'],
          ["more distinct tags than MAX_FILTER_TAGS", { tags: ["a", "b", "c", "d", "e", "f"], tagMatch: "any" }, `a tag filter can name at most ${MAX_FILTER_TAGS} tags`],
          ["an unknown tagMatch", { tags: ["a"], tagMatch: "every" }, 'tagMatch must be "all" or "any"'],
          ["a time that isn't a whole number of ms", { createdFrom: T + 0.5 }, "createdFrom must be a whole number of milliseconds since the epoch"],
          ["a negative time", { createdBefore: -1 }, "createdBefore must be a whole number of milliseconds since the epoch"],
          ["a time as a date string", { createdFrom: "2026-01-05" }, "createdFrom must be a whole number of milliseconds since the epoch"],
          ["an empty time range", { createdFrom: T, createdBefore: T }, "createdFrom must be before createdBefore"],
        ])("listJobs refuses %s with a ValidationError, through the store and Conveyor", async (_label, filter, message) => {
          await tagged(["a"]);
          for (const call of [() => store.listJobs(filter as JobFilter), () => conveyor.listJobs(filter as JobFilter)]) {
            const err = await call().then(() => undefined, (e: unknown) => e);
            expect(err).toBeInstanceOf(ValidationError);
            expect((err as Error).message).toBe(message);
          }
        });

        it("listJobs takes MAX_FILTER_TAGS distinct tags (repeats count once); an empty tag list is no tag condition", async () => {
          const j = await tagged(["t4"]);
          const untagged = await tagged([]);
          const most = ["t0", "t1", "t2", "t3", "t4"];
          expect(most).toHaveLength(MAX_FILTER_TAGS);
          expect(await list({ tags: most, tagMatch: "any" })).toEqual([j.id]);
          expect(await list({ tags: [...most, ...most], tagMatch: "any" })).toEqual([j.id]);
          expect(await list({ tags: [] })).toEqual(newest(j, untagged));
          expect(await list({ tags: [], tagMatch: "any" })).toEqual(newest(j, untagged));
        });

        it("reads the tag slots' indexes, newest first and cut at the page, instead of scanning the tenant's jobs", async () => {
          const many = Array.from({ length: 400 }, () => makeJob({ tags: ["common"] }));
          for (let i = 0; i < many.length; i += 100) await store.insertJobs(many.slice(i, i + 100), []);
          await insert(makeJob({ tags: ["rare", "common"] }), makeJob({ tags: ["common", "rare"] }));
          await raw(system, "ANALYZE {jobs}");
          for (const filter of [{ tags: ["rare"] }, { tags: ["rare", "common"] }, { tags: ["common", "rare"], tagMatch: "any" as const }]) {
            const { sql, params } = await captureSql(system, () => store.listJobs({ ...filter, limit: 10 }));
            const plan = await explain(system, sql, params);
            // Each slot's index is searched for the tag (not a scan of the tenant's jobs that
            // tests each row's tags).
            for (let k = 0; k < MAX_TAGS; k++) {
              const slot =
                spec.backend === "sqlite"
                  ? new RegExp(`SEARCH jobs USING (COVERING )?INDEX idx_jobs_tag_${k} \\(tenant_id=\\? AND <expr>=\\?`)
                  : new RegExp(`(Index Scan (Backward )?using|Bitmap Index Scan on) idx_jobs_tag_${k} `);
              expect(plan, `slot ${k} of ${JSON.stringify(filter)}`).toMatch(slot);
            }
            if (spec.backend === "sqlite") {
              // And the page's rows are read by id.
              expect(plan).not.toMatch(/SCAN jobs\b/);
            } else {
              // Every condition on a slot is an index condition (rechecked on the rows of a bitmap
              // scan), never a filter over rows read another way. (How the page's few rows are then
              // read is the planner's choice: on a table this small, one pass over it can be cheaper
              // than a lookup per id.)
              expect(plan.split("\n").filter((l) => /->> \d+\) = /.test(l) && !/(Index|Recheck) Cond:/.test(l))).toEqual([]);
            }
          }
          expect((await store.listJobs({ tags: ["rare"] })).items).toHaveLength(2);
        });
      });

      describe("changing an existing job's tags", () => {
        const AUDIT = (action: "job.tag" | "job.untag", targetId: string, at = T + 5) => ({ actor: { kind: "cli" as const, tokenId: null, requestId: null }, action, targetId, at });
        const history = async (id: string) => (await store.listJobEvents(id)).map((e) => [e.type, e.data]);
        const auditLog = async () => (await store.listAudit({ limit: 100 })).items.map((e) => [e.action, e.targetId, e.actor.kind]);
        const ids = async (filter: JobFilter) => (await store.listJobs(filter)).items.map((j) => j.id);

        it("adds and removes tags on a job in any state, touching nothing else (not its state, lease or updatedAt)", async () => {
          const states: Partial<Job>[] = [
            { state: "waiting" },
            { state: "delayed", runAt: T + 60_000 },
            { state: "blocked" },
            { state: "active", leaseToken: "tok", leaseExpiresAt: T + 1000, workerId: "w", attempts: 1, startedAt: T },
            { state: "completed", finishedAt: T, result: { ok: true } },
            { state: "dead", finishedAt: T, lastError: "boom", attempts: 3 },
            { state: "cancelled", finishedAt: T },
          ];
          for (const over of states) {
            const [job] = await insert(makeJob({ ...over, tags: ["a"] }));
            const added = await store.addJobTags(job!.id, ["b", "c", "b"], T + 5);
            expect(added).toMatchObject({ job: { ...job, tags: ["a", "b", "c"] }, added: ["b", "c"], removed: [] });
            const removed = await store.removeJobTags(job!.id, ["a", "c"], T + 6);
            expect(removed).toMatchObject({ job: { ...job, tags: ["b"] }, added: [], removed: ["a", "c"] });
            expect(await get(job!.id)).toEqual({ ...job, tags: ["b"] });
          }
        });

        it("adding a tag the job has, or removing one it hasn't, changes nothing and records nothing", async () => {
          const [job] = await insert(makeJob({ tags: ["a", "b"] }));
          const before = await history(job!.id);
          const again = await store.addJobTags(job!.id, ["b", "a"], T + 5, AUDIT("job.tag", job!.id));
          expect(again).toEqual({ job, added: [], removed: [], events: [] });
          expect(await store.removeJobTags(job!.id, ["x", "y"], T + 5, AUDIT("job.untag", job!.id))).toEqual({ job, added: [], removed: [], events: [] });
          expect(await store.addJobTags(job!.id, [], T + 5)).toEqual({ job, added: [], removed: [], events: [] });
          expect(await get(job!.id)).toEqual(job);
          expect(await history(job!.id)).toEqual(before);
          expect(await auditLog()).toEqual([]);
        });

        it("records a change: its history row, a job.tags_changed event and the audit entry (who, which job)", async () => {
          const [job] = await insert(makeJob({ state: "completed", finishedAt: T, tags: ["a"] }));
          const res = (await store.addJobTags(job!.id, ["b"], T + 5, AUDIT("job.tag", job!.id)))!;
          expect(res.events.map((e) => [e.type, e.tenantId, (e as { added?: string[] }).added, (e as { removed?: string[] }).removed, e.at])).toEqual([
            ["job.tags_changed", DEFAULT_TENANT, ["b"], [], T + 5],
          ]);
          await store.removeJobTags(job!.id, ["a"], T + 6, AUDIT("job.untag", job!.id, T + 6));
          expect((await history(job!.id)).slice(-2)).toEqual([
            ["tags_changed", { added: ["b"], removed: [] }],
            ["tags_changed", { added: [], removed: ["a"] }],
          ]);
          expect(await auditLog()).toEqual([
            ["job.untag", job!.id, "cli"],
            ["job.tag", job!.id, "cli"],
          ]);
          await system.sequenceEvents(1000);
          const logged = (await store.listEvents()).filter((e) => e.type === "job.tags_changed");
          expect(logged.map((e) => [e.jobId, (e.data as { added: string[] }).added, (e.data as { removed: string[] }).removed, (e.data as unknown as { job: Job }).job.tags])).toEqual([
            [job!.id, ["b"], [], ["a", "b"]],
            [job!.id, [], ["a"], ["b"]],
          ]);
        });

        it("a tag filter sees a change at once, whichever slot the tags move to", async () => {
          const [j] = await insert(makeJob({ tags: ["a", "b", "c"] }));
          const [other] = await insert(makeJob({ tags: ["b"] }));
          expect(await ids({ tags: ["d"] })).toEqual([]);
          await store.addJobTags(j!.id, ["d"], T + 5); // slot 3
          expect(await ids({ tags: ["d"] })).toEqual([j!.id]);
          await store.removeJobTags(j!.id, ["a"], T + 6); // b, c and d each move down a slot
          expect(await ids({ tags: ["a"] })).toEqual([]);
          expect(await ids({ tags: ["b"] })).toEqual([other!.id, j!.id]);
          expect(await ids({ tags: ["d", "c", "b"] })).toEqual([j!.id]);
          expect(await ids({ tags: ["a", "d"], tagMatch: "any" })).toEqual([j!.id]);
          await store.removeJobTags(j!.id, ["b", "c", "d"], T + 7);
          expect(await ids({ tags: ["b", "c", "d"], tagMatch: "any" })).toEqual([other!.id]);
          expect((await get(j!.id)).tags).toEqual([]);
        });

        it("refuses tags that break the rules, or a result over MAX_TAGS, with a ValidationError, changing nothing", async () => {
          const nine = Array.from({ length: MAX_TAGS - 1 }, (_, i) => `t${i}`);
          const [job] = await insert(makeJob({ tags: nine }));
          const before = await history(job!.id);
          const refusals: [() => Promise<unknown>, string][] = [
            [() => store.addJobTags(job!.id, ["bad tag"], T + 5), `job ${job!.id}: invalid tag "bad tag"`],
            [() => store.removeJobTags(job!.id, [""], T + 5), `job ${job!.id}: each tag must be 1-${MAX_TAG_LENGTH} characters, got 0`],
            [() => store.addJobTags(job!.id, "t9" as never, T + 5), `job ${job!.id}: tags must be an array of strings`],
            [() => store.addJobTags(job!.id, Array.from({ length: MAX_TAGS + 1 }, (_, i) => `n${i}`), T + 5), `job ${job!.id}: a job can have at most ${MAX_TAGS} tags`],
            [() => store.addJobTags(job!.id, ["x", "y"], T + 5), `job ${job!.id}: a job can have at most ${MAX_TAGS} tags (it has ${MAX_TAGS - 1}, and 2 would be added)`],
          ];
          for (const [attempt, message] of refusals) {
            const err = await attempt().then(() => undefined, (e: unknown) => e);
            expect(err).toBeInstanceOf(ValidationError);
            expect((err as Error).message).toContain(message);
          }
          // Exactly MAX_TAGS is fine, and removing makes room in the same job.
          expect((await store.addJobTags(job!.id, ["x"], T + 5))?.job.tags).toEqual([...nine, "x"]);
          expect(await get(job!.id)).toMatchObject({ tags: [...nine, "x"] });
          expect((await history(job!.id)).slice(before.length)).toEqual([["tags_changed", { added: ["x"], removed: [] }]]);
        });

        it("gives undefined for a job that doesn't exist (but refuses invalid tags even then)", async () => {
          expect(await store.addJobTags("nope", ["a"], T)).toBeUndefined();
          expect(await store.removeJobTags("nope", ["a"], T)).toBeUndefined();
          await expect(store.addJobTags("nope", ["bad tag"], T)).rejects.toThrow(ValidationError);
          expect(await auditLog()).toEqual([]);
        });

        it("leaves a blocked job's updatedAt alone, so its time blocked still counts from when it became blocked", async () => {
          const [parent] = await insert(makeJob({ state: "active", leaseToken: "tok" }));
          const kid = makeJob({ state: "blocked", updatedAt: T });
          await store.insertJobs([kid], [], [{ childId: kid.id, parentId: parent!.id, onFailure: "fail" }]);
          await store.addJobTags(kid.id, ["later"], T + 5000);
          const done = await store.completeJob(parent!.id, "tok", null, T + 9000);
          expect(done!.dependents).toMatchObject([{ job: { id: kid.id, state: "waiting", tags: ["later"] }, from: "blocked", blockedMs: 9000 }]);
        });

        it("concurrent changes of one job's tags: none is lost", async () => {
          const [job] = await insert(makeJob({ tags: ["x", "keep"] }));
          await Promise.all([
            store.addJobTags(job!.id, ["a"], T + 1),
            store.addJobTags(job!.id, ["b"], T + 2),
            store.removeJobTags(job!.id, ["x"], T + 3),
            store.addJobTags(job!.id, ["c", "a"], T + 4),
          ]);
          expect([...(await get(job!.id)).tags].sort()).toEqual(["a", "b", "c", "keep"]);
          expect((await history(job!.id)).filter(([type]) => type === "tags_changed")).toHaveLength(4);
        });

        it("through Conveyor: addTags and removeTags publish the event, audit the actor, and refuse a missing job", async () => {
          const job = await enqueue({ tags: ["a"] });
          const seen: [string, string[], string[], string[]][] = [];
          conveyor.events.on("job.tags_changed", (j, added, removed) => seen.push([j.id, j.tags, added, removed]));
          expect((await conveyor.addTags(job.id, ["b", "a"])).tags).toEqual(["a", "b"]);
          expect((await conveyor.addTags(job.id, ["b"])).tags).toEqual(["a", "b"]);
          const actor = { kind: "tenant" as const, tokenId: "tok-1", requestId: "req-1" };
          expect((await conveyor.removeTags(job.id, ["a", "zzz"], actor)).tags).toEqual(["b"]);
          expect(seen).toEqual([
            [job.id, ["a", "b"], ["b"], []],
            [job.id, ["b"], [], ["a"]],
          ]);
          const audit = (await store.listAudit({ limit: 10 })).items;
          expect(audit.map((e) => [e.action, e.targetId, e.actor, e.requestId])).toEqual([
            ["job.untag", job.id, { kind: "tenant", tokenId: "tok-1" }, "req-1"],
            ["job.tag", job.id, { kind: "library", tokenId: null }, null],
          ]);
          await expect(conveyor.addTags("nope", ["a"])).rejects.toThrow(new NotFoundError("job nope not found"));
          await expect(conveyor.removeTags(job.id, ["no good"])).rejects.toThrow(ValidationError);
        });
      });

      describe("tags on every path that creates a job", () => {
        it("a schedule gives its jobs its tags: each fire and each manual run, and new tags after an update", async () => {
          const scheduler = new Scheduler(conveyor);
          const sched = await scheduler.create({ name: "nightly", queue: "q", jobName: "report", cron: "* * * * *", tags: ["nightly", "report", "nightly"] });
          expect(sched.tags).toEqual(["nightly", "report"]);
          expect((await scheduler.get(sched.id)).tags).toEqual(["nightly", "report"]);
          const clock = conveyor.clock as ManualClock;
          clock.advance(sched.nextRunAt - clock.now());
          const [fired] = await scheduler.tick();
          expect((await get(fired!)).tags).toEqual(["nightly", "report"]);
          expect((await get(await scheduler.trigger(sched.id))).tags).toEqual(["nightly", "report"]);
          await scheduler.update(sched.id, { tags: ["weekly"] });
          expect((await scheduler.get(sched.id)).tags).toEqual(["weekly"]);
          await scheduler.update(sched.id, { cron: "*/2 * * * *" }); // tags not given: kept
          expect((await get(await scheduler.trigger(sched.id))).tags).toEqual(["weekly"]);
          expect((await store.listJobs({ tags: ["nightly"] })).items).toHaveLength(2);
          expect((await store.listJobs({ tags: ["weekly"] })).items).toHaveLength(1);
          const untagged = await scheduler.create({ name: "plain", queue: "q", jobName: "x", cron: "* * * * *" });
          expect(untagged.tags).toEqual([]);
          expect((await get(await scheduler.trigger(untagged.id))).tags).toEqual([]);
        });

        it("a schedule's tags follow the job rules: refused by the Scheduler and by the store, changing nothing", async () => {
          const scheduler = new Scheduler(conveyor);
          await expect(scheduler.create({ name: "s", queue: "q", jobName: "x", cron: "* * * * *", tags: ["bad tag"] })).rejects.toThrow('invalid tag "bad tag"');
          const ok = await scheduler.create({ name: "s", queue: "q", jobName: "x", cron: "* * * * *", tags: ["a"] });
          await expect(scheduler.update(ok.id, { tags: Array.from({ length: MAX_TAGS + 1 }, (_, i) => `t${i}`) })).rejects.toThrow(`a job can have at most ${MAX_TAGS} tags`);
          expect((await scheduler.get(ok.id)).tags).toEqual(["a"]);
          await expect(store.insertSchedule(makeSchedule({ tags: ["a", "a"] }))).rejects.toThrow(/^schedule sched-\d+: tags must not repeat a tag$/);
          await expect(store.updateSchedule(ok.id, { tags: ["no good"], updatedAt: T })).rejects.toThrow(`schedule ${ok.id}: invalid tag "no good"`);
          expect((await store.getSchedule(ok.id))?.tags).toEqual(["a"]);
          expect((await store.listSchedules()).map((x) => x.name)).toEqual(["s"]);
        });

        it("a batch gives each job its own tags, and stores none of them if one is invalid", async () => {
          const jobs = await conveyor.enqueueBulk([
            { queue: "q", name: "a", tags: ["customer:1"] },
            { queue: "q", name: "b" },
            { queue: "q", name: "c", tags: ["customer:2", "customer:1"] },
          ]);
          expect(jobs.map((j) => j.tags)).toEqual([["customer:1"], [], ["customer:2", "customer:1"]]);
          for (const j of jobs) expect(await get(j.id)).toEqual(j);
          expect((await store.listJobs({ tags: ["customer:1"] })).items.map((j) => j.name)).toEqual(["c", "a"]);
          await expect(conveyor.enqueueBulk([{ queue: "q", name: "d", tags: ["ok"] }, { queue: "q", name: "e", tags: ["not ok"] }])).rejects.toThrow(ValidationError);
          expect((await store.listJobs({ tags: ["ok"] })).items).toEqual([]);
        });

        it("retention leaves nothing of a deleted job's tags: no index entry in any slot, nothing a filter finds", async () => {
          const ten = Array.from({ length: MAX_TAGS }, (_, i) => `s${i}`);
          const gone = [makeJob({ state: "completed", finishedAt: T - 10, tags: ten }), makeJob({ state: "cancelled", finishedAt: T - 10, tags: ["s0", "x"] })];
          const [kept] = await insert(makeJob({ tags: ["s0", "x"] }), ...gone);
          // One more changed before it is deleted: its old and new tags must both be gone.
          const [changed] = await insert(makeJob({ state: "completed", finishedAt: T - 10, tags: ["old"] }));
          await store.addJobTags(changed!.id, ["new"], T - 5);
          expect(await tagIndexEntries(system)).toEqual([4, 4, 1, 1, 1, 1, 1, 1, 1, 1]);
          expect(await system.deleteFinishedBefore(T, 100)).toBe(3);
          expect(await tagIndexEntries(system)).toEqual([1, 1, 0, 0, 0, 0, 0, 0, 0, 0]);
          for (const tag of [...ten, "x", "old", "new"]) {
            expect((await store.listJobs({ tags: [tag] })).items.map((j) => j.id), tag).toEqual(["s0", "x"].includes(tag) ? [kept!.id] : []);
          }
          expect((await store.listJobs({ tags: ["s9", "old", "new", "s0", "x"], tagMatch: "any" })).items.map((j) => j.id)).toEqual([kept!.id]);
        });
      });

      describe("bulk actions", () => {
        const ids = (jobs: { id: string }[]) => jobs.map((j) => j.id);
        const newest = (...jobs: { id: string }[]) => ids(jobs).sort().reverse();
        const bulkAudits = async () => (await store.listAudit({ limit: 100 })).items.filter((e) => e.action.startsWith("jobs.bulk_"));
        const running = (over: Partial<Job> = {}) => makeJob({ state: "active", leaseToken: `tok-${seq}`, leaseExpiresAt: T + 60_000, workerId: "w", attempts: 1, startedAt: T, ...over });
        /** Every batch of a bulk action until no more: the calls' results. */
        async function drain(action: BulkAction, filter: BulkFilter, limit: number) {
          const calls: BulkExecution[] = [];
          let cursor: string | undefined;
          do {
            const res = await conveyor.bulk(action, filter, { limit, cursor });
            calls.push(res);
            cursor = res.cursor;
            if (!res.more) break;
          } while (calls.length < 100);
          return calls;
        }
        const states = async (...jobs: Job[]) => Promise.all(jobs.map(async (j) => (await store.getJob(j.id))?.state ?? "deleted"));

        it("preview counts the jobs a filter matches (those an action applies to), up to a cap, with the newest as a sample; it changes nothing", async () => {
          const [w1, w2, active, done, dead, cancelled] = await insert(
            makeJob({ tags: ["t"] }),
            makeJob({ tags: ["t"], queue: "other" }),
            running({ tags: ["t"] }),
            makeJob({ tags: ["t"], state: "completed", finishedAt: T }),
            makeJob({ tags: ["t"], state: "dead", finishedAt: T }),
            makeJob({ tags: ["t"], state: "cancelled", finishedAt: T }),
          );
          await insert(makeJob({ tags: ["u"] }), makeJob());
          const before = (await store.listJobs({ limit: 500 })).items;
          const preview = await conveyor.previewBulk({ tags: ["t"] });
          expect(preview).toMatchObject({ count: 6, more: false, cap: PREVIEW_COUNT_CAP });
          expect(ids(preview.sample)).toEqual(newest(w1!, w2!, active!, done!, dead!, cancelled!));
          expect((await conveyor.previewBulk({ tags: ["t"] }, { action: "cancel" })).count).toBe(3);
          expect(ids((await conveyor.previewBulk({ tags: ["t"] }, { action: "retry", sample: 1 })).sample)).toEqual([cancelled!.id]);
          expect((await conveyor.previewBulk({ tags: ["t"] }, { action: "delete" })).count).toBe(3);
          expect((await conveyor.previewBulk({ tags: ["t"], state: "waiting" }, { action: "retry" })).count).toBe(0);
          expect((await conveyor.previewBulk({ tags: ["t"], queue: "other" }, { action: "cancel" })).count).toBe(1);
          // Past the cap: "more than" the cap, without counting the rest.
          expect(await store.previewBulk(null, { tags: ["t"] }, { cap: 4, sample: 0 })).toEqual({ count: 4, more: true, sample: [] });
          expect(await store.previewBulk("cancel", { tags: ["t"] }, { cap: 3, sample: 0 })).toEqual({ count: 3, more: false, sample: [] });
          expect((await store.listJobs({ limit: 500 })).items).toEqual(before);
          expect(await bulkAudits()).toEqual([]);
        });

        it.each<[string, (at: number) => BulkFilter]>([
          ["queue", () => ({ queue: "pick" })],
          ["state", () => ({ state: "delayed" })],
          ["name", () => ({ name: "pick" })],
          ["schedule", () => ({ scheduleId: "s-pick" })],
          ["all tags", () => ({ tags: ["a", "b"] })],
          ["any tag", () => ({ tags: ["b", "c"], tagMatch: "any" })],
          ["time range", (at) => ({ createdFrom: at, createdBefore: at + 2 })],
          ["several at once", (at) => ({ queue: "pick", tags: ["a"], createdFrom: at })],
        ])("cancel acts on exactly the unfinished jobs listing finds with the filter: %s", async (_label, make) => {
          const at = T + 100;
          const jobs = await insert(
            makeJob({ queue: "pick", tags: ["a", "b"], createdAt: at }),
            makeJob({ name: "pick", state: "delayed", runAt: T + 60_000, tags: ["c"], createdAt: at + 1 }),
            makeJob({ scheduleId: "s-pick", tags: ["a"], createdAt: at + 2 }),
            makeJob({ queue: "pick", tags: ["a"], state: "completed", finishedAt: T, createdAt: at }),
            running({ queue: "pick", tags: ["b"], createdAt: at - 1 }),
            makeJob({ tags: ["z"], createdAt: at - 5 }),
          );
          const filter = make(at);
          const expected = (await store.listJobs({ ...filter, limit: 500 })).items.filter((j) => UNFINISHED_STATES.includes(j.state)).map((j) => j.id);
          expect(expected.length).toBeGreaterThan(0);
          const res = await conveyor.bulk("cancel", filter);
          expect(res).toMatchObject({ changed: expected.length, more: false, stoppedBy: null });
          for (const j of jobs) {
            const now = (await store.getJob(j!.id))!;
            expect(now.state, j!.id).toBe(expected.includes(j!.id) ? "cancelled" : j!.state);
          }
        });

        it("cancel: as a single cancel: a running job loses its lease, dependents follow their policies, keys and quota slots are freed, the same events", async () => {
          await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 4 } }, T);
          const [parent, work] = await insert(makeJob({ tags: ["batch"], uniqueKey: "k1" }), running({ tags: ["batch"] }));
          const kidFail = makeJob({ state: "blocked" });
          const kidIgnore = makeJob({ state: "blocked" });
          await store.insertJobs([kidFail, kidIgnore], [], [
            { childId: kidFail.id, parentId: parent!.id, onFailure: "fail" },
            { childId: kidIgnore.id, parentId: parent!.id, onFailure: "ignore" },
          ]);
          await expect(conveyor.enqueue({ queue: "q", name: "x" })).rejects.toThrow(QuotaExceededError);
          const seen: string[] = [];
          conveyor.events.onAny((event, ...args) => seen.push(`${event} ${(args[0] as Job).id}`));
          const res = await conveyor.bulk("cancel", { tags: ["batch"] });
          expect(res).toMatchObject({ changed: 2, dependents: 2, more: false });
          expect(await states(parent!, work!, kidFail, kidIgnore)).toEqual(["cancelled", "cancelled", "cancelled", "waiting"]);
          // The worker that held the lease can't complete the job any more.
          expect(await store.completeJob(work!.id, work!.leaseToken!, null, T + 5)).toBeUndefined();
          expect((await get(work!.id)).leaseToken).toBeNull();
          // Newest first: the running job, then the parent with its dependents, as cancelJob records them.
          expect(seen).toEqual([`job.cancelled ${work!.id}`, `job.cancelled ${parent!.id}`, `job.cancelled ${kidFail.id}`, `job.unblocked ${kidIgnore.id}`]);
          expect((await store.listJobEvents(parent!.id)).at(-1)).toMatchObject({ type: "cancelled", data: { previousState: "waiting" } });
          // The unique key is free again, and so are the quota's slots.
          expect((await conveyor.enqueue({ queue: "q", name: "x", uniqueKey: "k1" })).id).not.toBe(parent!.id);
          expect((await system.tenantUsage(DEFAULT_TENANT, T)).unfinishedJobs).toBe(2);
        });

        it("retry: dead and cancelled jobs only, as a single retry; refusals are skipped and counted; dependents come back", async () => {
          // `dead` and `failedParent` die once their dependents exist (an edge to a dead job can't be made).
          const [dead, cancelled, waiting, keyed, holder, failedParent] = await insert(
            running({ tags: ["r"], attempts: 3 }),
            makeJob({ tags: ["r"], state: "cancelled", finishedAt: T }),
            makeJob({ tags: ["r"] }),
            makeJob({ tags: ["r"], state: "dead", finishedAt: T, uniqueKey: "held" }),
            makeJob({ uniqueKey: "held" }),
            running(),
          );
          const blockedByFailed = makeJob({ tags: ["r"], state: "cancelled", finishedAt: T });
          await store.insertJobs([blockedByFailed], [], [{ childId: blockedByFailed.id, parentId: failedParent!.id, onFailure: "fail" }]);
          const revived = makeJob({ state: "cancelled", finishedAt: T, terminatedBy: dead!.id });
          await store.insertJobs([revived], [], [{ childId: revived.id, parentId: dead!.id, onFailure: "fail" }]);
          await store.markDead(dead!.id, dead!.leaseToken!, "boom", T);
          await store.markDead(failedParent!.id, failedParent!.leaseToken!, "boom", T);
          const res = await conveyor.bulk("retry", { tags: ["r"] });
          expect(res).toMatchObject({ changed: 2, dependents: 1, skipped: { changed: 0, unique_key: 1, dependency: 1 }, more: false });
          expect(await states(dead!, cancelled!, waiting!, keyed!, holder!, blockedByFailed, revived)).toEqual(["waiting", "waiting", "waiting", "dead", "waiting", "cancelled", "blocked"]);
          expect(await get(dead!.id)).toMatchObject({ attempts: 0, finishedAt: null });
        });

        it("retry stops at the tenant's job quota: that retry is undone and the rest left for the next call", async () => {
          await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 2 } }, T);
          const dead = await insert(...Array.from({ length: 4 }, () => makeJob({ tags: ["q"], state: "dead", finishedAt: T })));
          await insert(makeJob());
          const first = await conveyor.bulk("retry", { tags: ["q"] }, { limit: 10 });
          expect(first).toMatchObject({ changed: 1, stoppedBy: "quota", more: true, cursor: newest(...dead)[0] });
          expect((await system.tenantUsage(DEFAULT_TENANT, T)).unfinishedJobs).toBe(2);
          await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: null } }, T);
          const rest = await conveyor.bulk("retry", { tags: ["q"] }, { limit: 10, cursor: first.cursor });
          expect(rest).toMatchObject({ changed: 3, stoppedBy: null, more: false });
          expect(await states(...dead)).toEqual(["waiting", "waiting", "waiting", "waiting"]);
        });

        it("delete: finished jobs only, with their history; a job an unfinished job depends on is kept; with a rate quota, recent jobs are kept", async () => {
          const [done, dead, cancelled, waiting, needed] = await insert(
            makeJob({ tags: ["d"], state: "completed", finishedAt: T, createdAt: T - 120_000 }),
            makeJob({ tags: ["d"], state: "dead", finishedAt: T, createdAt: T - 120_000 }),
            makeJob({ tags: ["d"], state: "cancelled", finishedAt: T, createdAt: T - 120_000 }),
            makeJob({ tags: ["d"] }),
            makeJob({ tags: ["d"], state: "completed", finishedAt: T, createdAt: T - 120_000 }),
          );
          const kid = makeJob({ state: "blocked" });
          await store.insertJobs([kid], [], [{ childId: kid.id, parentId: needed!.id, onFailure: "fail" }]);
          await store.appendJobEvent(done!.id, "note", null, T);
          const [recent] = await insert(makeJob({ tags: ["d"], state: "completed", finishedAt: T, createdAt: T - 1000 }));
          await system.updateTenant(DEFAULT_TENANT, { quotas: { maxEnqueuePerMinute: 100 } }, T);
          const res = await conveyor.bulk("delete", { tags: ["d"] });
          expect(res).toMatchObject({ changed: 3, skipped: { dependents: 1, rate_window: 1, changed: 0 }, more: false });
          // (The dependent was released at once, its dependency being done: unfinished, it keeps it.)
          expect(await states(done!, dead!, cancelled!, waiting!, needed!, recent!, kid)).toEqual(["deleted", "deleted", "deleted", "waiting", "completed", "completed", "waiting"]);
          expect(await store.listJobEvents(done!.id)).toEqual([]);
          expect((await store.listJobs({ tags: ["d"] })).items.map((j) => j.id).sort()).toEqual(ids([waiting!, needed!, recent!]).sort());
          // Without the rate quota, the recent one can go: usage (jobs made in the last minute) drops with it.
          await system.updateTenant(DEFAULT_TENANT, { quotas: { maxEnqueuePerMinute: null } }, T);
          const usage = (await system.tenantUsage(DEFAULT_TENANT, T)).enqueuesLastMinute;
          expect(await conveyor.bulk("delete", { tags: ["d"], createdFrom: T - 60_000 })).toMatchObject({ changed: 1 });
          expect((await system.tenantUsage(DEFAULT_TENANT, T)).enqueuesLastMinute).toBe(usage - 1);
        });

        it("acts on a job only if it is unchanged since it was matched; one that changed meanwhile is skipped (and left as it is)", async () => {
          // (Claims take the highest priority first: `claimed`, then `reclaimed`.)
          const [claimed, finished, cancelledElsewhere, untagged, reclaimed, beating, untouched] = await insert(
            makeJob({ tags: ["c"], priority: 10 }),
            running({ tags: ["c"] }),
            makeJob({ tags: ["c"] }),
            makeJob({ tags: ["c"] }),
            makeJob({ tags: ["c"], priority: 5 }),
            running({ tags: ["c"] }),
            makeJob({ tags: ["c"] }),
          );
          const found = await store.bulkCandidates("cancel", { tags: ["c"] }, undefined, 100);
          expect(found.jobs).toHaveLength(7);
          // Meanwhile, elsewhere:
          await store.updateQueue("q", { concurrency: 0 }, T);
          const claim = (id: string, token: string) => store.claimNext({ queues: ["q"], workerId: "w2", leaseToken: token, leaseExpiresAt: T + 9000, now: T + 1 }).then((r) => expect(r?.job.id).toBe(id));
          await claim(claimed!.id, "new-lease");
          await store.completeJob(finished!.id, finished!.leaseToken!, null, T + 2);
          await store.cancelJob(cancelledElsewhere!.id, T + 3);
          await store.removeJobTags(untagged!.id, ["c"], T + 4);
          await claim(reclaimed!.id, "lease-2");
          await store.releaseLease(reclaimed!.id, "lease-2", T + 5); // waiting again, but not the same
          await store.extendLease(beating!.id, beating!.leaseToken!, T + 99_000, T + 6); // a heartbeat: the same run
          const res = await store.applyBulk({
            action: "cancel",
            filter: { tags: ["c"] },
            candidates: found.jobs,
            moreMatched: false,
            cap: 100,
            now: T + 10,
            audit: { actor: LIBRARY_ACTOR, action: "jobs.bulk_cancel", targetId: "b1", at: T + 10 },
          });
          expect(res).toMatchObject({ changed: 2, dependents: 0, skipped: { changed: 5 }, processed: 7, more: false });
          expect(await states(claimed!, finished!, cancelledElsewhere!, untagged!, reclaimed!, beating!, untouched!)).toEqual(["active", "completed", "cancelled", "waiting", "waiting", "cancelled", "cancelled"]);
          expect((await get(claimed!.id)).leaseToken).toBe("new-lease");
          expect((await get(cancelledElsewhere!.id)).finishedAt).toBe(T + 3);
          expect(res.events.map((e) => [e.type, (e as { job: Job }).job.id])).toEqual([
            ["job.cancelled", untouched!.id],
            ["job.cancelled", beating!.id],
          ]);
        });

        it("a retry or delete decided on a stale match is skipped too", async () => {
          const [dead, done] = await insert(makeJob({ tags: ["s"], state: "dead", finishedAt: T }), makeJob({ tags: ["s"], state: "completed", finishedAt: T }));
          const toRetry = await store.bulkCandidates("retry", { tags: ["s"] }, undefined, 10);
          const toDelete = await store.bulkCandidates("delete", { tags: ["s"] }, undefined, 10);
          await store.retryJob(dead!.id, T + 1);
          const audit = (action: AuditAction) => ({ actor: LIBRARY_ACTOR, action, targetId: "b", at: T + 2 });
          expect(await store.applyBulk({ action: "retry", filter: { tags: ["s"] }, candidates: toRetry.jobs, moreMatched: false, cap: 10, now: T + 2, audit: audit("jobs.bulk_retry") })).toMatchObject({ changed: 0, skipped: { changed: 1 } });
          expect(await store.applyBulk({ action: "delete", filter: { tags: ["s"] }, candidates: toDelete.jobs, moreMatched: false, cap: 10, now: T + 2, audit: audit("jobs.bulk_delete") })).toMatchObject({ changed: 1, skipped: { changed: 1 } });
          expect(await states(dead!, done!)).toEqual(["waiting", "deleted"]);
          expect((await get(dead!.id)).attempts).toBe(0);
        });

        it("a job its batch changed earlier (as another's dependent) is decided on as it is then: skipped, never acted on twice", async () => {
          // Ids needn't follow creation order (two processes in the same millisecond): here the
          // dependent sorts before its dependency, so the batch (newest first) cancels the
          // dependency first, which cancels the dependent, and then comes to the dependent.
          const parent = makeJob({ id: "zz-parent", tags: ["order"] });
          await insert(parent);
          const kid = makeJob({ id: "aa-kid", state: "blocked", tags: ["order"] });
          await store.insertJobs([kid], [], [{ childId: kid.id, parentId: parent.id, onFailure: "fail" }]);
          const res = await conveyor.bulk("cancel", { tags: ["order"] });
          expect(res).toMatchObject({ changed: 1, dependents: 1, skipped: { changed: 1 } });
          expect((await store.listJobEvents(kid.id)).filter((e) => e.type === "cancelled")).toHaveLength(1);
          expect(await get(kid.id)).toMatchObject({ state: "cancelled", terminatedBy: parent.id });
        });

        it("never acts on a candidate in a state the action doesn't apply to, whatever it is handed", async () => {
          const [waiting, done] = await insert(makeJob({ tags: ["h"] }), makeJob({ tags: ["h"], state: "completed", finishedAt: T }));
          const audit = (action: AuditAction) => ({ actor: LIBRARY_ACTOR, action, targetId: "b", at: T });
          // Handed jobs bulkCandidates would never have matched for these actions.
          expect(await store.applyBulk({ action: "delete", filter: { tags: ["h"] }, candidates: [waiting!], moreMatched: false, cap: 10, now: T, audit: audit("jobs.bulk_delete") })).toMatchObject({ changed: 0, skipped: { changed: 1 } });
          expect(await store.applyBulk({ action: "cancel", filter: { tags: ["h"] }, candidates: [done!], moreMatched: false, cap: 10, now: T, audit: audit("jobs.bulk_cancel") })).toMatchObject({ changed: 0, skipped: { changed: 1 } });
          expect(await store.applyBulk({ action: "retry", filter: { tags: ["h"] }, candidates: [done!, waiting!], moreMatched: false, cap: 10, now: T, audit: audit("jobs.bulk_retry") })).toMatchObject({ changed: 0, skipped: { changed: 2 } });
          expect([(await get(waiting!.id)).state, (await get(done!.id)).state]).toEqual(["waiting", "completed"]);
        });

        it("changes at most `limit` jobs a call (dependents included), says whether more remain, and goes on from its cursor, each job once", async () => {
          const jobs = await insert(...Array.from({ length: 7 }, () => makeJob({ tags: ["many"] })));
          const calls = await drain("cancel", { tags: ["many"] }, 3);
          expect(calls.map((c) => [c.changed, c.more])).toEqual([
            [3, true],
            [3, true],
            [1, false],
          ]);
          expect(calls.at(-1)!.cursor).toBeUndefined();
          expect(await states(...jobs)).toEqual(Array(7).fill("cancelled"));
          // Dependents count: a parent with two dependents fills a batch of 2, and the next waits.
          const [p1, p2] = await insert(makeJob({ tags: ["deps"] }), makeJob({ tags: ["deps"] }));
          const kids = [makeJob({ state: "blocked" }), makeJob({ state: "blocked" })];
          await store.insertJobs(kids, [], kids.map((k) => ({ childId: k.id, parentId: p2!.id, onFailure: "fail" as const })));
          const first = await conveyor.bulk("cancel", { tags: ["deps"] }, { limit: 2 });
          expect(first).toMatchObject({ changed: 1, dependents: 2, stoppedBy: "cap", more: true, cursor: p2!.id });
          expect(await states(p1!)).toEqual(["waiting"]);
          expect(await conveyor.bulk("cancel", { tags: ["deps"] }, { limit: 2, cursor: first.cursor })).toMatchObject({ changed: 1, more: false });
        });

        it("refuses a filter with no condition unless all: true, and a batch size out of range", async () => {
          const [job] = await insert(makeJob({ state: "dead", finishedAt: T }));
          for (const action of BULK_ACTIONS) {
            await expect(conveyor.bulk(action, {})).rejects.toThrow(new ValidationError("a bulk action needs a filter (queue, state, name, scheduleId, tags or a time range); to act on every job, pass all: true"));
            await expect(conveyor.bulk(action, { tags: [] })).rejects.toThrow(ValidationError);
          }
          await expect(conveyor.bulk("retry", { state: "dead" }, { limit: 0 })).rejects.toThrow(new ValidationError(`limit must be a whole number from 1 to ${MAX_BULK_BATCH}`));
          await expect(conveyor.bulk("retry", { state: "dead" }, { limit: MAX_BULK_BATCH + 1 })).rejects.toThrow(ValidationError);
          await expect(conveyor.bulk("retry", { tags: ["bad tag"] })).rejects.toThrow('invalid tag "bad tag"');
          await expect(conveyor.bulk("archive" as BulkAction, { state: "dead" })).rejects.toThrow("action must be one of cancel, retry, delete");
          expect(await states(job!)).toEqual(["dead"]);
          expect(await bulkAudits()).toEqual([]);
          expect(await conveyor.bulk("retry", {}, { all: true })).toMatchObject({ changed: 1 });
        });

        it("records one audit entry per call: who, the filter and the counts (even when nothing matched)", async () => {
          await insert(makeJob({ tags: ["a"] }), makeJob({ tags: ["a"] }), makeJob({ tags: ["a"], state: "completed", finishedAt: T }));
          const actor = { kind: "tenant" as const, tokenId: "tok-9", requestId: "req-9" };
          const res = await conveyor.bulk("cancel", { tags: ["a"], queue: "q" }, { limit: 1 }, actor);
          await conveyor.bulk("delete", { tags: ["nothing"] });
          const [nothing, one] = await bulkAudits();
          expect(one).toMatchObject({
            action: "jobs.bulk_cancel",
            targetId: res.id,
            actor: { kind: "tenant", tokenId: "tok-9" },
            requestId: "req-9",
            details: { filter: { queue: "q", tags: ["a"], tagMatch: "all" }, all: false, limit: 1, cursor: null, matched: 1, changed: 1, dependents: 0, skipped: { changed: 0, unique_key: 0, dependency: 0, dependents: 0, rate_window: 0 }, processed: 1, stoppedBy: null, more: true },
          });
          expect(nothing).toMatchObject({ action: "jobs.bulk_delete", actor: { kind: "library", tokenId: null }, details: { filter: { tags: ["nothing"], tagMatch: "all" }, matched: 0, changed: 0, more: false } });
        });

        it("publishes on the bus exactly the events the log holds for the call", async () => {
          const [p] = await insert(makeJob({ tags: ["e"] }), makeJob({ tags: ["e"], state: "dead", finishedAt: T }));
          const kid = makeJob({ state: "blocked" });
          await store.insertJobs([kid], [], [{ childId: kid.id, parentId: p!.id, onFailure: "fail" }]);
          const bus: string[] = [];
          conveyor.events.onAny((event, ...args) => bus.push(`${event} ${(args[0] as Job).id}`));
          await system.sequenceEvents(1000);
          const after = await system.lastEventPosition();
          await conveyor.bulk("cancel", { tags: ["e"] });
          await conveyor.bulk("retry", { tags: ["e"] });
          await system.sequenceEvents(1000);
          const log = (await store.listEvents({ after })).map((e) => `${e.type} ${e.jobId}`);
          expect(bus).toEqual(log);
          expect(bus.map((b) => b.split(" ")[0])).toEqual(["job.cancelled", "job.cancelled", "job.enqueued", "job.enqueued", "job.enqueued"]);
        });
      });

      it("refuses, at the store, tags Conveyor would not have stored (invalid, repeated, too many) with a ValidationError, storing nothing", async () => {
        const schedule = makeSchedule({ nextRunAt: T });
        await store.insertSchedule(schedule);
        const cases: [Job, string][] = [
          [makeJob({ tags: ["a", "a"] }), "tags must not repeat a tag"],
          [makeJob({ tags: ["bad tag"] }), 'invalid tag "bad tag"'],
          [makeJob({ tags: TOO_MANY }), `a job can have at most ${MAX_TAGS} tags`],
        ];
        for (const [bad, message] of cases) {
          const attempts: (() => Promise<unknown>)[] = [
            () => store.insertJob(bad),
            () => store.insertJobs([makeJob(), bad], []),
            () => store.insertFlow({ id: "fn", jobs: [{ ...bad, flowId: "fn", flowKey: "k" }], dependencies: [], events: [] }),
            () => store.fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T, job: bad }),
          ];
          for (const attempt of attempts) {
            const err = await attempt().then(() => undefined, (e: unknown) => e);
            expect(err).toBeInstanceOf(ValidationError);
            expect((err as Error).message).toContain(`job ${bad.id}: ${message}`);
          }
        }
        expect((await store.listJobs({})).items).toEqual([]);
        expect((await store.getSchedule(schedule.id))?.nextRunAt).toBe(T);
      });
    });
  });
}

/**
 * The last statement `run` makes through the store's connection that has a tag filter's arms
 * (SQL and parameters), captured by wrapping the connection for the call.
 */
async function captureSql(store: Store, run: () => Promise<unknown>): Promise<{ sql: string; params: unknown[] }> {
  const seen: { sql: string; params: unknown[] }[] = [];
  if (store instanceof SqliteStore) {
    const db = store.db;
    const prepare = db.prepare.bind(db);
    const restore = unwrapLater(db, "prepare");
    db.prepare = ((sql: string) => {
      const stmt = prepare(sql);
      const all = stmt.all.bind(stmt);
      stmt.all = ((...params: SQLInputValue[]) => {
        seen.push({ sql, params });
        return all(...params);
      }) as typeof stmt.all;
      return stmt;
    }) as typeof db.prepare;
    try {
      await run();
    } finally {
      restore();
    }
  } else if (store instanceof PostgresStore) {
    const db = store.db;
    const query = db.query.bind(db);
    const restore = unwrapLater(db, "query");
    db.query = ((sql: string, params?: unknown[]) => {
      seen.push({ sql, params: params ?? [] });
      return query(sql, params);
    }) as typeof db.query;
    try {
      await run();
    } finally {
      restore();
    }
  }
  const found = seen.filter((s) => s.sql.includes("UNION ALL")).at(-1);
  if (!found) throw new Error("no tag filter statement was run");
  return found;
}

/** A function that puts `obj[key]` back as it is now (an own property, or the prototype's). */
function unwrapLater<T extends object>(obj: T, key: keyof T): () => void {
  const own = Object.getOwnPropertyDescriptor(obj, key);
  return () => {
    if (own) Object.defineProperty(obj, key, own);
    else delete obj[key];
  };
}

/** The query plan of `sql` as text: SQLite's EXPLAIN QUERY PLAN, or PostgreSQL's EXPLAIN. */
async function explain(store: Store, sql: string, params: unknown[]): Promise<string> {
  if (store instanceof SqliteStore) return (store.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(params as SQLInputValue[])) as { detail: string }[]).map((r) => r.detail).join("\n");
  if (store instanceof PostgresStore) return (await store.db.query(`EXPLAIN ${sql}`, params)).rows.map((r) => String(r["QUERY PLAN"])).join("\n");
  throw new Error("EXPLAIN needs a SqliteStore or a PostgresStore");
}

/**
 * The entries in each tag slot's index (idx_jobs_tag_0 ... 9), counted in the index itself.
 * SQLite deletes an index entry with its row, so a count through the index is what it holds.
 * PostgreSQL leaves a deleted row's entries for vacuum: the count is the one VACUUM records for
 * each index after scanning it (it scans them when there are dead rows to clean up).
 */
async function tagIndexEntries(store: Store): Promise<number[]> {
  const slots = Array.from({ length: MAX_TAGS }, (_, k) => k);
  if (store instanceof SqliteStore) {
    return slots.map((k) => Number((store.db.prepare(`SELECT count(*) AS n FROM jobs INDEXED BY idx_jobs_tag_${k} WHERE json_extract(tags, '$[${k}]') IS NOT NULL`).get() as { n: number }).n));
  }
  if (store instanceof PostgresStore) {
    // A row to delete, so that VACUUM scans every index now (with no dead rows, it may not).
    await store.db.query(`INSERT INTO "${store.schema}".jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('zz-vacuum', 'q', 'x', 'waiting', 0, 0, 0, 'default')`);
    await store.db.query(`DELETE FROM "${store.schema}".jobs WHERE id = 'zz-vacuum'`);
    await store.db.query(`VACUUM (INDEX_CLEANUP ON) "${store.schema}".jobs`);
    const rows = (
      await store.db.query(
        `SELECT c.relname, c.reltuples FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname LIKE 'idx\\_jobs\\_tag\\_%'`,
        [store.schema],
      )
    ).rows;
    return slots.map((k) => Number(rows.find((r) => r.relname === `idx_jobs_tag_${k}`)!.reltuples));
  }
  throw new Error("tagIndexEntries needs a SqliteStore or a PostgresStore");
}
