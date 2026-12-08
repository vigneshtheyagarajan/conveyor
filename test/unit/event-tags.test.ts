// A job's tags in what watchers see: the event log's copy of the job (and so GET /v1/events and
// the event replay), webhook bodies, and the tag filters of webhooks and the event stream
// (docs/tags.md, "Events, webhooks and the event stream"). The stores write events through
// eventRow on both backends; event-log.test.ts, webhooks.test.ts and event-stream.test.ts check
// the same through SQLite and PGlite.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { streamEventData } from "../../src/api/event-stream.js";
import type { DomainEvent } from "../../src/core/events.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { FlowOutcome, Job, TagMatch } from "../../src/core/types.js";
import { eventMatches, eventTags, MissingFlow, type EventFilter } from "../../src/events/filter.js";
import { checkTagFilter, eventRow, tagsMatch } from "../../src/storage/shared.js";
import type { StoredEvent } from "../../src/storage/store.js";
import { deliveryBody, WEBHOOK_EVENTS } from "../../src/webhooks/dispatcher.js";

const T = 1_767_614_400_000;

function job(id: string, over: Partial<Job> = {}): Job {
  return {
    tenantId: DEFAULT_TENANT,
    id,
    queue: "emails",
    name: "send",
    payload: { to: "a@b.c" },
    state: "waiting",
    priority: 0,
    attempts: 0,
    maxAttempts: 3,
    backoff: { type: "exponential", baseMs: 1000 } as Job["backoff"], // (as the fixture was made)
    timeoutMs: 0,
    runAt: T,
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
    expiresAt: null,
    expireAfterMs: null,
    batchId: null,
    scheduleId: null,
    flowId: null,
    flowKey: null,
    terminatedBy: null,
    traceparent: null,
    tags: [],
    ...over,
  };
}

/** One event of every kind that carries a job, and a flow verdict (the fixture's list). */
function sampleEvents(over: Partial<Job> = {}): DomainEvent[] {
  const j = (id: string, o: Partial<Job> = {}) => job(id, { ...o, ...over });
  const active = j("j2", { state: "active", attempts: 1, startedAt: T + 5, workerId: "w1", leaseToken: "secret", leaseExpiresAt: T + 30_000 });
  const outcome: FlowOutcome = { tenantId: DEFAULT_TENANT, flowId: "f1", event: "flow.failed", reason: "cancelled", jobId: "j3", at: T + 3, dispatchedAt: null };
  return [
    { type: "job.enqueued", job: j("j1"), from: null, cause: null, at: T },
    { type: "job.claimed", job: active, from: "waiting", cause: null, workerId: "w1", at: T + 5 },
    { type: "job.completed", job: { ...active, state: "completed", finishedAt: T + 9, result: { ok: 1 }, leaseToken: null }, from: "active", cause: null, at: T + 9 },
    { type: "job.failed", job: { ...active, state: "delayed", lastError: "boom" }, from: "active", cause: null, error: "boom", at: T + 9 },
    { type: "job.retrying", job: { ...active, state: "delayed", lastError: "boom" }, from: "active", cause: null, error: "boom", delayMs: 2000, at: T + 9 },
    { type: "job.dead", job: { ...active, state: "dead", lastError: "boom", finishedAt: T + 9 }, from: "active", cause: null, error: "boom", at: T + 9 },
    { type: "job.cancelled", job: j("j3", { state: "cancelled", finishedAt: T + 3, terminatedBy: "j9", flowId: "f1", flowKey: "a" }), from: "blocked", cause: "j9", at: T + 3 },
    { type: "job.unblocked", job: j("j4"), from: "blocked", cause: "j1", blockedMs: 1234, at: T + 2 },
    { type: "job.reaped", job: { ...active, state: "waiting" }, from: "active", cause: null, at: T + 40_000 },
    { type: "job.released", job: { ...active, state: "waiting" }, from: "active", cause: null, workerId: "w1", at: T + 7 },
    { type: "job.promoted", job: j("j5", { traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" }), from: "delayed", cause: null, at: T + 8 },
    { type: "schedule.fired", scheduleId: "s1", job: j("j6", { scheduleId: "s1" }), at: T + 1 },
    { type: "flow.failed", outcome, at: T + 3 },
  ];
}

/** An event as the log hands it back (listEvents): what the stream and the webhook fan-out read. */
function stored(e: DomainEvent, i = 0): StoredEvent {
  const row = eventRow(e);
  return {
    tenantId: DEFAULT_TENANT,
    id: i + 1,
    position: i + 1,
    uid: `uid-${i + 1}`,
    type: row.type,
    jobId: row.jobId,
    queue: row.queue,
    flowId: row.flowId,
    orderKey: row.orderKey,
    data: JSON.parse(row.data),
    traceparent: row.traceparent,
    at: row.at,
  };
}

const isWebhookEvent = (type: string) => (WEBHOOK_EVENTS as readonly string[]).includes(type);

describe("jobs without tags: events and webhook bodies exactly as before tags existed", () => {
  // Made by the code before job tags (the merged code without them; bodies carry the worker, the expired count, job.released) from the same events,
  // byte for byte: each event's stored row (type, job, queue, flow, order key, data as a string,
  // trace, time), its GET /v1/events message data, and its webhook body (null: not sent to webhooks).
  const golden = JSON.parse(readFileSync(new URL("../fixtures/untagged-events.json", import.meta.url), "utf8")) as { row: unknown; stream: string; body: string | null }[];

  it("has one entry per sample event", () => {
    expect(golden).toHaveLength(sampleEvents().length);
  });

  it.each(sampleEvents().map((e, i) => [e.type, i] as const))("%s: the stored row, the stream's message and the webhook body are unchanged", (_type, i) => {
    const flows = new Map([["f1", [job("j3", { state: "cancelled", flowId: "f1", flowKey: "a" }), job("j7", { flowId: "f1", flowKey: "b" })]]]);
    const e = sampleEvents()[i]!;
    const s = stored(e, i);
    expect(eventRow(e)).toEqual(golden[i]!.row);
    expect(JSON.stringify(streamEventData(s))).toBe(golden[i]!.stream);
    expect(isWebhookEvent(e.type) ? deliveryBody(s, flows) : null).toBe(golden[i]!.body);
  });

  it("a job whose last tag was removed is recorded as a job without tags", () => {
    const e: DomainEvent = { type: "job.tags_changed", job: job("a"), from: "waiting", cause: null, added: [], removed: ["x"], at: T };
    const data = JSON.parse(eventRow(e).data) as { job: Record<string, unknown>; removed: string[] };
    expect(data.job).not.toHaveProperty("tags");
    expect(data.removed).toEqual(["x"]);
  });
});

describe("jobs with tags: the tags in every event that carries the job, and in webhook bodies", () => {
  const tags = ["customer:42", "spring-sale"];

  it.each(sampleEvents({ tags }).map((e, i) => [e.type, i] as const))("%s", (type, i) => {
    const e = sampleEvents({ tags })[i]!;
    const data = stored(e, i).data as { job?: Record<string, unknown>; tags?: string[] };
    const untagged = stored(sampleEvents()[i]!, i).data as { job?: Record<string, unknown> };
    if (type.startsWith("job.")) {
      // The job as before, with its tags last.
      expect(data.job).toEqual({ ...untagged.job, tags });
      expect(Object.keys(data.job!).at(-1)).toBe("tags");
    } else if (type === "schedule.fired") {
      expect(data).toEqual({ scheduleId: "s1", jobId: "j6", tags });
    } else {
      // A flow verdict carries no job of its own.
      expect(JSON.stringify(data)).not.toContain("tags");
    }
    expect(eventTags(stored(e, i))).toEqual(type.startsWith("flow.") ? undefined : tags);
  });

  it("webhook bodies: the job's tags last in `data`; a flow verdict's jobs each with theirs, when they have any", () => {
    const flows = new Map([["f1", [job("j3", { state: "cancelled", flowId: "f1", flowKey: "a", tags: ["x"] }), job("j7", { flowId: "f1", flowKey: "b" })]]]);
    for (const [i, e] of sampleEvents({ tags }).entries()) {
      if (!isWebhookEvent(e.type)) continue;
      const body = JSON.parse(deliveryBody(stored(e, i), flows)) as { data: Record<string, unknown> & { jobs?: Record<string, unknown>[] } };
      const before = JSON.parse(deliveryBody(stored(sampleEvents()[i]!, i), new Map([["f1", flows.get("f1")!.map((j) => ({ ...j, tags: [] }))]]))) as { data: Record<string, unknown> };
      if (e.type.startsWith("flow.")) {
        expect(body.data.jobs).toEqual([
          { id: "j3", key: "a", queue: "emails", name: "send", state: "cancelled", tags: ["x"] },
          { id: "j7", key: "b", queue: "emails", name: "send", state: "waiting" },
        ]);
      } else {
        expect(body.data).toEqual({ ...before.data, tags });
        expect(Object.keys(body.data).at(-1)).toBe("tags");
      }
    }
  });

  it("job.tags_changed: the job with its new tags, and what was added and removed", () => {
    const e: DomainEvent = { type: "job.tags_changed", job: job("a", { tags: ["x", "y"] }), from: "waiting", cause: null, added: ["y"], removed: ["z"], at: T };
    expect(JSON.parse(eventRow(e).data)).toMatchObject({ job: { id: "a", tags: ["x", "y"] }, added: ["y"], removed: ["z"] });
  });
});

describe("tag filters of webhooks and the event stream (eventMatches)", () => {
  const filter = (tags: string[], tagMatch: TagMatch = "all", over: Partial<EventFilter> = {}): EventFilter => ({ events: ["*"], queues: [], tags, tagMatch, ...over });
  const enqueued = (tags: string[], queue = "emails") => stored({ type: "job.enqueued", job: job("a", { tags, queue }), from: null, cause: null, at: T });

  it("matches as the job list does: all (the default) needs every tag, any needs one; no tags in the filter matches every event", () => {
    const e = enqueued(["a", "b"]);
    expect(eventMatches(filter(["a", "b"]), e, new Map())).toBe(true);
    expect(eventMatches(filter(["a", "c"]), e, new Map())).toBe(false);
    expect(eventMatches(filter(["a", "c"], "any"), e, new Map())).toBe(true);
    expect(eventMatches(filter(["c", "d"], "any"), e, new Map())).toBe(false);
    expect(eventMatches(filter([]), e, new Map())).toBe(true);
    expect(eventMatches(filter([]), enqueued([]), new Map())).toBe(true);
    // The same rule as the job list filter, case and all.
    for (const [has, want, match] of [[["a", "b"], ["a"], "all"], [["A"], ["a"], "any"], [[], ["a"], "any"]] as const) {
      expect(eventMatches(filter([...want], match), enqueued([...has]), new Map())).toBe(tagsMatch(has, want, match));
    }
  });

  it("a job without tags never matches a tag filter; nor does an event without a job (a queue paused)", () => {
    expect(eventMatches(filter(["a"], "any"), enqueued([]), new Map())).toBe(false);
    const paused = stored({ type: "queue.paused", queue: "emails", tenantId: DEFAULT_TENANT, at: T });
    expect(eventMatches(filter(["a"], "any"), paused, new Map())).toBe(false);
    expect(eventMatches(filter([], "all", { queues: ["emails"] }), paused, new Map())).toBe(true);
  });

  it("with a queue filter too: the event must pass both", () => {
    expect(eventMatches(filter(["a"], "all", { queues: ["emails"] }), enqueued(["a"]), new Map())).toBe(true);
    expect(eventMatches(filter(["a"], "all", { queues: ["sms"] }), enqueued(["a"]), new Map())).toBe(false);
    expect(eventMatches(filter(["b"], "all", { queues: ["emails"] }), enqueued(["a"]), new Map())).toBe(false);
  });

  it("schedule.fired matches on its job's tags", () => {
    const fired = stored({ type: "schedule.fired", scheduleId: "s", job: job("a", { tags: ["nightly"] }), at: T });
    expect(eventMatches(filter(["nightly"]), fired, new Map())).toBe(true);
    expect(eventMatches(filter(["daily"]), fired, new Map())).toBe(false);
  });

  it("the tags the event recorded decide, not the job's tags now: an event of the job from before a tag change keeps matching as it did", () => {
    const before = enqueued(["campaign:a"]);
    // The job's tags change afterwards: the events already written don't.
    const changed = stored({ type: "job.tags_changed", job: job("a", { tags: ["campaign:b"] }), from: "waiting", cause: null, added: ["campaign:b"], removed: ["campaign:a"], at: T + 1 });
    expect(eventMatches(filter(["campaign:a"]), before, new Map())).toBe(true);
    expect(eventMatches(filter(["campaign:b"]), before, new Map())).toBe(false);
    // The change itself is an event of the job with its new tags.
    expect(eventMatches(filter(["campaign:b"]), changed, new Map())).toBe(true);
    expect(eventMatches(filter(["campaign:a"]), changed, new Map())).toBe(false);
  });

  it("a flow verdict matches if one of the flow's jobs (as they are when it is read) is in the queues and has the tags", () => {
    const verdict = stored({ type: "flow.completed", outcome: { tenantId: DEFAULT_TENANT, flowId: "f", event: "flow.completed", reason: null, jobId: null, at: T, dispatchedAt: null }, at: T });
    const flows = new Map([["f", [job("a", { flowId: "f", queue: "emails", tags: ["x"] }), job("b", { flowId: "f", queue: "sms", tags: ["y"] })]]]);
    expect(eventMatches(filter(["x"]), verdict, flows)).toBe(true);
    expect(eventMatches(filter(["x", "y"]), verdict, flows)).toBe(false); // no one job has both
    expect(eventMatches(filter(["x", "y"], "any"), verdict, flows)).toBe(true);
    expect(eventMatches(filter(["x"], "all", { queues: ["emails"] }), verdict, flows)).toBe(true);
    expect(eventMatches(filter(["x"], "all", { queues: ["sms"] }), verdict, flows)).toBe(false); // the sms job hasn't x
    expect(eventMatches(filter(["z"]), verdict, flows)).toBe(false);
    expect(() => eventMatches(filter(["x"]), verdict, new Map())).toThrow(MissingFlow);
    expect(eventMatches(filter([]), verdict, new Map())).toBe(true);
  });

  it("checkTagFilter: the rules of a job list's tag filter", () => {
    expect(checkTagFilter(undefined, undefined)).toEqual({ tags: [], tagMatch: "all" });
    expect(checkTagFilter(["a", "b", "a"], "any")).toEqual({ tags: ["a", "b"], tagMatch: "any" });
    expect(() => checkTagFilter(["a", "b", "c", "d", "e", "f"], undefined)).toThrow(/at most 5 tags/);
    expect(() => checkTagFilter(["bad tag"], undefined)).toThrow(/invalid tag/);
    expect(() => checkTagFilter([""], undefined)).toThrow(/1-64 characters/);
    expect(() => checkTagFilter("a", undefined)).toThrow(/array of strings/);
    expect(() => checkTagFilter(["a"], "some")).toThrow(/tagMatch must be "all" or "any"/);
  });
});
