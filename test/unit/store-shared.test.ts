// The logic every store backend shares (src/storage/shared.ts): decisions made inside a store's
// transactions, and the mapping of rows, which must accept what any driver returns.
import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { MAX_FILTER_TAGS, MAX_TAGS, type Job, type TagMatch } from "../../src/core/types.js";
import {
  checkFlow,
  checkJobFilter,
  checkStorable,
  tagArms,
  TAG_SLOTS,
  decideChild,
  decideFlowVerdict,
  decideRelease,
  errorText,
  toBreakerState,
  toJob,
  toQueue,
  toSchedule,
  toToken,
  toWebhook,
  type ParentState,
} from "../../src/storage/shared.js";
import { withoutNul } from "../../src/util/text.js";
import { makeJob } from "../integration/store-contract.js";

const parent = (over: Partial<ParentState>): ParentState => ({ id: "p", onFailure: "fail", state: "completed", lastError: null, ...over });

describe("decideChild", () => {
  it("releases a job with no dependencies left unsettled", () => {
    expect(decideChild([])).toEqual({ action: "release" });
    expect(decideChild([parent({}), parent({ id: "q", onFailure: "ignore", state: "dead" }), parent({ id: "r", onFailure: "continue", state: "cancelled" })])).toEqual({
      action: "release",
    });
  });

  it.each(["blocked", "delayed", "waiting", "active"] as const)("keeps a job blocked while a dependency is %s", (state) => {
    expect(decideChild([parent({}), parent({ id: "q", state })])).toEqual({ action: "stay" });
  });

  it.each<[string, Partial<ParentState>, string, string]>([
    ["a dead fail dependency, with its error", { state: "dead", lastError: "boom" }, "dependency p is dead: boom", "dead"],
    ["a dead fail dependency without an error", { state: "dead" }, "dependency p is dead", "dead"],
    ["a cancelled fail dependency", { state: "cancelled" }, "dependency p was cancelled", "cancelled"],
    ["a deleted dependency, whatever its policy", { state: null, onFailure: "ignore" }, "dependency p no longer exists", "deleted"],
  ])("cancels a job because of %s", (_label, over, error, dependencyState) => {
    const p = parent(over);
    expect(decideChild([p, parent({ id: "q", state: "active" })])).toEqual({
      action: "cancel",
      dependency: p,
      error,
      event: { previousState: "blocked", dependencyId: "p", dependencyState },
    });
  });

  it("names a deleted dependency before a failed one, and otherwise the first failed one", () => {
    const failed = [parent({ id: "a", state: "dead" }), parent({ id: "b", state: "cancelled" })];
    expect(decideChild([...failed, parent({ id: "c", state: null })])).toMatchObject({ dependency: { id: "c" } });
    expect(decideChild(failed)).toMatchObject({ dependency: { id: "a" } });
  });

  it("replaces NUL in the dependency's error (rows written before NUL was replaced)", () => {
    expect(decideChild([parent({ state: "dead", lastError: "a\0b" })])).toMatchObject({ error: "dependency p is dead: a\uFFFDb" });
  });
});

describe("decideRelease", () => {
  it.each<[string, [number, number, number], { state: string; runAt: number }]>([
    ["due when blocked: waiting, run_at moved to now", [100, 100, 150], { state: "waiting", runAt: 150 }],
    ["given a later run time, still ahead: delayed, keeping it", [200, 100, 150], { state: "delayed", runAt: 200 }],
    ["given a later run time, now past: waiting at now", [120, 100, 150], { state: "waiting", runAt: 150 }],
    // The releasing clock reads earlier than the one that created the job.
    ["due when blocked, releasing clock behind: waiting, keeping run_at", [100, 100, 98], { state: "waiting", runAt: 100 }],
    ["retried (run_at = blocked since), releasing clock behind", [100, 100, 99], { state: "waiting", runAt: 100 }],
  ])("%s", (_label, [runAt, blockedSince, now], expected) => {
    expect(decideRelease(runAt, blockedSince, now)).toEqual(expected);
  });
});

describe("decideFlowVerdict", () => {
  it("fails on a dead job before a cancelled one, completes when every job has, and otherwise waits", () => {
    expect(decideFlowVerdict({ deadId: "d", cancelledId: "c", notCompleted: 2 })).toEqual({ event: "flow.failed", reason: "dead", jobId: "d" });
    expect(decideFlowVerdict({ deadId: null, cancelledId: "c", notCompleted: 1 })).toEqual({ event: "flow.failed", reason: "cancelled", jobId: "c" });
    expect(decideFlowVerdict({ deadId: null, cancelledId: null, notCompleted: 0 })).toEqual({ event: "flow.completed", reason: null, jobId: null });
    expect(decideFlowVerdict({ deadId: null, cancelledId: null, notCompleted: 1 })).toBeUndefined();
  });
});

describe("checkFlow", () => {
  const jobs = (...keys: (string | null)[]) => keys.map((flowKey) => makeJob({ flowId: "f", flowKey }));
  const edge = (child: Job, parentId: string) => ({ childId: child.id, parentId, onFailure: "fail" as const });

  it("accepts a flow in dependency order, with edges to jobs outside it", () => {
    const [a, b] = jobs("a", "b");
    expect(() => checkFlow({ id: "f", jobs: [a!, b!], dependencies: [edge(b!, a!.id), edge(a!, "outside")], events: [] })).not.toThrow();
  });

  it.each<[string, () => Parameters<typeof checkFlow>[0], string]>([
    ["a job of another flow", () => ({ id: "f", jobs: [{ ...jobs("a")[0]!, flowId: "g" }], dependencies: [], events: [] }), "does not belong to flow f"],
    ["a missing key", () => ({ id: "f", jobs: jobs(null), dependencies: [], events: [] }), "flow keys must be present and unique (null)"],
    ["a repeated key", () => ({ id: "f", jobs: jobs("a", "a"), dependencies: [], events: [] }), "flow keys must be present and unique (a)"],
    ["an edge from outside the flow", () => ({ id: "f", jobs: jobs("a"), dependencies: [{ childId: "x", parentId: "y", onFailure: "fail" }], events: [] }), "dependency of x, which is not in flow f"],
    [
      "an edge to a later job",
      () => {
        const [a, b] = jobs("a", "b");
        return { id: "f", jobs: [a!, b!], dependencies: [edge(a!, b!.id)], events: [] };
      },
      "not in dependency order",
    ],
    [
      "an edge to itself",
      () => {
        const [a] = jobs("a");
        return { id: "f", jobs: [a!], dependencies: [edge(a!, a!.id)], events: [] };
      },
      "not in dependency order",
    ],
  ])("rejects %s with a ValidationError", (_label, flow, message) => {
    expect(() => checkFlow(flow())).toThrow(ValidationError);
    expect(() => checkFlow(flow())).toThrow(message);
  });
});

describe("NUL", () => {
  it("withoutNul / errorText replace every NUL with U+FFFD and leave other text alone", () => {
    expect(withoutNul("a\0b\0")).toBe("a\uFFFDb\uFFFD");
    expect(errorText("plain é \u0001")).toBe("plain é \u0001");
  });

  it("checkStorable refuses only a NUL in the unique key or the concurrency key", () => {
    expect(() => checkStorable(makeJob({ uniqueKey: "k\0" }))).toThrow(ValidationError);
    expect(() => checkStorable(makeJob({ concurrencyKey: "k\0" }))).toThrow(/concurrencyKey must not contain NUL characters$/);
    expect(() => checkStorable(makeJob({ uniqueKey: "k", payload: "\0" }))).not.toThrow();
    expect(() => checkStorable(makeJob())).not.toThrow();
  });
});

describe("row mappers", () => {
  // What a driver returns for integers varies: SQLite numbers, PostgreSQL int8 as strings (pg)
  // or bigints. Booleans are 1/0 in SQLite and true/false in PostgreSQL.
  it.each<[string, unknown, unknown]>([
    ["numbers and 1/0", 5, 1],
    ["strings and true/false", "5", true],
    ["bigints", 5n, true],
  ])("reads integers and booleans given as %s", (_label, five, yes) => {
    const q = toQueue({ name: "q", paused: yes, concurrency: five, rate_limit_max: five, rate_limit_interval_ms: five, default_max_attempts: five, default_expire_after_ms: five, created_at: five, updated_at: five });
    // No breaker: its columns are NULL (or, in a row from before them, absent).
    expect(q).toEqual({ name: "q", paused: true, concurrency: 5, rateLimitMax: 5, rateLimitIntervalMs: 5, defaultMaxAttempts: 5, hours: null, defaultExpireAfterMs: 5, breaker: null, createdAt: 5, updatedAt: 5 });
    expect(toQueue({ ...q, paused: yes === 1 ? 0 : false }).paused).toBe(false);
    const breakerColumns = { breaker_failure_rate: 0.5, breaker_min_calls: five, breaker_window_ms: five, breaker_cooldown_ms: five, breaker_max_cooldown_ms: five, breaker_probes: five };
    expect(toQueue({ name: "q", paused: yes, ...breakerColumns }).breaker).toEqual({ failureRate: 0.5, minCalls: 5, windowMs: 5, cooldownMs: 5, maxCooldownMs: 5, probes: 5 });
    expect(toQueue({ name: "q", ...breakerColumns, breaker_failure_rate: null }).breaker).toBeNull();
    const state = { queue: "q", state: "open", since: five, open_until: five, cooldown_ms: null, window_start: five, calls: five, failures: five, prev_calls: five, prev_failures: five, probe_successes: five, updated_at: five };
    expect(toBreakerState(state)).toEqual({ queue: "q", state: "open", since: 5, openUntil: 5, cooldownMs: null, windowStart: 5, calls: 5, failures: 5, prevCalls: 5, prevFailures: 5, probeSuccesses: 5, updatedAt: 5 });
    expect(toWebhook({ id: "w", url: "u", secret: "s", events: "[]", queues: "[]", enabled: yes, created_at: five, tenant_id: "default" }).enabled).toBe(true);
  });

  it("round-trips a job row, falling back on unparseable JSON and keeping nulls", () => {
    const job = makeJob({ payload: { a: 1 }, result: [1], backoff: { type: "fixed", delayMs: 5 }, startedAt: null });
    const row = {
      ...Object.fromEntries(Object.entries(job).map(([k, v]) => [k.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`), v])),
      payload: JSON.stringify(job.payload),
      result: JSON.stringify(job.result),
      backoff: JSON.stringify(job.backoff),
    };
    expect(toJob(row)).toEqual(job);
    expect(toJob({ ...row, payload: "{oops", result: "nope", backoff: "[" })).toMatchObject({ payload: null, result: null, backoff: null });
  });

  it("refuses a job row without the concurrency_key column rather than reading it as no key", () => {
    const job = makeJob({ concurrencyKey: "k" });
    const row = Object.fromEntries(Object.entries(job).map(([k, v]) => [k.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`), v]));
    expect(toJob({ ...row, payload: "null", concurrency_key: null }).concurrencyKey).toBeNull();
    const { concurrency_key: _key, ...without } = row;
    expect(() => toJob({ ...without, payload: "null" })).toThrow("job row has no concurrency_key column");
  });

  it("maps schedules and tokens with their JSON and nullable columns", () => {
    expect(
      toSchedule({ id: "s", name: "n", queue: "q", job_name: "j", payload: "null", cron: "* * * * *", timezone: "UTC", enabled: 0, overlap: "skip", next_run_at: "7", last_run_at: null, last_job_id: null, created_at: 1, updated_at: 2, tenant_id: "default" }),
    ).toMatchObject({ enabled: false, nextRunAt: 7, lastRunAt: null, lastJobId: null, payload: null });
    expect(toToken({ id: "t", name: "n", hash: "h", scopes: '["admin"]', created_at: 1, last_used_at: "9", revoked_at: null, tenant_id: "default" })).toEqual({
      tenantId: "default",
      id: "t",
      name: "n",
      hash: "h",
      scopes: ["admin"],
      createdAt: 1,
      lastUsedAt: 9,
      revokedAt: null,
      expiresAt: null,
      replacedBy: null,
    });
    expect(toToken({ id: "t", name: "n", hash: "h", scopes: "[]", created_at: 1, last_used_at: null, revoked_at: null, expires_at: "50", replaced_by: "t2", tenant_id: "default" })).toMatchObject({
      expiresAt: 50,
      replacedBy: "t2",
    });
  });

  it("refuses a tenant-scoped row without its tenant, instead of inventing one", () => {
    const row = { id: "t", name: "n", hash: "h", scopes: "[]", created_at: 1, last_used_at: null, revoked_at: null };
    expect(() => toToken(row)).toThrow("row has no tenant_id");
    expect(() => toToken({ ...row, tenant_id: null })).toThrow("row has no tenant_id");
    expect(() => toToken({ ...row, tenant_id: "" })).toThrow("row has no tenant_id");
  });
});

describe("tagArms", () => {
  /** Every ordering of every subset of `pool` with at most `max` tags (a job's tags, as stored). */
  function tagLists(pool: string[], max: number): string[][] {
    const out: string[][] = [[]];
    const grow = (list: string[]) => {
      if (list.length === max) return;
      for (const t of pool) {
        if (list.includes(t)) continue;
        out.push([...list, t]);
        grow([...list, t]);
      }
    };
    grow([]);
    return out;
  }
  /** How many arms read a job with these tags (its k-th tag in slot k). */
  const hits = (jobTags: string[], filter: string[], match: TagMatch) =>
    tagArms(filter, match).filter((a) => jobTags[a.slot] === a.tag && a.has.every((t) => jobTags.includes(t)) && !a.lacks.some((t) => jobTags.includes(t))).length;

  it("has one slot per tag a job can have", () => {
    expect(TAG_SLOTS).toBe(MAX_TAGS);
    expect(tagArms(["a"], "all").map((a) => a.slot)).toEqual(Array.from({ length: MAX_TAGS }, (_, k) => k));
  });

  it.each<TagMatch>(["all", "any"])("%s: every job that matches is read by exactly one arm, and no other job by any", (match) => {
    const pool = ["a", "b", "c", "d"];
    for (const filter of tagLists(["a", "b", "c"], 3).filter((f) => f.length > 0)) {
      for (const tags of tagLists(pool, 4)) {
        const matches = match === "all" ? filter.every((t) => tags.includes(t)) : filter.some((t) => tags.includes(t));
        expect(hits(tags, filter, match), `${JSON.stringify(tags)} against ${match} ${JSON.stringify(filter)}`).toBe(matches ? 1 : 0);
      }
    }
  });

  it("finds a tag in the last slot", () => {
    const tags = Array.from({ length: MAX_TAGS }, (_, i) => `t${i}`);
    expect(hits(tags, [`t${MAX_TAGS - 1}`], "all")).toBe(1);
    expect(hits(tags, ["x", `t${MAX_TAGS - 1}`], "any")).toBe(1);
  });

  it("has arms only for a tag filter: (slots) for all, (tags x slots) for any", () => {
    expect(tagArms([], "all")).toEqual([]);
    expect(tagArms([], "any")).toEqual([]);
    const most = Array.from({ length: MAX_FILTER_TAGS }, (_, i) => `t${i}`);
    expect(tagArms(most, "all")).toHaveLength(TAG_SLOTS);
    expect(tagArms(most, "any")).toHaveLength(TAG_SLOTS * MAX_FILTER_TAGS);
  });
});

describe("checkJobFilter", () => {
  it("defaults: no tags, all, 50 a page; tags without repeats; the page size in 1..500", () => {
    expect(checkJobFilter({})).toMatchObject({ tags: [], tagMatch: "all", limit: 50 });
    expect(checkJobFilter({ tags: ["b", "a", "b"], tagMatch: "any", limit: 0 })).toMatchObject({ tags: ["b", "a"], tagMatch: "any", limit: 1 });
    expect(checkJobFilter({ limit: 10_000, createdFrom: 0, createdBefore: 1 })).toMatchObject({ limit: 500, createdFrom: 0, createdBefore: 1 });
  });

  it.each<[string, Record<string, unknown>, string]>([
    ["tags that aren't an array", { tags: "a" }, "tags must be an array of strings"],
    ["an invalid tag", { tags: ["a b"] }, 'invalid tag "a b"'],
    ["too many tags", { tags: ["a", "b", "c", "d", "e", "f"] }, `a tag filter can name at most ${MAX_FILTER_TAGS} tags`],
    ["an unknown match", { tags: ["a"], tagMatch: "some" }, 'tagMatch must be "all" or "any"'],
    ["a fractional time", { createdFrom: 1.5 }, "createdFrom must be a whole number of milliseconds since the epoch"],
    ["a negative time", { createdBefore: -1 }, "createdBefore must be a whole number of milliseconds since the epoch"],
    ["a time as a string", { createdFrom: "2026-01-01" }, "createdFrom must be a whole number"],
    ["an empty range", { createdFrom: 5, createdBefore: 5 }, "createdFrom must be before createdBefore"],
  ])("refuses %s", (_label, filter, message) => {
    expect(() => checkJobFilter(filter)).toThrow(ValidationError);
    expect(() => checkJobFilter(filter)).toThrow(message);
  });
});
