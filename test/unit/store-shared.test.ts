// The logic every store backend shares (src/storage/shared.ts): decisions made inside a store's
// transactions, and the mapping of rows, which must accept what any driver returns.
import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import type { Job } from "../../src/core/types.js";
import {
  checkFlow,
  checkStorable,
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

  it("checkStorable refuses only a NUL in the unique key", () => {
    expect(() => checkStorable(makeJob({ uniqueKey: "k\0" }))).toThrow(ValidationError);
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
    const q = toQueue({ name: "q", paused: yes, concurrency: five, rate_limit_max: five, rate_limit_interval_ms: five, default_max_attempts: five, created_at: five, updated_at: five });
    // No breaker: its columns are NULL (or, in a row from before them, absent).
    expect(q).toEqual({ name: "q", paused: true, concurrency: 5, rateLimitMax: 5, rateLimitIntervalMs: 5, defaultMaxAttempts: 5, breaker: null, createdAt: 5, updatedAt: 5 });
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
