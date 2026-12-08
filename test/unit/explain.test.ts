// explainWait: the reasons for one job, from the facts Conveyor.explainJob reads. The backends'
// side (the facts themselves) is in the store contract's "explainJob" cases.
import { describe, expect, it } from "vitest";
import { explainWait, type WaitFacts } from "../../src/core/explain.js";
import type { GroupLimit, Job, QueueSettings } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { defaultQueue } from "../../src/storage/shared.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

function job(over: Partial<Job> = {}): Job {
  return {
    tenantId: DEFAULT_TENANT, id: "j", queue: "q", name: "n", payload: null, state: "waiting", priority: 0, attempts: 0, maxAttempts: 3,
    backoff: null, timeoutMs: 0, runAt: T, createdAt: T, updatedAt: T, startedAt: null, finishedAt: null, workerId: null, leaseToken: null,
    leaseExpiresAt: null, progress: 0, result: null, lastError: null, uniqueKey: null, concurrencyKey: null, scheduleId: null, flowId: null,
    flowKey: null, terminatedBy: null, traceparent: null, expiresAt: null, expireAfterMs: null, batchId: null, tags: [], ...over,
  }; // prettier-ignore
}

const facts = (over: Partial<WaitFacts> = {}): WaitFacts => ({
  job: job(),
  now: T,
  queue: undefined,
  queueActive: 0,
  group: null,
  unfinishedDependencies: [],
  ahead: { ahead: 0, capped: false },
  ...over,
});
const codes = (f: WaitFacts) => explainWait(f).reasons.map((r) => `${r.blocking ? "*" : "-"}${r.code}`);
const queue = (over: Partial<QueueSettings>): QueueSettings => ({ ...defaultQueue("q", T), ...over });
const limit = (n: number): GroupLimit => ({ tenantId: DEFAULT_TENANT, queue: "q", concurrencyKey: "k", limit: n, createdAt: T, updatedAt: T });

describe("explainWait", () => {
  it("a waiting job with nothing in its way: ready, then the note about workers; claimable", () => {
    const e = explainWait(facts());
    expect(e).toMatchObject({ jobId: "j", state: "waiting", queue: "q", concurrencyKey: null, claimable: true, checkedAt: T });
    expect(codes(facts())).toEqual(["-ready", "-workers"]);
  });

  it("the checks in the claim's order, each blocking; no ready or workers note while one blocks", () => {
    const f = facts({
      job: job({ concurrencyKey: "k" }),
      queue: queue({ paused: true, concurrency: 2, rateLimitMax: 5, rateLimitIntervalMs: 1000 }),
      queueActive: 2,
      group: { limit: limit(1), active: 3 },
      ahead: { ahead: 7, capped: false },
    });
    expect(codes(f)).toEqual(["*queue_paused", "*queue_full", "*group_full", "-jobs_ahead", "-rate_limit"]);
    expect(explainWait(f).claimable).toBe(false);
  });

  it("a group with room, or without a limit, isn't a reason; a limit lowered below the running jobs is", () => {
    expect(codes(facts({ job: job({ concurrencyKey: "k" }), group: { limit: limit(2), active: 1 } }))).toEqual(["-ready", "-workers"]);
    expect(codes(facts({ job: job({ concurrencyKey: "k" }), group: { limit: undefined, active: 50 } }))).toEqual(["-ready", "-workers"]);
    const e = explainWait(facts({ job: job({ concurrencyKey: "k" }), group: { limit: limit(1), active: 3 } }));
    expect(e.reasons[0]).toMatchObject({ code: "group_full", details: { concurrencyKey: "k", active: 3, limit: 1 } });
  });

  it("jobs ahead: a count, or 'at least' when capped; not blocking", () => {
    const one = explainWait(facts({ ahead: { ahead: 1, capped: false } }));
    expect(one.claimable).toBe(true);
    expect(one.reasons[0]!.message).toMatch(/^1 waiting job is ahead/);
    expect(explainWait(facts({ ahead: { ahead: 1000, capped: true } })).reasons[0]!.message).toMatch(/^At least 1000 waiting jobs are ahead/);
  });

  it("a waiting job not due yet is delayed (blocking)", () => {
    expect(codes(facts({ job: job({ runAt: T + 1000 }), ahead: null }))).toEqual(["*delayed"]);
  });

  it("delayed: scheduled, a retry's backoff (with the error), or due and waiting for promotion", () => {
    expect(codes(facts({ job: job({ state: "delayed", runAt: T + 1 }) }))).toEqual(["*delayed"]);
    const retry = explainWait(facts({ job: job({ state: "delayed", runAt: T + 1, attempts: 1, lastError: "boom" }) }));
    expect(retry.reasons).toMatchObject([{ code: "retry_backoff", blocking: true }]);
    expect(retry.reasons[0]!.message).toContain("attempt 1 of 3: boom");
    expect(codes(facts({ job: job({ state: "delayed", runAt: T - 1 }) }))).toEqual(["*promotion_due"]);
  });

  it("blocked: the unfinished dependencies (ten named, the rest counted); none left: the sweep settles it", () => {
    const deps = Array.from({ length: 12 }, (_, i) => ({ jobId: `d${i}`, onFailure: "fail" as const, state: "waiting" as const }));
    const e = explainWait(facts({ job: job({ state: "blocked" }), unfinishedDependencies: deps }));
    expect(e.reasons[0]!.message).toContain("12 are unfinished: d0 (waiting)");
    expect(e.reasons[0]!.message).toContain("d9 (waiting), ...");
    expect((e.reasons[0]!.details!.unfinished as unknown[]).length).toBe(12);
    expect(explainWait(facts({ job: job({ state: "blocked" }) })).reasons[0]!.message).toContain("reconcile sweep");
  });

  it("running, with its lease expired or not; finished, with how", () => {
    const running = job({ state: "active", workerId: "w", startedAt: T - 10, leaseExpiresAt: T + 10, attempts: 1 });
    expect(codes(facts({ job: running }))).toEqual(["*running"]);
    expect(codes(facts({ job: { ...running, leaseExpiresAt: T - 1 } }))).toEqual(["*running", "*lease_expired"]);
    expect(explainWait(facts({ job: job({ state: "dead", attempts: 3, lastError: "boom" }) })).reasons[0]!.message).toContain("failed 3 times and won't run again: boom");
    expect(explainWait(facts({ job: job({ state: "cancelled", terminatedBy: "p" }) })).reasons[0]!.message).toContain("dependency p didn't complete");
    for (const state of ["completed", "dead", "cancelled"] as const) {
      const e = explainWait(facts({ job: job({ state }) }));
      expect([e.claimable, e.reasons.map((r) => r.code)]).toEqual([false, ["finished"]]);
    }
  });
});
