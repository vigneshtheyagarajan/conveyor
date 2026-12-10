// batchMovesFor and nextBatchState (shared.ts): what every transition does to its jobs' batches'
// counts, and the state a batch moves to. Pure: the stores apply them inside their transactions
// (see batch-contract.ts for that, on every backend).
import { describe, expect, it } from "vitest";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { BatchState, Job, JobState } from "../../src/core/types.js";
import { ConflictError } from "../../src/core/errors.js";
import { batchJobRefused, batchMovesFor, nextBatchState, type Transition } from "../../src/storage/shared.js";
import { emptyCounts } from "../../src/storage/store.js";
import { makeJob, T } from "../integration/store-contract.js";

const inBatch = (batchId: string | null, state: JobState, over: Partial<Job> = {}) => makeJob({ batchId, state, ...over });
const counts = (c: Partial<Record<JobState, number>>) => ({ ...emptyCounts(), ...c });
/** The moves as [tenant, batch, the non-zero deltas, at]. */
const moves = (t: Transition) => batchMovesFor(t).map((m) => [m.tenantId, m.batchId, Object.fromEntries(Object.entries(m.delta).filter(([, n]) => n !== 0)), m.at]);

describe("batchMovesFor", () => {
  it("an insert adds each job where it starts, then moves those settled at once; jobs of no batch move nothing", () => {
    const a = inBatch("b", "waiting", { createdAt: T });
    const kid = inBatch("b", "blocked", { createdAt: T + 1 });
    const loose = inBatch(null, "waiting");
    expect(moves({ kind: "insert", inserted: [a, kid, loose], settled: [{ job: { ...kid, state: "waiting", updatedAt: T + 2 }, from: "blocked", cause: null }] })).toEqual([
      [DEFAULT_TENANT, "b", { waiting: 2 }, T + 2],
    ]);
    expect(moves({ kind: "insert", inserted: [loose], settled: [] })).toEqual([]);
  });

  it("each kind of transition moves its job from the state it left, and its dependents", () => {
    const at = T + 5;
    const j = (state: JobState) => inBatch("b", state);
    const cases: [Transition, Record<string, number>][] = [
      [{ kind: "claim", job: j("active"), workerId: "w", at }, { waiting: -1, active: 1 }],
      [{ kind: "complete", job: j("completed"), from: "active", dependents: [{ job: inBatch("c", "waiting"), from: "blocked", cause: "x" }], flowOutcomes: [], at }, { active: -1, completed: 1 }],
      [{ kind: "retry-scheduled", job: j("delayed"), error: "e", delayMs: 5, at }, { active: -1, delayed: 1 }],
      [{ kind: "dead", job: j("dead"), from: "active", dependents: [], flowOutcomes: [], error: "e", at }, { active: -1, dead: 1 }],
      [{ kind: "reaped", job: j("delayed"), from: "active", dependents: [], flowOutcomes: [], error: "e", delayMs: 5, at }, { active: -1, delayed: 1 }],
      [{ kind: "cancel", job: j("cancelled"), from: "blocked", dependents: [], flowOutcomes: [], at }, { blocked: -1, cancelled: 1 }],
      [{ kind: "retry", job: j("waiting"), from: "dead", dependents: [], flowOutcomes: [], at }, { dead: -1, waiting: 1 }],
      [{ kind: "release", job: j("waiting"), workerId: "w", at }, { active: -1, waiting: 1 }],
      [{ kind: "promote", jobs: [j("waiting"), j("waiting")], at }, { delayed: -2, waiting: 2 }],
      [{ kind: "reconcile", jobs: [{ job: j("cancelled"), from: "blocked", cause: null }], flowOutcomes: [], at }, { blocked: -1, cancelled: 1 }],
      [{ kind: "cancel-flow", jobs: [], dependents: [{ job: j("cancelled"), from: "blocked", cause: "f" }], flowOutcomes: [], at }, { blocked: -1, cancelled: 1 }],
      [{ kind: "schedule-fire", scheduleId: "s", job: j("waiting"), at }, { waiting: 1 }],
    ];
    for (const [t, delta] of cases) expect(batchMovesFor(t).find((m) => m.batchId === "b")?.delta, t.kind).toEqual(counts(delta));
    // A whole-batch cancel: each job from where it was, and dependents elsewhere; a whole-batch retry: each job and what it brought back.
    const b0 = { tenantId: DEFAULT_TENANT, id: "b", name: "n", metadata: null, state: "running" as const, callback: null, counts: counts({}), total: 0, createdAt: T, updatedAt: T, closedAt: T, finishedAt: null, cancelledAt: T };
    expect(
      moves({ kind: "cancel-batch", batch: b0, jobs: [{ job: j("cancelled"), from: "active", cause: null }, { job: j("cancelled"), from: "waiting", cause: null }], dependents: [{ job: inBatch("c", "cancelled"), from: "blocked", cause: "x" }], flowOutcomes: [], at }),
    ).toEqual([
      [DEFAULT_TENANT, "b", { active: -1, waiting: -1, cancelled: 2 }, at],
      [DEFAULT_TENANT, "c", { blocked: -1, cancelled: 1 }, at],
    ]);
    expect(moves({ kind: "retry-batch", batch: b0, retried: [{ job: j("waiting"), from: "dead", dependents: [{ job: j("blocked"), from: "cancelled", cause: "p" }] }, { job: j("waiting"), from: "cancelled", dependents: [] }], at })).toEqual([
      [DEFAULT_TENANT, "b", { dead: -1, cancelled: -2, waiting: 2, blocked: 1 }, at],
    ]);
    // A dependent in another batch moves there.
    expect(moves(cases[1]![0])).toEqual([
      [DEFAULT_TENANT, "b", { active: -1, completed: 1 }, at],
      [DEFAULT_TENANT, "c", { blocked: -1, waiting: 1 }, at],
    ]);
    expect(moves({ kind: "batch-closed", batch: { tenantId: DEFAULT_TENANT, id: "b", name: "n", metadata: null, state: "running", callback: null, counts: counts({}), total: 0, createdAt: T, updatedAt: T, closedAt: T, finishedAt: null, cancelledAt: null }, at: T })).toEqual([]);
    expect(moves({ kind: "queue-update", tenantId: DEFAULT_TENANT, before: undefined, after: { name: "q", paused: true, concurrency: 0, rateLimitMax: 0, rateLimitIntervalMs: 0, defaultMaxAttempts: 3, hours: null, breaker: null, createdAt: T, updatedAt: T }, patch: { paused: true }, at: T })).toEqual([]);
  });

  it("a chain of steps of one job sums up: revived (cancelled -> blocked), then cancelled again, nets out but is still listed", () => {
    const kid = inBatch("b", "blocked");
    const t: Transition = {
      kind: "retry",
      job: inBatch("p", "waiting"),
      from: "dead",
      dependents: [
        { job: kid, from: "cancelled", cause: "p" },
        { job: { ...kid, state: "cancelled" }, from: "blocked", cause: "other" },
      ],
      flowOutcomes: [],
      at: T,
    };
    expect(moves(t)).toEqual([
      [DEFAULT_TENANT, "b", {}, T],
      [DEFAULT_TENANT, "p", { dead: -1, waiting: 1 }, T],
    ]);
  });

  it("one move per batch, in (tenant, batch) order: the order stores lock them in", () => {
    const acme = tenantId("acme");
    const t: Transition = { kind: "promote", jobs: [inBatch("z", "waiting"), inBatch("a", "waiting", { tenantId: acme }), inBatch("a", "waiting"), inBatch("z", "waiting")], at: T };
    expect(batchMovesFor(t).map((m) => [m.tenantId, m.batchId, m.delta.waiting])).toEqual([
      [acme, "a", 1],
      [DEFAULT_TENANT, "a", 1],
      [DEFAULT_TENANT, "z", 2],
    ]);
  });
});

describe("nextBatchState", () => {
  it("a closed batch finishes once nothing is unfinished: failed if a job is dead, cancelled if one is cancelled, otherwise completed", () => {
    expect(nextBatchState("running", counts({ completed: 3 }))).toBe("completed");
    expect(nextBatchState("running", counts({}))).toBe("completed");
    expect(nextBatchState("running", counts({ completed: 1, dead: 1, cancelled: 1 }))).toBe("failed");
    expect(nextBatchState("running", counts({ completed: 1, cancelled: 1 }))).toBe("cancelled");
    for (const unfinished of ["blocked", "delayed", "waiting", "active"] as const) expect(nextBatchState("running", counts({ completed: 1, [unfinished]: 1 }))).toBeUndefined();
  });

  it("a batch cancelled as a whole finishes cancelled, whatever its jobs did, a dead one included; only once none is unfinished", () => {
    expect(nextBatchState("running", counts({ completed: 2 }), true)).toBe("cancelled");
    expect(nextBatchState("running", counts({ completed: 1, dead: 1, cancelled: 3 }), true)).toBe("cancelled");
    expect(nextBatchState("running", counts({}), true)).toBe("cancelled");
    expect(nextBatchState("running", counts({ cancelled: 1, active: 1 }), true)).toBeUndefined();
    // Without the cancel, a dead job makes it failed.
    expect(nextBatchState("running", counts({ completed: 1, dead: 1, cancelled: 3 }), false)).toBe("failed");
    // A retried job of a cancelled batch makes it run again.
    expect(nextBatchState("cancelled", counts({ cancelled: 1, waiting: 1 }), true)).toBe("running");
  });

  it("an open batch never finishes; a finished one runs again when a job is unfinished again, and otherwise stays", () => {
    expect(nextBatchState("open", counts({ completed: 2 }))).toBeUndefined();
    expect(nextBatchState("open", counts({}))).toBeUndefined();
    for (const finished of ["completed", "failed", "cancelled"] as BatchState[]) {
      expect(nextBatchState(finished, counts({ completed: 1, waiting: 1 }))).toBe("running");
      expect(nextBatchState(finished, counts({ completed: 1, dead: 1 }))).toBeUndefined();
    }
  });
});

describe("batchJobRefused", () => {
  it("names the job that refused, as a ConflictError", () => {
    const err = batchJobRefused("cancelled", "b1", "j2", new Error("forced failure"));
    expect(err).toBeInstanceOf(ConflictError);
    expect(err.message).toBe("job j2 of batch b1 refused to be cancelled (forced failure); nothing was changed");
    expect(batchJobRefused("retried", "b1", "j3", "not an Error").message).toBe("job j3 of batch b1 refused to be retried (not an Error); nothing was changed");
  });

  it("passes a PostgreSQL serialization failure or deadlock through unchanged, so that the transaction is run again", () => {
    for (const code of ["40001", "40P01"]) {
      const pgError = Object.assign(new Error("could not serialize access"), { code });
      expect(batchJobRefused("retried", "b1", "j2", pgError)).toBe(pgError);
    }
  });
});
