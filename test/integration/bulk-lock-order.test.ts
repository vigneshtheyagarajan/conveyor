// The lock order of bulk actions, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL;
// scripts/pg-dev.sh starts one): a batch and the workers finishing jobs around it, and two batches
// whose jobs overlap (the same jobs, jobs depending on each other's, jobs of the same flows, jobs
// with the same unique keys), must never deadlock. PostgreSQL would detect a deadlock after
// deadlock_timeout (1 s), abort one side, and the store would run it again, so every test also
// checks the outcome; but it counts the transactions aborted as deadlocks (SQLSTATE 40P01), and
// there must be none. See docs/tags.md, "Bulk actions".
import { describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import type { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { active, bulkRaceHarness, conveyorOf, dead, expectConsistent, overlapping, T, timed, view } from "./bulk-race-harness.js";
import { makeJob } from "./store-contract.js";

// (CONVEYOR_RACE_ROUNDS: the only rounds setting the tests see, test/setup-env.ts.)
const DEADLOCK_ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 60);

describe.runIf(TEST_DATABASE_URL)(`bulk actions: lock order, no deadlock (${DEADLOCK_ROUNDS} rounds each)`, () => {
  const h = bulkRaceHarness("bulk lock order");
  const { processes, insert, history, report, deadlocks } = h;
  const dependent = (parent: Job, over: Partial<Job> = {}) => ({ job: makeJob({ state: "blocked", ...over }), edge: { parentId: parent.id, onFailure: "fail" as const } });
  /** Insert `parent` and, after it, jobs depending on it. */
  async function withDependents(s: PostgresStore, parent: Job, kids: { job: Job; edge: { parentId: string; onFailure: "fail" } }[]) {
    await insert(s, [parent]);
    for (const k of kids) await view(s).insertJobs([k.job], [], [{ childId: k.job.id, ...k.edge }]);
  }

  it(`two retry batches over dead jobs and the dependents their death cancelled, at once (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, a, b] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const tag = `d${round}`;
      // Chains parent -> child -> grandchild, every one matching; then each parent dies (cancelling the rest).
      const parents: Job[] = [];
      for (let c = 0; c < 3; c++) {
        const p = active({ tags: [tag] });
        const kid = dependent(p, { tags: [tag] });
        await withDependents(setup!, p, [kid]);
        const grandkid = makeJob({ state: "blocked", tags: [tag] });
        await view(setup!).insertJobs([grandkid], [], [{ childId: grandkid.id, parentId: kid.job.id, onFailure: "fail" }]);
        parents.push(p);
      }
      for (const p of parents) await view(setup!).markDead(p.id, p.leaseToken!, "boom", T + 1);
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk("retry", { tags: [tag] })), timed(() => conveyorOf(b!).bulk("retry", { tags: [tag] }))]);
      if (overlapping(calls)) overlapped++;
      const jobs = (await view(setup!).listJobs({ tags: [tag], limit: 500 })).items;
      // None left dead or cancelled: the parents waiting, their dependents blocked behind them.
      expect({ round, states: jobs.map((j) => j.state).sort() }).toEqual({ round, states: [...Array(6).fill("blocked"), ...Array(3).fill("waiting")] });
      // Each job brought back once: a dead parent by one of the batches, its dependents with it.
      for (const j of jobs) expect({ round, h: (await history(setup!, j.id)).filter((t) => t === "retried") }).toEqual({ round, h: ["retried"] });
    }
    report.push(`retry batches over dependents overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`two cancel batches whose jobs depend on each other's (A <- C, D <- B; one takes A and B, the other C and D), at once (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, a, b] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const [one, two] = [`one-${round}`, `two-${round}`];
      // Made in this order, so the ids are A < D < C < B.
      const A = makeJob({ tags: [one] });
      const D = makeJob({ tags: [two] });
      await insert(setup!, [A, D]);
      const C = makeJob({ state: "blocked", tags: [two] });
      await view(setup!).insertJobs([C], [], [{ childId: C.id, parentId: A.id, onFailure: "fail" }]);
      const B = makeJob({ state: "blocked", tags: [one] });
      await view(setup!).insertJobs([B], [], [{ childId: B.id, parentId: D.id, onFailure: "fail" }]);
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk("cancel", { tags: [one] })), timed(() => conveyorOf(b!).bulk("cancel", { tags: [two] }))]);
      if (overlapping(calls)) overlapped++;
      const states = await Promise.all([A, B, C, D].map(async (j) => (await view(setup!).getJob(j.id))!.state));
      expect({ round, states }).toEqual({ round, states: ["cancelled", "cancelled", "cancelled", "cancelled"] });
      // Each cancelled once: by its batch, or as the other's dependent.
      for (const j of [A, B, C, D]) expect({ round, h: await history(setup!, j.id) }).toEqual({ round, h: ["cancelled"] });
      const [r1, r2] = [calls[0].value, calls[1].value];
      expect(r1.changed + r1.dependents + r2.changed + r2.dependents, `round ${round}`).toBe(4);
    }
    report.push(`crossed cancel batches overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`a cancel batch over jobs with dependents, while the same jobs are cancelled one by one (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, bulk, other] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const tag = `p${round}`;
      // Parents in the batch, each with a blocked dependent that isn't (made after it: a greater id).
      // A single cancel locks the parent, then its dependent; the batch must lock them in that order too.
      const parents: Job[] = [];
      const kids: Job[] = [];
      for (let i = 0; i < 4; i++) {
        const p = makeJob({ tags: [tag] });
        const kid = dependent(p);
        await withDependents(setup!, p, [kid]);
        parents.push(p);
        kids.push(kid.job);
      }
      const calls = await Promise.all([
        timed(() => conveyorOf(bulk!).bulk("cancel", { tags: [tag] })),
        timed(() => Promise.all(parents.map((p) => view(other!).cancelJob(p.id, T + 3)))),
      ]);
      if (overlapping(calls)) overlapped++;
      // Each parent cancelled once (by one of them), and its dependent with it, once.
      for (const j of [...parents, ...kids]) {
        expect({ round, id: j.id, h: await history(setup!, j.id) }).toEqual({ round, id: j.id, h: ["cancelled"] });
        expectConsistent((await view(setup!).getJob(j.id))!, round);
      }
      const singles = calls[1].value.filter(Boolean).length;
      expect({ round, total: calls[0].value.changed + singles, dependents: calls[0].value.dependents }).toEqual({ round, total: 4, dependents: calls[0].value.changed });
    }
    report.push(`cancel batch vs single cancels of parents overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`a cancel batch while workers finish jobs around it: the batch's dependencies, its jobs' flows, jobs depending on it (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, bulk, w1, w2] = await processes(4);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const tag = `w${round}`;
      // A running dependency whose dependents are in the batch; a flow whose other job a worker completes; a running job in the batch.
      const dep = active();
      const kids = [dependent(dep, { tags: [tag] }), dependent(dep, { tags: [tag] })];
      await withDependents(setup!, dep, kids);
      const flowId = `f-${round}`;
      const inFlow = active({ flowId, flowKey: "a" });
      const flowMate = makeJob({ flowId, flowKey: "b", tags: [tag] });
      await view(setup!).insertFlow({ id: flowId, jobs: [inFlow, flowMate], dependencies: [], events: [] });
      const running = active({ tags: [tag] });
      await insert(setup!, [running]);
      const calls = await Promise.all([
        timed(() => conveyorOf(bulk!).bulk("cancel", { tags: [tag] })),
        timed(() => (round % 2 ? view(w1!).completeJob(dep.id, dep.leaseToken!, null, T + 3) : view(w1!).markDead(dep.id, dep.leaseToken!, "x", T + 3))),
        timed(() => view(w2!).completeJob(inFlow.id, inFlow.leaseToken!, null, T + 3)),
        timed(() => view(w2!).completeJob(running.id, running.leaseToken!, null, T + 3)),
      ]);
      if (overlapping(calls.slice(0, 2))) overlapped++;
      // Each of the batch's jobs ended at most once (a dependent its dependency released first is
      // left alone, changed), and in a state one action could leave it in.
      for (const j of [...kids.map((k) => k.job), flowMate, running]) {
        const ended = (await history(setup!, j.id)).filter((t) => t === "cancelled" || t === "completed");
        expect({ round, id: j.id, ended: ended.length <= 1 }).toEqual({ round, id: j.id, ended: true });
        expectConsistent((await view(setup!).getJob(j.id))!, round);
      }
      expect((await view(setup!).getJob(running.id))!.state, `round ${round}`).toMatch(/^(cancelled|completed)$/);
      expect(await view(setup!).getFlowOutcome(flowId), `round ${round}`).toBeDefined();
    }
    report.push(`cancel batch vs workers overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`two cancel batches over jobs of the same flows, reached in opposite orders (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, a, b] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const [one, two] = [`one-${round}`, `two-${round}`];
      // Flows F and G each have a job for each batch: the first batch's newest job is in G, the second's in F.
      const [F, G] = [`F-${round}`, `G-${round}`];
      const f1 = makeJob({ flowId: F, flowKey: "a", tags: [one] });
      const g2 = makeJob({ flowId: G, flowKey: "a", tags: [two] });
      const f2 = makeJob({ flowId: F, flowKey: "b", tags: [two] });
      const g1 = makeJob({ flowId: G, flowKey: "b", tags: [one] });
      await view(setup!).insertFlow({ id: F, jobs: [f1, f2], dependencies: [], events: [] });
      await view(setup!).insertFlow({ id: G, jobs: [g2, g1], dependencies: [], events: [] });
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk("cancel", { tags: [one] })), timed(() => conveyorOf(b!).bulk("cancel", { tags: [two] }))]);
      if (overlapping(calls)) overlapped++;
      expect({ round, changed: calls.map((c) => c.value.changed) }).toEqual({ round, changed: [2, 2] });
      for (const flow of [F, G]) expect(await view(setup!).getFlowOutcome(flow), `round ${round}`).toMatchObject({ event: "flow.failed" });
    }
    report.push(`cancel batches over shared flows overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`two retry batches over dead jobs holding the same unique keys, reached in opposite orders (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, a, b] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const [one, two] = [`one-${round}`, `two-${round}`];
      const [k, l] = [`k-${round}`, `l-${round}`];
      // Made in this order: the first batch meets key l, then k (newest first); the second k, then l.
      const jobs = await insert(setup!, [dead({ uniqueKey: k, tags: [one] }), dead({ uniqueKey: l, tags: [two] }), dead({ uniqueKey: k, tags: [two] }), dead({ uniqueKey: l, tags: [one] })]);
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk("retry", { tags: [one] })), timed(() => conveyorOf(b!).bulk("retry", { tags: [two] }))]);
      if (overlapping(calls)) overlapped++;
      // One job retried per key; the other refused (the key is held).
      const [r1, r2] = [calls[0].value, calls[1].value];
      expect({ round, changed: r1.changed + r2.changed, refused: r1.skipped.unique_key + r2.skipped.unique_key }).toEqual({ round, changed: 2, refused: 2 });
      const holders = (await view(setup!).listJobs({ state: "waiting", limit: 500 })).items.filter((j) => jobs.some((x) => x.id === j.id)).map((j) => j.uniqueKey).sort();
      expect({ round, holders }).toEqual({ round, holders: [k, l] });
    }
    report.push(`retry batches over shared keys overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);
  it(`a retry batch while the workers of its jobs' dependencies complete them (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, bulk, w] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const tag = `rw${round}`;
      // Running dependencies, each with a dependent that was cancelled on its own (so the batch retries it, blocked behind its dependency).
      const deps = await insert(setup!, Array.from({ length: 4 }, () => active()));
      const kids = deps.map(() => makeJob({ state: "blocked", tags: [tag] }));
      for (const [i, k] of kids.entries()) await view(setup!).insertJobs([k], [], [{ childId: k.id, parentId: deps[i]!.id, onFailure: "fail" }]);
      for (const k of kids) await view(setup!).cancelJob(k.id, T + 1);
      const calls = await Promise.all([
        timed(() => conveyorOf(bulk!).bulk("retry", { tags: [tag] })),
        timed(() => Promise.all(deps.map((d) => view(w!).completeJob(d.id, d.leaseToken!, null, T + 3)))),
      ]);
      if (overlapping(calls)) overlapped++;
      // Each dependent retried once, and then released by its dependency's completion (whichever came first): waiting.
      expect({ round, changed: calls[0].value.changed, states: (await Promise.all(kids.map((k) => view(setup!).getJob(k.id)))).map((j) => j!.state) }).toEqual({ round, changed: 4, states: Array(4).fill("waiting") });
    }
    report.push(`retry batch vs dependencies completing overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);

  it(`a retry batch and a delete batch over the same dead jobs, and the dependents the retry brings back (${DEADLOCK_ROUNDS} rounds)`, async () => {
    const [setup, a, b] = await processes(3);
    const before = deadlocks();
    let overlapped = 0;
    for (let round = 0; round < DEADLOCK_ROUNDS; round++) {
      const [r, d] = [`r-${round}`, `d-${round}`];
      // P (retry only) dies, cancelling K (delete only); X is dead, in both batches. Ids: P < K < X.
      const P = active({ tags: [r] });
      await insert(setup!, [P]);
      const K = makeJob({ state: "blocked", tags: [d] });
      await view(setup!).insertJobs([K], [], [{ childId: K.id, parentId: P.id, onFailure: "fail" }]);
      await view(setup!).markDead(P.id, P.leaseToken!, "boom", T + 1);
      const [X] = await insert(setup!, [dead({ tags: [r, d] })]);
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk("retry", { tags: [r] })), timed(() => conveyorOf(b!).bulk("delete", { tags: [d] }))]);
      if (overlapping(calls)) overlapped++;
      const [P2, K2, X2] = await Promise.all([P, K, X!].map((j) => view(setup!).getJob(j.id)));
      // P retried. K: brought back with it (then kept: unfinished), or deleted first (gone). X: retried, or deleted.
      expect({ round, P: P2?.state }).toEqual({ round, P: "waiting" });
      expect({ round, K: K2?.state ?? "deleted" }).toMatchObject({ round, K: expect.stringMatching(/^(blocked|deleted)$/) });
      expect({ round, X: X2?.state ?? "deleted" }).toMatchObject({ round, X: expect.stringMatching(/^(waiting|deleted)$/) });
    }
    report.push(`retry batch vs delete batch overlapped ${overlapped}/${DEADLOCK_ROUNDS}, deadlocks ${deadlocks() - before}`);
    expect(deadlocks() - before).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(DEADLOCK_ROUNDS / 5));
  }, 600_000);
});
