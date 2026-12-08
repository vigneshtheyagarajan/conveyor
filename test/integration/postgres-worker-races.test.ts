// Races of the worker registry on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL; skipped
// without one): (a) two registrations for the last maxWorkers slot, (b) a drain and a claim by the
// same worker, (c) retention and a worker registering again, (d) the stale sweep and a heartbeat.
// Each round is in a tenant of its own, so counts and quotas can be checked exactly: whatever the
// order, the outcome is one of the allowed ones and nothing is counted twice or lost.
//
// As in postgres-races.test.ts, each "process" is a PostgresStore with its own pool, every
// statement inside a transaction first waits a random 0-2 ms (widening the windows a missing lock
// would leave open), and each test fails unless the competing calls really overlapped in enough
// rounds. The rounds take turns: one side starts first, the other does, or both start at once, so
// both orders are seen whatever the machine's speed, and the last kind are true races. Each round's
// setup goes through a store without the waits. Rounds are few and short: each test runs within the
// default timeout.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { QuotaExceededError } from "../../src/core/errors.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 12);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

/** A call's outcome (its value, or the error it threw) and when it ran. */
async function timed<V>(fn: () => Promise<V>): Promise<{ value?: V; error?: unknown; start: number; end: number }> {
  const start = performance.now();
  try {
    const value = await fn();
    return { value, start, end: performance.now() };
  } catch (error) {
    return { error, start, end: performance.now() };
  }
}

const overlapped = (a: { start: number; end: number }, b: { start: number; end: number }) => a.start < b.end && b.start < a.end;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
/**
 * How long each side waits before its call, this round: the first side ahead by `headStartMs`, the
 * second ahead, or both at once. The head start is long enough for the side ahead to take its
 * locks first (a claim, a transaction of several statements, locks its worker only at the last).
 */
function delays(round: number, headStartMs: number): [number, number] {
  if (round % 3 === 0) return [0, headStartMs];
  if (round % 3 === 1) return [headStartMs, 0];
  return [Math.random() * 2, Math.random() * 2];
}
/** Run the two sides of a round, each after its delay. */
function race<A, B>(round: number, first: () => Promise<A>, second: () => Promise<B>, headStartMs = 15) {
  const [d1, d2] = delays(round, headStartMs);
  return Promise.all([timed(async () => (await sleep(d1), await first())), timed(async () => (await sleep(d2), await second()))]);
}

describe.runIf(TEST_DATABASE_URL)(`worker registry races on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let schema: string;
  const procs: PostgresStore[] = [];
  /** For each round's setup: no waits. */
  let setup: PostgresStore;
  let n = 0;

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    schema = testSchema("wrace");
    for (let i = 0; i < 2; i++) procs.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 4 })), schema }));
    setup = new PostgresStore({ db: await connectPg(TEST_DATABASE_URL!, { poolSize: 2 }), schema });
    await setup.migrate();
  });

  afterAll(async () => {
    for (const p of [...procs, setup]) await p?.close();
    await admin?.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin?.close();
  });

  /** A new tenant (with these quotas), its view in each process (a, b), and in the setup store (s). */
  async function tenant(quotas: { maxWorkers?: number } = {}) {
    const id: TenantId = tenantId(`t${++n}`);
    await setup.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T, quotas });
    return { id, a: procs[0]!.forTenant(id), b: procs[1]!.forTenant(id), s: setup.forTenant(id) };
  }

  it("(a) two registrations for the last maxWorkers slot: exactly one gets it, the other is refused, and the count is exact", async () => {
    let overlapping = 0;
    const winners = new Set<string>();
    for (let round = 0; round < ROUNDS; round++) {
      const { a, b, s } = await tenant({ maxWorkers: 2 });
      await s.registerWorker({ id: "w0", labels: [], queues: ["q"] }, T);
      const actor = { kind: "system" as const, tokenId: null, requestId: null };
      const [x, y] = await race(
        round,
        () => a.registerWorker({ id: "wx", labels: [], queues: ["q"] }, T + 1, { audit: { actor, action: "worker.register", targetId: "wx", at: T + 1 } }),
        () => b.registerWorker({ id: "wy", labels: [], queues: ["q"] }, T + 1, { audit: { actor, action: "worker.register", targetId: "wy", at: T + 1 } }),
      );
      if (overlapped(x, y)) overlapping++;
      const ok = [x, y].filter((r) => r.error === undefined);
      const refused = [x, y].filter((r) => r.error !== undefined);
      expect(ok, `round ${round}`).toHaveLength(1);
      expect(refused[0]!.error).toEqual(new QuotaExceededError("maxWorkers", 2));
      const winner = ok[0]!.value!.worker.id;
      winners.add(winner);
      expect((await s.listWorkers()).map((w) => w.id)).toEqual(["w0", winner]);
      expect(await s.usage(T + 2)).toMatchObject({ workers: 2 });
      // One audit entry, for the winner only; the refused one left nothing.
      expect((await s.listAudit({ limit: 10 })).items.map((e) => e.targetId)).toEqual([winner]);
    }
    console.log(`worker races (a): ${overlapping} overlapping, winners ${[...winners].join(", ")}`);
    expect(overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect([...winners].sort()).toEqual(["wx", "wy"]);
  });

  it("(b) a drain and a claim by the same worker: the claim lands before the drain (its job keeps running) or is refused, never both or neither", async () => {
    let overlapping = 0;
    const outcomes = { claimed: 0, refused: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const { a, b, s } = await tenant();
      await s.registerWorker({ id: "w", labels: [], queues: ["q"] }, T);
      const job = makeJob({ tenantId: a.tenantId });
      await s.insertJob(job);
      const [claim, drain] = await race(
        round,
        () => a.claimNext({ queues: ["q"], workerId: "w", leaseToken: `t${round}`, leaseExpiresAt: T + 60_000, now: T + 1 }),
        () => b.drainWorker("w", T + 1, { deadline: null }),
        60,
      );
      if (overlapped(claim, drain)) overlapping++;
      expect(claim.error).toBeUndefined();
      expect(drain.value?.worker.state).toBe("draining");
      // It hears of the drain; the sweep then finds it gone only if it runs nothing.
      await s.heartbeatWorker("w", T + 2);
      const sweep = await s.sweepWorkers({ now: T + 3, timeoutMs: 600_000, limit: 10 });
      expect(sweep.released, `round ${round}`).toEqual([]);
      if (claim.value) {
        outcomes.claimed++;
        expect(await s.getJob(job.id)).toMatchObject({ state: "active", workerId: "w", leaseToken: `t${round}` });
        expect(sweep.left).toEqual([]);
        expect(await s.usage(T + 3)).toMatchObject({ workers: 1 });
        // It finishes its job, then leaves.
        expect(await s.completeJob(job.id, `t${round}`, null, T + 4)).toBeDefined();
        expect((await s.sweepWorkers({ now: T + 5, timeoutMs: 600_000, limit: 10 })).left.map((w) => w.id)).toEqual(["w"]);
      } else {
        outcomes.refused++;
        expect(await s.getJob(job.id)).toMatchObject({ state: "waiting", attempts: 0, workerId: null });
        expect(sweep.left.map((w) => w.id)).toEqual(["w"]);
      }
      expect(await s.usage(T + 6)).toMatchObject({ workers: 0 });
    }
    console.log(`worker races (b): ${overlapping} overlapping, ${JSON.stringify(outcomes)}`);
    expect(overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    // Both orders happened, or the race wasn't exercised from both sides.
    expect(outcomes.claimed).toBeGreaterThan(0);
    expect(outcomes.refused).toBeGreaterThan(0);
  });

  it("(c) retention and the worker registering again: removed then registered anew, or kept because it came back; one row, active, counted once", async () => {
    let overlapping = 0;
    const outcomes = { removedFirst: 0, cameBackFirst: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const { a, b, s } = await tenant({ maxWorkers: 1 });
      // Left long ago: drained, heard of it, running nothing.
      await s.registerWorker({ id: "w", labels: [], queues: ["q"] }, T);
      await s.drainWorker("w", T);
      await s.heartbeatWorker("w", T + 1);
      await s.sweepWorkers({ now: T + 2, timeoutMs: 600_000, limit: 10 });
      const [comeback, removal] = await race(
        round,
        () => a.registerWorker({ id: "w", labels: ["back"], queues: ["q"] }, T + 2_000),
        () => b.deleteOldWorkers(T + 1_000, 100),
        40,
      );
      if (overlapped(removal, comeback)) overlapping++;
      expect(removal.error).toBeUndefined();
      expect(comeback.error, `round ${round}: a worker that left takes the free slot`).toBeUndefined();
      expect([[], ["w"]]).toContainEqual(removal.value);
      if (removal.value!.length === 1) outcomes.removedFirst++;
      else outcomes.cameBackFirst++;
      expect(await s.listWorkers()).toEqual([expect.objectContaining({ id: "w", state: "active", labels: ["back"], registeredAt: T + 2_000 })]);
      expect(await s.usage(T + 3_000)).toMatchObject({ workers: 1 });
      // And it isn't removed later: it is active.
      expect(await s.deleteOldWorkers(T + 10_000, 100)).toEqual([]);
    }
    console.log(`worker races (c): ${overlapping} overlapping, ${JSON.stringify(outcomes)}`);
    expect(overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(outcomes.removedFirst).toBeGreaterThan(0);
    expect(outcomes.cameBackFirst).toBeGreaterThan(0);
  });

  it("(d) the stale sweep and a heartbeat: the worker stays with its job, or goes stale and its job is released once; counts, events and audit exact", async () => {
    let overlapping = 0;
    const outcomes = { heartbeat: 0, sweep: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const { a, b, s } = await tenant({ maxWorkers: 1 });
      await s.registerWorker({ id: "w", labels: [], queues: ["q"] }, T);
      const job = makeJob({ tenantId: a.tenantId });
      await s.insertJob(job);
      await s.claimNext({ queues: ["q"], workerId: "w", leaseToken: `t${round}`, leaseExpiresAt: T + 600_000, now: T });
      const now = T + 10_001;
      const [beat, sweep] = await race(
        round,
        () => a.heartbeatWorker("w", now),
        () => b.sweepWorkers({ now, timeoutMs: 10_000, limit: 10 }),
      );
      if (overlapped(beat, sweep)) overlapping++;
      expect(beat.error).toBeUndefined();
      expect(sweep.error).toBeUndefined();
      const swept = sweep.value!.stale.some((w) => w.id === "w");
      expect(swept, `round ${round}: exactly one wins`).toBe(beat.value === undefined);
      const staleReleases = (await s.listAudit({ limit: 10 })).items.filter((e) => e.action === "job.stale_release");
      if (swept) {
        outcomes.sweep++;
        expect(sweep.value!.released.map((r) => r.job.id)).toEqual([job.id]);
        expect(await s.getJob(job.id)).toMatchObject({ state: "waiting", attempts: 1, leaseToken: null });
        expect(staleReleases.map((e) => e.targetId)).toEqual([job.id]);
        expect(await s.usage(now)).toMatchObject({ workers: 0 });
        expect(await s.countWorkers()).toEqual({ active: 0, draining: 0, stale: 1, left: 0 });
      } else {
        outcomes.heartbeat++;
        expect(sweep.value!.released).toEqual([]);
        expect(await s.getJob(job.id)).toMatchObject({ state: "active", workerId: "w", leaseToken: `t${round}` });
        expect(staleReleases).toEqual([]);
        expect(await s.usage(now)).toMatchObject({ workers: 1 });
        expect(await s.countWorkers()).toEqual({ active: 1, draining: 0, stale: 0, left: 0 });
      }
      // A second sweep changes nothing more: nothing is released twice.
      expect((await s.sweepWorkers({ now, timeoutMs: 10_000, limit: 10 })).released).toEqual([]);
    }
    console.log(`worker races (d): ${overlapping} overlapping, ${JSON.stringify(outcomes)}`);
    expect(overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(outcomes.heartbeat).toBeGreaterThan(0);
    expect(outcomes.sweep).toBeGreaterThan(0);
  });
});
