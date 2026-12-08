// Batch finishes (and whole-batch cancels) racing between connections, on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL). Skipped without one: PGlite has a single connection, so nothing
// there runs at the same time (the batch contract runs the same scenarios on every backend).
//
// As in postgres-races.test.ts: each "process" is a PostgresStore with its own pool, every
// statement inside a transaction first waits a random 0-2 ms (so that a missing lock would let
// transactions interleave), and each test counts the rounds in which the competing calls really
// overlapped, failing if that didn't happen often enough to mean anything. Every round checks
// that each finish of a batch left exactly one event and exactly one callback job, naming each
// other, with the right outcome, and counts that agree with the jobs.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { NewBatch, TenantStore } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}

const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};

describe.runIf(TEST_DATABASE_URL)(`batch finishes racing between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let retries = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** `count` stores ("processes") on a new schema, migrated; the tenant views of each. */
  async function processes(count: number): Promise<TenantStore[]> {
    const schema = testSchema("brace");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: jittered(db), schema }));
    }
    await stores[0]!.migrate();
    open.push(...stores);
    return stores.map((s) => s.forTenant(DEFAULT_TENANT));
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[batch races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  /** A batch of `n` jobs in queue `queue`, with a callback into `cb-<queue>`. */
  function newBatch(queue: string, n: number, open = false): NewBatch {
    const id = `batch-${queue}`;
    const jobs = Array.from({ length: n }, () => makeJob({ queue, batchId: id }));
    return { id, name: queue, metadata: null, open, callback: { queue: `cb-${queue}`, name: "done", data: { round: queue }, maxAttempts: 3, backoff: null }, createdAt: T, jobs, events: [] };
  }

  async function claimAll(store: TenantStore, queue: string, n: number, now = T): Promise<Job[]> {
    const out: Job[] = [];
    for (let i = 0; i < n; i++) {
      const res = await store.claimNext({ queues: [queue], workerId: "w", leaseToken: `t-${queue}-${i}-${now}`, leaseExpiresAt: now + 60_000, now });
      out.push(res!.job);
    }
    return out;
  }

  /** Every finish of batch `id`: its events' outcomes and callback job ids, and the callback jobs' outcomes, in order. */
  async function finishesOf(store: TenantStore, root: PostgresStore, id: string, queue: string) {
    await root.sequenceEvents(100_000);
    const events = (await store.listEvents()).filter((e) => e.type.startsWith("batch.") && (e.data as { batchId: string }).batchId === id);
    const callbacks = (await store.listJobs({ queue: `cb-${queue}`, limit: 500 })).items.reverse();
    return {
      events: events.map((e) => (e.data as { outcome: string }).outcome),
      named: events.map((e) => (e.data as { callbackJobId: string }).callbackJobId),
      callbacks: callbacks.map((j) => (j.payload as { outcome: string }).outcome),
      callbackIds: callbacks.map((j) => j.id),
    };
  }

  it("several connections finish the last jobs of a batch at once: one event and one callback job per finish, with its outcome", async () => {
    const views = await processes(4);
    const [setup] = views;
    let overlapped = 0;
    const outcomes = { completed: 0, failed: 0, cancelled: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `r${round}`;
      const b = newBatch(queue, 4);
      await setup!.createBatch(b);
      const leased = await claimAll(setup!, queue, 4);
      // Which way the last jobs end rotates: all complete, one dies, or one is cancelled.
      const kind = (["completed", "failed", "cancelled"] as const)[round % 3]!;
      const calls = await Promise.all(
        leased.map((j, i) =>
          timed(() => {
            const v = views[i]!;
            if (i === 0 && kind === "failed") return v.markDead(j.id, j.leaseToken!, "boom", T + 1);
            if (i === 0 && kind === "cancelled") return v.cancelJob(j.id, T + 1);
            return v.completeJob(j.id, j.leaseToken!, null, T + 1);
          }),
        ),
      );
      if (overlapping(calls)) overlapped++;
      // Exactly one of the calls recorded the finish.
      const recorded = calls.flatMap((c) => c.value!.events).filter((e) => e.type.startsWith("batch."));
      const got = await finishesOf(setup!, open.at(-1)!, b.id, queue);
      expect({ round, recorded: recorded.map((e) => e.type), ...got }).toEqual({ round, recorded: [`batch.${kind}`], events: [kind], named: got.callbackIds, callbacks: [kind], callbackIds: got.callbackIds });
      expect(got.callbackIds).toHaveLength(1);
      expect(await setup!.getBatch(b.id)).toMatchObject({ state: kind, total: 4 });
      outcomes[kind]++;
    }
    report.push(`last-finishers overlapped ${overlapped}/${ROUNDS} (${JSON.stringify(outcomes)})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 600_000);

  it("reopen and finish again across connections: failed, then (retried at once from two connections) completed; two events, two callback jobs", async () => {
    const views = await processes(4);
    const [setup] = views;
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `re${round}`;
      const b = newBatch(queue, 4);
      await setup!.createBatch(b);
      const leased = await claimAll(setup!, queue, 4);
      // Two die and two complete at once: the batch fails, once.
      await Promise.all(leased.map((j, i) => (i < 2 ? views[i]!.markDead(j.id, j.leaseToken!, "boom", T + 1) : views[i]!.completeJob(j.id, j.leaseToken!, null, T + 1))));
      // Both dead jobs are retried at once, from two connections: the batch runs again, with no event.
      const retried = await Promise.all([timed(() => views[1]!.retryJob(leased[0]!.id, T + 2)), timed(() => views[2]!.retryJob(leased[1]!.id, T + 2))]);
      expect(retried.flatMap((r) => r.value!.events).filter((e) => e.type.startsWith("batch."))).toEqual([]);
      expect((await setup!.getBatch(b.id))?.state).toBe("running");
      // And both finish at once: the batch completes, once more.
      const again = await claimAll(setup!, queue, 2, T + 3);
      const calls = await Promise.all(again.map((j, i) => timed(() => views[i + 2]!.completeJob(j.id, j.leaseToken!, null, T + 4))));
      if (overlapping(calls) && overlapping(retried)) overlapped++;
      const got = await finishesOf(setup!, open.at(-1)!, b.id, queue);
      expect({ round, ...got }).toEqual({ round, events: ["failed", "completed"], named: got.callbackIds, callbacks: ["failed", "completed"], callbackIds: got.callbackIds });
      expect(new Set(got.callbackIds).size).toBe(2);
      expect(await setup!.getBatch(b.id)).toMatchObject({ state: "completed", counts: { completed: 4, dead: 0, active: 0, waiting: 0 } });
    }
    report.push(`reopen overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 600_000);

  it("jobs finishing on three connections while a fourth cancels the batch: no job lost or run twice, and one event and one callback job", async () => {
    const views = await processes(4);
    const [setup] = views;
    let overlapped = 0;
    const won = { finish: 0, cancel: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `cb${round}`;
      const b = newBatch(queue, 4);
      await setup!.createBatch(b);
      // Three running (one of which fails for good), one still waiting.
      const leased = await claimAll(setup!, queue, 3);
      const finishOne = async (j: Job, i: number): Promise<{ job: Job; res: { job: Job } | undefined }> => {
        const v = views[i + 1]!;
        const res = i === 0 ? await v.markDead(j.id, j.leaseToken!, "boom", T + 1) : await v.completeJob(j.id, j.leaseToken!, null, T + 1);
        return { job: j, res };
      };
      const cancelCall = timed(() => views[0]!.cancelBatch(b.id, T + 1, { limit: 100 }));
      const finishCalls = leased.map((j, i) => timed(() => finishOne(j, i)));
      const [cancelled, ...finished] = await Promise.all([cancelCall, ...finishCalls]);
      if (overlapping([cancelled!, ...finished])) overlapped++;
      const cancel = { cancel: cancelled!.value };
      const finishes = finished.map((f) => (f as { value: { job: Job; res: { job: Job } | undefined } }).value);
      expect(cancel.cancel, `round ${round}: the cancel`).toBeDefined();
      // Each running job ended exactly once: by its finisher (which then saw it finished) or by the
      // cancel (and its finisher found its lease gone). None is left to run, none ran twice.
      for (const f of finishes) {
        const now = (await setup!.getJob(f.job.id))!;
        if (f.res) {
          won.finish++;
          expect([round, now.state]).toEqual([round, f.res.job.state]);
        } else {
          won.cancel++;
          expect([round, now.state]).toEqual([round, "cancelled"]);
        }
        expect(now.attempts).toBe(1);
      }
      expect((await setup!.getJob(b.jobs[3]!.id))!.state).toBe("cancelled");
      expect(await setup!.claimNext({ queues: [queue], workerId: "w", leaseToken: "late", leaseExpiresAt: T + 99_000, now: T + 2 })).toBeUndefined();
      const batch = (await setup!.getBatch(b.id))!;
      const scan = (await setup!.listJobs({ queue, limit: 10 })).items.reduce<Record<string, number>>((c, j) => ({ ...c, [j.state]: (c[j.state] ?? 0) + 1 }), {});
      expect({ round, counts: Object.fromEntries(Object.entries(batch.counts).filter(([, n]) => n > 0)) }).toEqual({ round, counts: scan });
      const got = await finishesOf(setup!, open.at(-1)!, b.id, queue);
      expect({ round, state: batch.state, ...got }).toEqual({ round, state: "cancelled", events: ["cancelled"], named: got.callbackIds, callbacks: ["cancelled"], callbackIds: got.callbackIds });
      expect(got.callbackIds).toHaveLength(1);
    }
    report.push(`cancel-vs-finish overlapped ${overlapped}/${ROUNDS} (${JSON.stringify(won)})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 600_000);

  it("a close racing the last completions on other connections: one event and one callback job", async () => {
    const views = await processes(4);
    const [setup] = views;
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `cl${round}`;
      const b = newBatch(queue, 3, true);
      await setup!.createBatch(b);
      const leased = await claimAll(setup!, queue, 3);
      const calls = await Promise.all([
        timed(() => views[0]!.closeBatch(b.id, T + 1)),
        ...leased.map((j, i) => timed(() => views[i + 1]!.completeJob(j.id, j.leaseToken!, null, T + 1))),
      ]);
      if (overlapping(calls)) overlapped++;
      const recorded = calls.flatMap((c) => c.value!.events).filter((e) => e.type.startsWith("batch."));
      const got = await finishesOf(setup!, open.at(-1)!, b.id, queue);
      expect({ round, recorded: recorded.map((e) => e.type), ...got }).toEqual({ round, recorded: ["batch.completed"], events: ["completed"], named: got.callbackIds, callbacks: ["completed"], callbackIds: got.callbackIds });
      expect(got.callbackIds).toHaveLength(1);
    }
    report.push(`close-vs-last overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 600_000);
});
