// Batch quotas, add and close, cancel and retry, and retention, racing between connections on a
// real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL). Skipped without one: PGlite has a single
// connection, so nothing there runs at the same time (the batch contract runs the same rules on
// every backend, one call at a time).
//
// As in postgres-races.test.ts: each "process" is a PostgresStore with its own pool, every
// statement inside a transaction first waits a random 0-2 ms (so a missing lock would let
// transactions interleave), each test counts the rounds in which the competing calls really
// overlapped and fails if that didn't happen often enough to mean anything, and each test must see
// both of its possible outcomes. Every round checks its invariant.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ConflictError, QuotaExceededError } from "../../src/core/errors.js";
import type { Job, JobState } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { emptyCounts, type NewBatch, type TenantStore } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
const YEAR = 365 * 24 * 3600 * 1000;

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

async function timed<T>(fn: () => Promise<T>): Promise<{ value?: T; error?: unknown; start: number; end: number }> {
  const start = performance.now();
  try {
    const value = await fn();
    return { value, start, end: performance.now() };
  } catch (error) {
    return { error, start, end: performance.now() };
  }
}

/**
 * Two calls started together, except that one of them (either, at random) starts up to `maxMs`
 * later (random): one call can be much shorter than the other (a single statement against several),
 * and without this only one order would ever be seen. The overlap check still counts the rounds
 * in which they really ran at the same time.
 */
async function raced<A, B>(a: () => Promise<A>, b: () => Promise<B>, maxMs = 20) {
  const delay = Math.random() * maxMs;
  const late = Math.random() < 0.5 ? "a" : "b";
  const after = <T>(fn: () => Promise<T>, ms: number) => async () => (await new Promise((r) => setTimeout(r, ms)), fn());
  return Promise.all([timed(late === "a" ? after(a, delay) : a), timed(late === "b" ? after(b, delay) : b)]);
}

const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};

describe.runIf(TEST_DATABASE_URL)(`batch quotas, add/close, cancel/retry and retention racing on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let retries = 0;
  let seq = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** `count` stores ("processes") on a new schema, migrated. */
  async function processes(count: number): Promise<{ roots: PostgresStore[]; views: TenantStore[]; schema: string }> {
    const schema = testSchema("bqrace");
    schemas.push(schema);
    const roots: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      roots.push(new PostgresStore({ db: jittered(db), schema }));
    }
    await roots[0]!.migrate();
    open.push(...roots);
    return { roots, views: roots.map((s) => s.forTenant(DEFAULT_TENANT)), schema };
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[batch quota races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  /** A batch to create: `n` jobs in `queue`, open or closed. */
  function newBatch(queue: string, n: number, opts: { open?: boolean } = {}): NewBatch {
    const id = `batch-${queue}-${++seq}`;
    const jobs = Array.from({ length: n }, () => makeJob({ queue, batchId: id }));
    return { id, name: queue, metadata: null, open: opts.open ?? false, createdAt: T, jobs, events: [] };
  }
  const jobOf = (batchId: string, queue: string) => makeJob({ queue, batchId });
  async function lease(store: TenantStore, queue: string, now = T): Promise<Job> {
    return (await store.claimNext({ queues: [queue], workerId: "w", leaseToken: `t-${++seq}`, leaseExpiresAt: now + 60_000, now }))!.job;
  }
  /** The batch's stored counts, and a scan of its jobs: they must agree while no job was removed. */
  async function countsAndScan(store: TenantStore, batchId: string) {
    const batch = (await store.getBatch(batchId))!;
    const scan = emptyCounts();
    for (const j of (await store.listJobs({ batchId, limit: 500 })).items) scan[j.state]++;
    return { batch, scan };
  }

  it("two creates at once with one open-batch slot left: exactly one succeeds, and the other stores nothing", async () => {
    const { roots, views } = await processes(3);
    const [setup, a, b] = views;
    let overlapped = 0;
    const winners = [0, 0];
    for (let round = 0; round < ROUNDS; round++) {
      const openNow = (await setup!.usage(T)).openBatches;
      await roots[0]!.updateTenant(DEFAULT_TENANT, { quotas: { maxOpenBatches: openNow + 1 } }, T);
      const [x, y] = [newBatch(`c${round}a`, 1), newBatch(`c${round}b`, 1)];
      const calls = await Promise.all([timed(() => a!.createBatch(x)), timed(() => b!.createBatch(y))]);
      if (overlapping(calls)) overlapped++;
      const ok = calls.map((c) => c.error === undefined);
      expect({ round, succeeded: ok.filter(Boolean).length }).toEqual({ round, succeeded: 1 });
      const loser = calls.find((c) => c.error !== undefined)!;
      expect(loser.error).toEqual(new QuotaExceededError("maxOpenBatches", openNow + 1));
      winners[ok.indexOf(true)]!++;
      // The refused batch and its job are not there; the open count is exactly the limit.
      const refused = ok[0] ? y : x;
      expect(await setup!.getBatch(refused.id)).toBeUndefined();
      expect(await setup!.getJob(refused.jobs[0]!.id)).toBeUndefined();
      expect((await setup!.usage(T)).openBatches).toBe(openNow + 1);
    }
    report.push(`create-vs-create overlapped ${overlapped}/${ROUNDS}, won ${winners.join("/")}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(winners.every((n) => n > 0)).toBe(true);
  }, 600_000);

  it("two adds at once with one job slot left in the batch: exactly one succeeds, and the other stores nothing", async () => {
    const { roots, views } = await processes(3);
    const [setup, a, b] = views;
    await roots[0]!.updateTenant(DEFAULT_TENANT, { quotas: { maxJobsPerBatch: 2, maxOpenBatches: null } }, T);
    let overlapped = 0;
    const winners = [0, 0];
    for (let round = 0; round < ROUNDS; round++) {
      const batch = newBatch(`a${round}`, 1, { open: true });
      await setup!.createBatch(batch);
      const [x, y] = [jobOf(batch.id, `a${round}`), jobOf(batch.id, `a${round}`)];
      const calls = await Promise.all([timed(() => a!.addBatchJobs(batch.id, [x], [])), timed(() => b!.addBatchJobs(batch.id, [y], []))]);
      if (overlapping(calls)) overlapped++;
      const ok = calls.map((c) => c.error === undefined);
      expect({ round, succeeded: ok.filter(Boolean).length }).toEqual({ round, succeeded: 1 });
      expect(calls.find((c) => c.error !== undefined)!.error).toEqual(new QuotaExceededError("maxJobsPerBatch", 2));
      winners[ok.indexOf(true)]!++;
      const [kept, refused] = ok[0] ? [x, y] : [y, x];
      expect(await setup!.getJob(kept.id)).toBeDefined();
      expect(await setup!.getJob(refused.id)).toBeUndefined();
      const { batch: after, scan } = await countsAndScan(setup!, batch.id);
      expect({ round, total: after.total, counts: after.counts }).toEqual({ round, total: 2, counts: scan });
      // Close it, so that open batches don't pile up against anything.
      await setup!.closeBatch(batch.id, T + 1);
    }
    report.push(`add-vs-add overlapped ${overlapped}/${ROUNDS}, won ${winners.join("/")}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(winners.every((n) => n > 0)).toBe(true);
  }, 600_000);

  it("a close racing an add: the add lands before the close (counted, the batch closed with it), or is refused with nothing stored; never both", async () => {
    const { views } = await processes(3);
    const [setup, closer, adder] = views;
    let overlapped = 0;
    const outcomes = { addedFirst: 0, refused: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const batch = newBatch(`k${round}`, 1, { open: true });
      await setup!.createBatch(batch);
      const extra = jobOf(batch.id, `k${round}`);
      const [closed, added] = await raced(() => closer!.closeBatch(batch.id, T + 1), () => adder!.addBatchJobs(batch.id, [extra], []));
      if (overlapping([closed, added])) overlapped++;
      expect(closed.error).toBeUndefined();
      expect(closed.value).toMatchObject({ from: "open" });
      const { batch: after, scan } = await countsAndScan(setup!, batch.id);
      const stored = (await setup!.getJob(extra.id)) !== undefined;
      if (added.error === undefined) {
        outcomes.addedFirst++;
        expect({ round, stored, total: after.total, state: after.state }).toEqual({ round, stored: true, total: 2, state: "running" });
      } else {
        outcomes.refused++;
        expect(added.error).toBeInstanceOf(ConflictError);
        expect({ round, stored, total: after.total, state: after.state }).toEqual({ round, stored: false, total: 1, state: "running" });
      }
      expect(after.counts).toEqual(scan);
    }
    report.push(`close-vs-add overlapped ${overlapped}/${ROUNDS} (${JSON.stringify(outcomes)})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(outcomes.addedFirst).toBeGreaterThan(0);
    expect(outcomes.refused).toBeGreaterThan(0);
  }, 600_000);

  it("a cancel racing a retry: the batch ends in one consistent state, with exactly one finish event per finish", async () => {
    const { roots, views, schema } = await processes(3);
    const [setup, canceller, retrier] = views;
    // Every finish the database sees (a state change into a finished state), logged by a trigger.
    const s = `"${schema}"`;
    await admin.exec(`
      CREATE TABLE ${s}.finish_log (batch_id text NOT NULL, state text NOT NULL);
      CREATE FUNCTION ${s}.log_finish() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO ${s}.finish_log VALUES (NEW.id, NEW.state); RETURN NEW; END $$;
      CREATE TRIGGER log_finish AFTER UPDATE OF state ON ${s}.batches FOR EACH ROW
        WHEN (NEW.state IN ('completed', 'failed', 'cancelled') AND OLD.state NOT IN ('completed', 'failed', 'cancelled'))
        EXECUTE FUNCTION ${s}.log_finish();`);
    let overlapped = 0;
    const outcomes = { cancelFirst: 0, retryFirst: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      // Running: one job dead, one waiting.
      const batch = newBatch(`x${round}`, 2);
      await setup!.createBatch(batch);
      const dying = await lease(setup!, `x${round}`);
      await setup!.markDead(dying.id, dying.leaseToken!, "boom", T + 1);
      const calls = await raced(() => canceller!.cancelBatch(batch.id, T + 2, { limit: 100 }), () => retrier!.retryBatch(batch.id, T + 2, { limit: 100 }));
      if (overlapping(calls)) overlapped++;
      expect({ round, errors: calls.map((c) => (c.error as Error | undefined)?.message ?? null) }).toEqual({ round, errors: [null, null] });
      const { batch: after, scan } = await countsAndScan(setup!, batch.id);
      expect(after.counts).toEqual(scan);
      // Consistent: finished exactly when nothing is unfinished.
      const unfinished = (["blocked", "delayed", "waiting", "active"] as JobState[]).reduce((n, st) => n + after.counts[st], 0);
      expect({ round, finished: ["completed", "failed", "cancelled"].includes(after.state) }).toEqual({ round, finished: unfinished === 0 });
      if (after.state === "cancelled") {
        outcomes.retryFirst++; // the retry brought the dead job back, then the cancel took both
        expect(after.counts).toEqual({ ...emptyCounts(), cancelled: 2 });
      } else {
        outcomes.cancelFirst++; // the cancel finished it, then the retry brought both back
        expect({ round, state: after.state, counts: after.counts }).toEqual({ round, state: "running", counts: { ...emptyCounts(), waiting: 2 } });
      }
      // One finish event per finish the database saw (here, one: the cancel's).
      await roots[0]!.sequenceEvents(100_000);
      const events = (await setup!.listEvents()).filter((e) => e.type.startsWith("batch.") && e.type !== "batch.retried" && (e.data as { batchId: string }).batchId === batch.id);
      const finishes = (await admin.query(`SELECT state FROM ${s}.finish_log WHERE batch_id = $1`, [batch.id])).rows.map((r) => String(r.state));
      expect({ round, events: events.map((e) => e.type), finishes }).toEqual({ round, events: ["batch.cancelled"], finishes: ["cancelled"] });
    }
    report.push(`cancel-vs-retry overlapped ${overlapped}/${ROUNDS} (${JSON.stringify(outcomes)})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(outcomes.cancelFirst).toBeGreaterThan(0);
    expect(outcomes.retryFirst).toBeGreaterThan(0);
  }, 600_000);

  it("cleanup racing an add or a close of the same batch: nothing is removed from the unfinished batch, and the cleanup still removes what it may", async () => {
    const { roots, views } = await processes(3);
    const [setup, other] = views;
    const cleaner = roots[2]!;
    let overlapped = 0;
    const kinds = { add: 0, close: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      // An open batch: two jobs completed long ago, one waiting. And a plain old completed job.
      const q = `r${round}`;
      const batch = newBatch(q, 3, { open: true });
      await setup!.createBatch(batch);
      for (let i = 0; i < 2; i++) {
        const j = await lease(setup!, q);
        await setup!.completeJob(j.id, j.leaseToken!, null, T + 1);
      }
      const plain = makeJob({ queue: `${q}-plain`, state: "completed", finishedAt: T + 1 });
      await setup!.insertJob(plain);
      const kind = round % 2 === 0 ? "add" : "close";
      kinds[kind]++;
      const extra = jobOf(batch.id, q);
      const calls = await Promise.all([
        timed(() => cleaner.deleteFinishedBefore(T + YEAR, 1000)),
        timed(async () => (kind === "add" ? (await other!.addBatchJobs(batch.id, [extra], []), undefined) : (await other!.closeBatch(batch.id, T + 2), undefined))),
      ]);
      if (overlapping(calls)) overlapped++;
      expect({ round, errors: calls.map((c) => (c.error as Error | undefined)?.message ?? null) }).toEqual({ round, errors: [null, null] });
      // Every job of the batch is still there, and its counts agree with them.
      const { batch: after, scan } = await countsAndScan(setup!, batch.id);
      expect({ round, jobs: (await setup!.listJobs({ batchId: batch.id, limit: 500 })).items.length, total: after.total }).toEqual({
        round,
        jobs: kind === "add" ? 4 : 3,
        total: kind === "add" ? 4 : 3,
      });
      expect(after.counts).toEqual(scan);
      expect(after.state).toBe(kind === "add" ? "open" : "running");
      // The cleanup did run: the plain old job went.
      expect(await setup!.getJob(plain.id)).toBeUndefined();
    }
    report.push(`cleanup-vs-add/close overlapped ${overlapped}/${ROUNDS} (${JSON.stringify(kinds)})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(kinds.add > 0 && kinds.close > 0).toBe(true);
  }, 600_000);
});
