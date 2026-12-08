// Job log retention: races between connections, on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL); docs/job-logs.md, "Retention". The method is postgres-races.test.ts's:
// each "process" is a PostgresStore with its own pool, the competing calls start together, every
// statement in their transactions first waits a random 0-2 ms, and each test counts the rounds in
// which the calls really overlapped.
//
// What must hold: the attempts' counters, the tenant's usage (lines, bytes, lifetime totals) and
// the line numbers stay exact; a pruned attempt has no line left and gets none later; a new
// attempt's lines are never pruned with the old ones; two prunes never give the same bytes back
// twice; the pruning watermark never goes back.
//
// CONVEYOR_RACE_ROUNDS sets the rounds (default 30). PGlite can't show any of this (one connection).
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { jobLogSize, type JobLogInput } from "../../src/core/job-logs.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { expectCountersMatchLines, ROOMY } from "./job-log-contract.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 30);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
/** A cutoff after everything: every finished job is due. */
const LATER = T + 10 ** 9;
const ALL = { jobs: 1000, lines: 100_000 };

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
const pause = (maxMs: number) => new Promise((r) => setTimeout(r, Math.random() * maxMs));

/** A line of exactly 100 bytes (as the caps count them), tagged. */
const line = (tag: string): JobLogInput => {
  const l = { level: "info" as const, message: tag.padEnd(36, "."), at: T };
  expect(jobLogSize(l)).toBe(100);
  return l;
};

describe.runIf(TEST_DATABASE_URL)(`job log retention races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let retries = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];
  let q = 0;

  /**
   * `count` stores on a new schema; the first isn't jittered (setup and checks), the others wait up
   * to `jitterMs(i)` before each statement (2 ms unless a test widens one's window).
   */
  async function processes(count: number, jitterMs: (i: number) => number = () => 2): Promise<PostgresStore[]> {
    const schema = testSchema("prunerace");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: i === 0 ? db : jittered(db, jitterMs(i)), schema }));
    }
    await stores[0]!.migrate();
    open.push(...stores);
    return stores;
  }

  const newTenant = (store: PostgresStore, id: TenantId) => store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });

  /** A job of the tenant, claimed. */
  async function running(view: TenantStore, maxAttempts = 3): Promise<{ id: string; queue: string; token: string }> {
    const queue = `q${++q}`;
    const job = makeJob({ tenantId: view.tenantId, queue, maxAttempts });
    await view.insertJob(job);
    const token = `lease-${q}`;
    expect(await view.claimNext({ queues: [queue], workerId: "w", leaseToken: token, leaseExpiresAt: T + 60_000, now: T })).toBeDefined();
    return { id: job.id, queue, token };
  }

  /** The tenant's counters row, as numbers. */
  async function usage(store: PostgresStore, tenant: TenantId) {
    const r = (await admin.query(`SELECT * FROM "${store.schema}".job_log_usage WHERE tenant_id = $1`, [tenant])).rows[0] as Record<string, string | number | null> | undefined;
    return r === undefined
      ? undefined
      : { lines: Number(r.lines), bytes: Number(r.bytes), pruned: Number(r.pruned_total), through: r.pruned_through_id === null ? null : [Number(r.pruned_through_at), String(r.pruned_through_id)] };
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin?.close();
    console.log(`[job-log prune races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  it("appends racing a prune of the same job (and its completion): a running attempt is never pruned; once finished, every line goes, counted once", async () => {
    const [setup, writer, completer, pruner] = await processes(4);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    let overlapped = 0;
    let stored = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const job = await running(setup!.forTenant(tenant));
      const calls = await Promise.all([
        timed(async () => {
          let n = 0;
          for (let k = 0; k < 6; k++) n += (await writer!.forTenant(tenant).appendJobLogs(job.id, job.token, [line(`r${round}-${k}`)], ROOMY))?.stored ?? 0;
          return n;
        }),
        timed(async () => {
          await pause(8);
          return completer!.forTenant(tenant).completeJob(job.id, job.token, null, T + 1);
        }),
        timed(async () => {
          let pruned = 0;
          for (let k = 0; k < 4; k++) {
            pruned += (await pruner!.forTenant(tenant).pruneJobLogs(LATER, T + 2, ALL)).lines;
            await pause(3);
          }
          return pruned;
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      const appended = calls[0]!.value as number;
      stored += appended;
      // Whatever was appended is either still kept or pruned now, never half: one more prune takes the rest.
      await setup!.forTenant(tenant).pruneJobLogs(LATER, T + 3, ALL);
      const [attempt] = (await setup!.forTenant(tenant).listJobLogAttempts(job.id))!;
      expect({ round, lines: attempt?.lines ?? 0, pruned: attempt ? attempt.prunedAt !== null : true, left: (await setup!.forTenant(tenant).listJobLogs(job.id))!.items.length }).toEqual({
        round,
        lines: appended,
        pruned: true,
        left: 0,
      });
      await expectCountersMatchLines(setup!);
    }
    expect(await usage(setup!, tenant)).toMatchObject({ lines: 0, bytes: 0, pruned: stored });
    report.push(`append vs prune overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("a prune racing a manual retry that starts a new attempt: the old attempt is pruned whole or kept whole; the new attempt's lines are never pruned, and numbered after the old ones", async () => {
    // The prune reads the job, then marks its attempts: its statements wait up to 15 ms each, so a
    // retry, a claim and the new attempt's first append can land between the two. A prune that
    // didn't lock the job would then take the new attempt with the old one.
    const [setup, retrier, pruner] = await processes(3, (i) => (i === 2 ? 15 : 2));
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    let overlapped = 0;
    const outcomes = { prunedFirst: 0, retriedFirst: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const view = setup!.forTenant(tenant);
      const job = await running(view, 1);
      await view.appendJobLogs(job.id, job.token, [1, 2, 3, 4, 5].map((k) => line(`old${k}`)), ROOMY);
      expect(await view.markDead(job.id, job.token, "boom", T)).toBeDefined();
      const calls = await Promise.all([
        timed(async () => {
          const r = retrier!.forTenant(tenant);
          expect(await r.retryJob(job.id, T)).toBeDefined();
          const token = `new-${round}`;
          // A prune whose re-check found the job retried may still hold its row for an instant
          // (PostgreSQL keeps the lock until its transaction ends); claims skip locked rows. Like a
          // worker's next poll, try again.
          for (let tries = 0; !(await r.claimNext({ queues: [job.queue], workerId: "w2", leaseToken: token, leaseExpiresAt: T + 60_000, now: T })); tries++) {
            expect(tries, `round ${round}: the retried job could not be claimed`).toBeLessThan(100);
            await new Promise((res) => setTimeout(res, 2));
          }
          return r.appendJobLogs(job.id, token, [1, 2, 3].map((k) => line(`new${k}`)), ROOMY);
        }),
        timed(async () => {
          await pause(4);
          return pruner!.forTenant(tenant).pruneJobLogs(LATER, T + 1, ALL);
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      const attempts = (await view.listJobLogAttempts(job.id))!;
      const lines = (await view.listJobLogs(job.id, { limit: 500 }))!.items;
      const old = attempts.find((a) => a.attempt === 1)!;
      const fresh = attempts.find((a) => a.attempt === 2)!;
      // The new attempt: kept, its three lines numbered after the old five.
      expect({ round, fresh: [fresh.lines, fresh.prunedAt], freshSeqs: lines.filter((l) => l.attempt === 2).map((l) => l.seq) }).toEqual({
        round,
        fresh: [3, null],
        freshSeqs: [6, 7, 8],
      });
      // The old one: pruned whole (no line left) or kept whole (all five).
      const oldLeft = lines.filter((l) => l.attempt === 1).length;
      expect({ round, old: old.prunedAt === null ? ["kept", oldLeft] : ["pruned", oldLeft] }).toEqual({ round, old: old.prunedAt === null ? ["kept", 5] : ["pruned", 0] });
      if (old.prunedAt === null) outcomes.retriedFirst++;
      else outcomes.prunedFirst++;
      await expectCountersMatchLines(setup!);
    }
    report.push(`prune vs retry overlapped ${overlapped}/${ROUNDS}, pruned first ${outcomes.prunedFirst}, retried first ${outcomes.retriedFirst}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("a prune racing the job being deleted: the tenant gets the job's bytes and lines back exactly once", async () => {
    const [setup, deleter, pruner] = await processes(3);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    // A job that stays, so the usage isn't just zero.
    const keep = await running(setup!.forTenant(tenant));
    await setup!.forTenant(tenant).appendJobLogs(keep.id, keep.token, [line("kept")], ROOMY);
    let overlapped = 0;
    let prunedLines = 0;
    let prunedFirst = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const view = setup!.forTenant(tenant);
      const job = await running(view);
      await view.appendJobLogs(job.id, job.token, [1, 2, 3, 4].map((k) => line(`d${k}`)), ROOMY);
      expect(await view.completeJob(job.id, job.token, null, T)).toBeDefined();
      // Each side waits a random moment in turn, so both orders happen (the prune's takes three
      // statements, the delete one): a prune first and then the delete is the one that could give
      // the bytes back twice.
      const calls = await Promise.all([
        timed(async () => {
          // (A prune takes 15-35 ms here, the delete 1-2 ms.)
          await pause(round % 2 === 0 ? 60 : 2);
          return (await deleter!.db.query(`DELETE FROM "${deleter!.schema}".jobs WHERE id = $1`, [job.id])).rowCount;
        }),
        timed(async () => {
          await pause(round % 2 === 0 ? 2 : 6);
          return pruner!.forTenant(tenant).pruneJobLogs(LATER, T + 1, ALL);
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      expect(calls[0]!.value).toBe(1);
      const pruned = (calls[1]!.value as { lines: number }).lines;
      if (pruned > 0) prunedFirst++;
      prunedLines += pruned;
      const u = (await usage(setup!, tenant))!;
      expect({ round, lines: u.lines, bytes: u.bytes, pruned: u.pruned }).toEqual({ round, lines: 1, bytes: 100, pruned: prunedLines });
      await expectCountersMatchLines(setup!);
    }
    report.push(`prune vs delete overlapped ${overlapped}/${ROUNDS}, pruned before the delete in ${prunedFirst}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    // Both orders happened: prune then delete, and delete then prune.
    expect(prunedFirst).toBeGreaterThan(0);
    expect(prunedFirst).toBeLessThan(ROUNDS);
  }, 300_000);

  it("two prunes of the same tenant at once: every line pruned once, the bytes given back once, and the watermark never goes back", async () => {
    const [setup, one, two] = await processes(3);
    let overlapped = 0;
    let regressions = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const tenant = tenantId(`t${round}`);
      await newTenant(setup!, tenant);
      const view = setup!.forTenant(tenant);
      const ids: string[] = [];
      for (let i = 0; i < 6; i++) {
        const job = await running(view);
        await view.appendJobLogs(job.id, job.token, [line(`${i}a`), line(`${i}b`)], ROOMY);
        expect(await view.completeJob(job.id, job.token, null, T + i)).toBeDefined();
        ids.push(job.id);
      }
      // Watch the watermark while they run: it may only go forward.
      let watching = true;
      const seen: string[] = [];
      const watch = (async () => {
        while (watching) {
          const u = await usage(setup!, tenant);
          if (u?.through) seen.push(JSON.stringify(u.through));
          await new Promise((r) => setTimeout(r, 1));
        }
      })();
      const calls = await Promise.all([
        // One prune takes everything in one batch; the other a batch of two, once.
        timed(() => one!.forTenant(tenant).pruneJobLogs(LATER, T + 10, { jobs: 10, lines: 1000 })),
        timed(() => two!.forTenant(tenant).pruneJobLogs(LATER, T + 11, { jobs: 2, lines: 1000 })),
      ]);
      watching = false;
      await watch;
      if (overlapping(calls)) overlapped++;
      const results = calls.map((c) => c.value);
      const last = JSON.stringify([T + 5, ids[5]]);
      const order = (s: string) => JSON.parse(s) as [number, string];
      for (let i = 1; i < seen.length; i++) {
        const [a, b] = [order(seen[i - 1]!), order(seen[i]!)];
        if (b[0] < a[0] || (b[0] === a[0] && b[1] < a[1])) regressions++;
      }
      expect({
        round,
        lines: results.reduce((n, r) => n + r.lines, 0),
        bytes: results.reduce((n, r) => n + r.bytes, 0),
        jobs: results.reduce((n, r) => n + r.jobs, 0),
        usage: await usage(setup!, tenant),
      }).toEqual({ round, lines: 12, bytes: 1200, jobs: 6, usage: { lines: 0, bytes: 0, pruned: 12, through: order(last) } });
      await expectCountersMatchLines(setup!);
    }
    report.push(`two prunes overlapped ${overlapped}/${ROUNDS}, watermark went back ${regressions} times`);
    expect(regressions).toBe(0);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);
});
