// Job logs: races between connections, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL).
// See docs/job-logs.md for the locks these are about, and postgres-races.test.ts for the method:
// each "process" is a PostgresStore with its own pool, the competing calls start together, and
// every statement inside their transactions first waits a random 0-2 ms, which holds the windows
// a missing lock would leave wide open. Each test counts the rounds in which the calls really
// overlapped, and fails if too few did.
//
// What must hold: the caps exactly (never a byte over, and everything that fits stored), a job's
// lines numbered 1..n without gaps or repeats, one attempt per lease, and no line stored by a
// lease that had already ended (completed, reaped and claimed again, or its job deleted).
//
// CONVEYOR_RACE_ROUNDS sets the rounds (default 30). PGlite can't show any of this: it has one
// connection, and runs transactions one after another.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { jobLogSize, type JobLogCaps, type JobLogInput } from "../../src/core/job-logs.js";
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
/** Rounds in which the competing calls must have overlapped, at least. */
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
/** Writers racing in one round. */
const WRITERS = 6;

/** Every statement in a transaction waits a random 0-maxMs first. */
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

/** A line of exactly 100 bytes (as the caps count), tagged. */
const line = (tag: string): JobLogInput => {
  const l = { level: "info" as const, message: tag.padEnd(100 - 64, "."), at: T };
  expect(jobLogSize(l)).toBe(100);
  return l;
};

describe.runIf(TEST_DATABASE_URL)(`job log races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let retries = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];
  let q = 0;

  /** `count` stores ("processes") on a new schema, migrated. The first isn't jittered (setup and checks). */
  async function processes(count: number): Promise<PostgresStore[]> {
    const schema = testSchema("lograce");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: i === 0 ? db : jittered(db), schema }));
    }
    await stores[0]!.migrate();
    open.push(...stores);
    return stores;
  }

  async function newTenant(store: PostgresStore, id: TenantId): Promise<void> {
    await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
  }

  /** A job of the tenant, claimed: its id, queue and lease token. */
  async function running(view: TenantStore, token: string): Promise<{ id: string; queue: string; token: string }> {
    const queue = `q${++q}`;
    const job = makeJob({ tenantId: view.tenantId, queue, maxAttempts: 5 });
    await view.insertJob(job);
    expect(await view.claimNext({ queues: [queue], workerId: "w", leaseToken: token, leaseExpiresAt: T + 60_000, now: T })).toBeDefined();
    return { id: job.id, queue, token };
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin?.close();
    console.log(`[job-log races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  it("many writers appending to one job at once: the attempt cap holds exactly, one attempt, seqs 1..n, each append's lines together", async () => {
    const [setup, ...writers] = await processes(1 + WRITERS);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    // Ten lines of 100 bytes fit; every writer brings four.
    const caps: JobLogCaps = { ...ROOMY, maxAttemptBytes: 1000 };
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const job = await running(setup!.forTenant(tenant), `lease-${round}`);
      const calls = await Promise.all(
        writers.map((w, i) => timed(() => w.forTenant(tenant).appendJobLogs(job.id, job.token, [0, 1, 2, 3].map((k) => line(`w${i}-${k}`)), caps))),
      );
      if (overlapping(calls)) overlapped++;
      const results = calls.map((c) => c.value!);
      const lines = (await setup!.forTenant(tenant).listJobLogs(job.id, { limit: 500 }))!.items;
      const attempts = await setup!.forTenant(tenant).listJobLogAttempts(job.id);
      expect({
        round,
        attemptsSeen: [...new Set(results.map((r) => r.attempt))],
        stored: results.reduce((n, r) => n + r.stored, 0),
        dropped: results.reduce((n, r) => n + r.dropped, 0),
        seqs: lines.map((l) => l.seq),
        attempts: attempts!.map((a) => [a.attempt, a.lines, a.bytes, a.dropped]),
      }).toEqual({
        round,
        attemptsSeen: [1],
        stored: 10,
        dropped: WRITERS * 4 - 10,
        seqs: Array.from({ length: 10 }, (_, i) => i + 1),
        attempts: [[1, 10, 1000, WRITERS * 4 - 10]],
      });
      // Appends took turns: each writer's stored lines are consecutive, in its own order.
      for (let i = 0; i < WRITERS; i++) {
        const mine = lines.filter((l) => l.message.startsWith(`w${i}-`));
        expect(mine.map((l) => l.message.slice(0, 4)), `round ${round} writer ${i}`).toEqual(mine.map((_, k) => `w${i}-${k}`));
        if (mine.length > 1) expect(mine.at(-1)!.seq - mine[0]!.seq).toBe(mine.length - 1);
      }
    }
    await expectCountersMatchLines(setup!);
    report.push(`one job overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("writers on different jobs of one tenant: the tenant cap holds exactly, another tenant is not held back", async () => {
    const [setup, ...writers] = await processes(1 + WRITERS);
    const caps: JobLogCaps = { ...ROOMY, maxTenantBytes: 1000 };
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const [tenant, other] = [tenantId(`t${round}`), tenantId(`o${round}`)];
      await newTenant(setup!, tenant);
      await newTenant(setup!, other);
      const jobs = await Promise.all(writers.map((_, i) => running(setup!.forTenant(tenant), `lease-${round}-${i}`)));
      const theirs = await running(setup!.forTenant(other), `lease-${round}-other`);
      const calls = await Promise.all([
        ...writers.map((w, i) => timed(() => w.forTenant(tenant).appendJobLogs(jobs[i]!.id, jobs[i]!.token, [0, 1, 2, 3].map((k) => line(`w${i}-${k}`)), caps))),
        timed(() => writers[0]!.forTenant(other).appendJobLogs(theirs.id, theirs.token, [0, 1, 2].map((k) => line(`o-${k}`)), caps)),
      ]);
      if (overlapping(calls)) overlapped++;
      const results = calls.slice(0, WRITERS).map((c) => c.value!);
      const usage = async (t: TenantId) => Number((await admin.query<{ bytes: number }>(`SELECT bytes FROM "${setup!.schema}".job_log_usage WHERE tenant_id = $1`, [t])).rows[0]!.bytes);
      expect({ round, stored: results.reduce((n, r) => n + r.stored, 0), usage: await usage(tenant), other: calls[WRITERS]!.value, otherUsage: await usage(other) }).toEqual({
        round,
        stored: 10,
        usage: 1000,
        other: { attempt: 1, stored: 3, dropped: 0 },
        otherUsage: 300,
      });
    }
    await expectCountersMatchLines(setup!);
    report.push(`one tenant overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("writers on different jobs of one tenant at its own tenant cap (set on the tenant, read by the INSERT): it holds exactly", async () => {
    const [setup, ...writers] = await processes(1 + WRITERS);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const tenant = tenantId(`own${round}`);
      await newTenant(setup!, tenant);
      // The tenant's own cap; the caps given to each append are roomy.
      await setup!.setTenantJobLogCaps(tenant, { tenantBytes: 1000 }, T);
      const jobs = await Promise.all(writers.map((_, i) => running(setup!.forTenant(tenant), `own-${round}-${i}`)));
      const calls = await Promise.all(
        writers.map((w, i) => timed(() => w.forTenant(tenant).appendJobLogs(jobs[i]!.id, jobs[i]!.token, [0, 1, 2, 3].map((k) => line(`w${i}-${k}`)), ROOMY))),
      );
      if (overlapping(calls)) overlapped++;
      const usage = Number((await admin.query<{ bytes: number }>(`SELECT bytes FROM "${setup!.schema}".job_log_usage WHERE tenant_id = $1`, [tenant])).rows[0]!.bytes);
      expect({ round, stored: calls.reduce((n, c) => n + c.value!.stored, 0), usage }).toEqual({ round, stored: 10, usage: 1000 });
    }
    await expectCountersMatchLines(setup!);
    report.push(`own tenant cap overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("appends racing the job's completion: a line is stored before the completion commits, or refused; never after", async () => {
    const [setup, completer, ...writers] = await processes(2 + 3);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    let overlapped = 0;
    let refused = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const job = await running(setup!.forTenant(tenant), `lease-${round}`);
      let linesAtCompletion = -1;
      const append = async (w: PostgresStore, i: number) => {
        const results = [];
        for (let k = 0; k < 4; k++) results.push(await w.forTenant(tenant).appendJobLogs(job.id, job.token, [line(`w${i}-${k}`)], ROOMY));
        return results;
      };
      const calls = await Promise.all([
        ...writers.map((w, i) => timed(() => append(w, i))),
        timed(async () => {
          await new Promise((r) => setTimeout(r, Math.random() * 6));
          const done = await completer!.forTenant(tenant).completeJob(job.id, job.token, null, T + 1);
          // Read at once after the completion committed: no line may appear after this.
          linesAtCompletion = (await setup!.forTenant(tenant).listJobLogs(job.id, { limit: 500 }))!.items.length;
          return done;
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      expect(calls.at(-1)!.value).toBeDefined();
      const results = calls.slice(0, -1).flatMap((c) => c.value as ({ stored: number } | undefined)[]);
      refused += results.filter((r) => r === undefined).length;
      const lines = (await setup!.forTenant(tenant).listJobLogs(job.id, { limit: 500 }))!.items;
      expect({ round, total: lines.length, atCompletion: linesAtCompletion, stored: results.reduce((n, r) => n + (r?.stored ?? 0), 0) }).toEqual({
        round,
        total: linesAtCompletion,
        atCompletion: linesAtCompletion,
        stored: lines.length,
      });
      // Once an append is refused, that writer's later ones are too: the lease doesn't come back.
      for (const c of calls.slice(0, -1)) {
        const r = c.value as (object | undefined)[];
        const first = r.findIndex((x) => x === undefined);
        if (first >= 0) expect(r.slice(first).every((x) => x === undefined), `round ${round}`).toBe(true);
      }
    }
    report.push(`completion overlapped ${overlapped}/${ROUNDS}, refused ${refused}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(refused).toBeGreaterThan(0);
  }, 300_000);

  it("appends racing a reap and a new claim: the old lease writes nothing into the new attempt, or after it", async () => {
    const [setup, reaper, ...writers] = await processes(2 + 2);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const view = setup!.forTenant(tenant);
      const job = await running(view, `old-${round}`);
      const { leaseExpiresAt } = (await view.getJob(job.id))!;
      const oldWriter = async (w: PostgresStore, i: number) => {
        const out = [];
        for (let k = 0; k < 4; k++) out.push(await w.forTenant(tenant).appendJobLogs(job.id, job.token, [line(`old${i}-${k}`)], ROOMY));
        return out;
      };
      const calls = await Promise.all([
        ...writers.map((w, i) => timed(() => oldWriter(w, i))),
        timed(async () => {
          await new Promise((r) => setTimeout(r, Math.random() * 6));
          const r = reaper!.forTenant(tenant);
          expect(await r.expireLease({ id: job.id, leaseToken: job.token, leaseExpiresAt: leaseExpiresAt!, now: T + 70_000, error: "lease expired", retryAt: T, event: null })).toBeDefined();
          // An append refused at this moment (the lease just ended) may still hold the job's row
          // for an instant: PostgreSQL keeps the lock it took on a row whose re-check failed until
          // the transaction ends. The promoter and claims skip locked rows, so, like a worker's
          // next poll, try again.
          for (let tries = 0; ; tries++) {
            await reaper!.promoteDelayed(T + 1, 100);
            if (await r.claimNext({ queues: [job.queue], workerId: "w2", leaseToken: `new-${round}`, leaseExpiresAt: T + 60_000, now: T + 1 })) break;
            expect(tries, `round ${round}: the job could not be claimed again`).toBeLessThan(100);
            await new Promise((res) => setTimeout(res, 2));
          }
          return r.appendJobLogs(job.id, `new-${round}`, [line("new")], ROOMY);
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      const lines = (await view.listJobLogs(job.id, { limit: 500 }))!.items;
      const attempts = (await view.listJobLogAttempts(job.id))!;
      const newAttempt = (calls.at(-1)!.value as { attempt: number }).attempt;
      // The new lease's attempt holds its line only, and comes last; the old lease has one attempt.
      expect({
        round,
        attempts: attempts.map((a) => a.attempt),
        inNew: lines.filter((l) => l.attempt === newAttempt).map((l) => l.message.slice(0, 3)),
        afterNew: lines.filter((l) => l.seq > lines.find((x) => x.attempt === newAttempt)!.seq).length,
      }).toEqual({ round, attempts: attempts.length === 1 ? [newAttempt] : [1, newAttempt], inNew: ["new"], afterNew: 0 });
      expect(newAttempt).toBe(2);
    }
    await expectCountersMatchLines(setup!);
    report.push(`reap and claim overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("appends racing the job being deleted: each is stored whole before the delete or refused, and the tenant gets every byte back", async () => {
    const [setup, deleter, ...writers] = await processes(2 + 3);
    const tenant = tenantId("acme");
    await newTenant(setup!, tenant);
    const keep = await running(setup!.forTenant(tenant), "keep");
    await setup!.forTenant(tenant).appendJobLogs(keep.id, keep.token, [line("kept")], ROOMY);
    let overlapped = 0;
    let refused = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const job = await running(setup!.forTenant(tenant), `lease-${round}`);
      const calls = await Promise.all([
        ...writers.map((w, i) =>
          timed(async () => {
            const out = [];
            for (let k = 0; k < 3; k++) out.push(await w.forTenant(tenant).appendJobLogs(job.id, job.token, [line(`w${i}-${k}a`), line(`w${i}-${k}b`)], ROOMY));
            return out;
          }),
        ),
        timed(async () => {
          await new Promise((r) => setTimeout(r, Math.random() * 6));
          return (await deleter!.db.query(`DELETE FROM "${deleter!.schema}".jobs WHERE id = $1`, [job.id])).rowCount;
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      expect(calls.at(-1)!.value).toBe(1);
      const results = calls.slice(0, -1).flatMap((c) => c.value as ({ stored: number; dropped: number } | undefined)[]);
      refused += results.filter((r) => r === undefined).length;
      // A stored append stored everything (the caps are roomy): nothing was half-written or "dropped".
      for (const r of results) if (r) expect(r, `round ${round}`).toMatchObject({ stored: 2, dropped: 0 });
      const left = await admin.query<{ n: number }>(
        `SELECT (SELECT count(*) FROM "${setup!.schema}".job_logs WHERE job_id = $1) + (SELECT count(*) FROM "${setup!.schema}".job_log_attempts WHERE job_id = $1) AS n`,
        [job.id],
      );
      expect({ round, left: Number(left.rows[0]!.n) }).toEqual({ round, left: 0 });
      const usage = Number((await admin.query<{ bytes: number }>(`SELECT bytes FROM "${setup!.schema}".job_log_usage WHERE tenant_id = 'acme'`)).rows[0]!.bytes);
      expect({ round, usage }).toEqual({ round, usage: 100 });
    }
    await expectCountersMatchLines(setup!);
    report.push(`delete overlapped ${overlapped}/${ROUNDS}, refused ${refused}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(refused).toBeGreaterThan(0);
  }, 300_000);
});
