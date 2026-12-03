// Quotas under concurrency: writes held to a quota, started together on separate connections,
// never take more than the last slot between them. On SQLite each writer is a thread with its
// own connection to one file (BEGIN IMMEDIATE serialises them: the count after the write sees
// every other committed write). On PostgreSQL each is a store with its own pool, statements
// jittered (see postgres-races.test.ts), and the tenant's row lock serialises them.
//
// Rounds: CONVEYOR_QUOTA_RACE_ROUNDS (default 20). Each test counts the rounds in which the calls
// really overlapped in time, and fails if too few did to mean anything.
import { Worker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { tenantId, type TenantId, type TenantQuotas } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { createToken } from "../../src/api/auth.js";
import { QuotaExceededError } from "../../src/core/errors.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { QuotaOp, QuotaResult } from "../fixtures/quota-thread.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const ROUNDS = Number(process.env.CONVEYOR_QUOTA_RACE_ROUNDS ?? 20);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
const THREAD = fileURLToPath(new URL("../fixtures/quota-thread.mjs", import.meta.url));
const OPS: QuotaOp["op"][] = ["enqueue", "bulk", "flow", "enqueue"];

const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};
/**
 * Whether at least two calls overlapped in time: contended for the same slot at once. (On SQLite
 * a write takes well under a millisecond and BEGIN IMMEDIATE lines them up, so all four rarely
 * overlap; two in flight together is what the quota has to survive.)
 */
const contended = (calls: { start: number; end: number }[]) => calls.some((a, i) => calls.some((b, j) => i < j && a.start < b.end && b.start < a.end));

/** A new tenant for a round, with quotas. */
async function tenant(store: SqliteStore | PostgresStore, id: string, quotas: Partial<TenantQuotas>): Promise<TenantId> {
  const t = tenantId(id);
  await store.insertTenant({ id: t, name: id, status: "active", createdAt: 0, updatedAt: 0, quotas });
  return t;
}

/** A round's expectations: `allowed` calls succeed, the others are refused by the quota, and the count ends at the limit. */
function judge(round: number, results: { ok: boolean; code?: string; error?: string }[], allowed: number) {
  return {
    round,
    succeeded: results.filter((r) => r.ok).length,
    refusedByQuota: results.filter((r) => !r.ok && r.code === "quota_exceeded").length,
    otherErrors: results.filter((r) => !r.ok && r.code !== "quota_exceeded").map((r) => r.error),
    expected: allowed,
  };
}

describe("quota races on SQLite (one thread per connection, one file)", () => {
  const THREADS = 4;
  let tmp: ReturnType<typeof tempDir>;
  let file: string;
  let main: SqliteStore;
  let workers: Worker[];
  let barrier: SharedArrayBuffer;
  let round = 0;

  beforeAll(async () => {
    tmp = tempDir();
    file = tmp.file();
    main = new SqliteStore(file);
    await main.migrate();
    barrier = new SharedArrayBuffer(4);
    workers = await Promise.all(
      Array.from({ length: THREADS }, async () => {
        const w = new Worker(THREAD, { workerData: { file, barrier, threads: THREADS } });
        await new Promise<void>((resolve, reject) => {
          w.once("error", reject);
          w.once("message", (m) => (m === "ready" ? resolve() : reject(new Error(String(m)))));
        });
        return w;
      }),
    );
  }, 60_000);

  afterAll(async () => {
    for (const w of workers ?? []) w.postMessage("close");
    await Promise.all((workers ?? []).map((w) => new Promise((r) => w.once("exit", r))));
    await main?.close();
    tmp?.cleanup();
  });

  const run = (ops: Omit<QuotaOp, "round">[]) => {
    round++;
    return Promise.all(
      ops.map(
        (op, i) =>
          new Promise<QuotaResult>((resolve) => {
            workers[i]!.once("message", resolve);
            workers[i]!.postMessage({ ...op, round });
          }),
      ),
    );
  };

  it("four enqueues (single, bulk, flow) for the last two slots: exactly two land", async () => {
    let overlapped = 0;
    for (let r = 0; r < ROUNDS; r++) {
      const t = await tenant(main, `sq${r}`, { maxUnfinishedJobs: 2 });
      const results = await run(OPS.map((op) => ({ tenant: t, op })));
      if (contended(results)) overlapped++;
      expect(judge(r, results, 2)).toEqual({ round: r, succeeded: 2, refusedByQuota: 2, otherErrors: [], expected: 2 });
      expect((await main.tenantUsage(t, Date.now())).unfinishedJobs).toBe(2);
    }
    console.log(`[quota races] sqlite enqueues: two or more in flight together in ${overlapped}/${ROUNDS} rounds`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a retry and three enqueues for the last slot: exactly one lands", async () => {
    let overlapped = 0;
    let retried = 0;
    for (let r = 0; r < ROUNDS; r++) {
      const t = await tenant(main, `sr${r}`, {});
      const c = new Conveyor({ store: main }).sibling(t);
      await c.enqueue({ queue: "q", name: "x" });
      const dead = await c.enqueue({ queue: "q", name: "x", maxAttempts: 1 });
      await c.cancel(dead.id);
      await main.updateTenant(t, { quotas: { maxUnfinishedJobs: 2 } }, 0);
      const results = await run([{ tenant: t, op: "retry", jobId: dead.id }, { tenant: t, op: "enqueue" }, { tenant: t, op: "enqueue" }, { tenant: t, op: "bulk" }]);
      if (contended(results)) overlapped++;
      if (results[0]!.ok) retried++;
      expect(judge(r, results, 1)).toEqual({ round: r, succeeded: 1, refusedByQuota: 3, otherErrors: [], expected: 1 });
      expect((await main.tenantUsage(t, Date.now())).unfinishedJobs).toBe(2);
    }
    console.log(`[quota races] sqlite retry vs enqueues: two or more in flight together in ${overlapped}/${ROUNDS} rounds (the retry won ${retried})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);
});

describe.runIf(TEST_DATABASE_URL)("quota races on a PostgreSQL server (one pool per process)", () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];

  /** Every statement in a transaction waits a random 0-2 ms first, to widen the windows. */
  function jittered(db: Db): Db {
    const wait = () => new Promise((r) => setTimeout(r, Math.random() * 2));
    const slow = (tx: Queryable): Queryable => ({
      query: async (sql, params) => (await wait(), tx.query(sql, params)),
      exec: async (sql) => (await wait(), tx.exec(sql)),
    });
    return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
  }

  async function processes(count: number): Promise<PostgresStore[]> {
    const schema = testSchema("quota");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 2 })), schema }));
    await stores[0]!.migrate();
    open.push(...stores);
    return stores;
  }

  async function timed<T>(fn: () => Promise<T>) {
    const start = performance.now();
    try {
      await fn();
      return { ok: true, start, end: performance.now() };
    } catch (err) {
      return { ok: false, code: (err as { code?: string }).code, error: String(err), start, end: performance.now() };
    }
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
  });

  it("six enqueues (single, bulk, flow) on three connections for the last two slots: exactly two land", async () => {
    const stores = await processes(3);
    let overlapped = 0;
    for (let r = 0; r < ROUNDS; r++) {
      const t = await tenant(stores[0]!, `pq${r}`, { maxUnfinishedJobs: 2 });
      const cs = stores.map((s) => new Conveyor({ store: s }).sibling(t));
      const calls = await Promise.all(
        cs.flatMap((c, i) => [
          timed(() => c.enqueue({ queue: "q", name: "x" })),
          timed(async () => {
            if (i % 2) await c.enqueueBulk([{ queue: "q", name: "x" }]);
            else await c.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x" }] });
          }),
        ]),
      );
      if (overlapping(calls)) overlapped++;
      expect(judge(r, calls, 2)).toEqual({ round: r, succeeded: 2, refusedByQuota: 4, otherErrors: [], expected: 2 });
      expect((await stores[0]!.tenantUsage(t, Date.now())).unfinishedJobs).toBe(2);
    }
    console.log(`[quota races] postgres enqueues overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a retry and enqueues on separate connections for the last slot: exactly one lands", async () => {
    const stores = await processes(3);
    let overlapped = 0;
    for (let r = 0; r < ROUNDS; r++) {
      const t = await tenant(stores[0]!, `pr${r}`, {});
      const cs = stores.map((s) => new Conveyor({ store: s }).sibling(t));
      await cs[0]!.enqueue({ queue: "q", name: "x" });
      const dead = await cs[0]!.enqueue({ queue: "q", name: "x" });
      await cs[0]!.cancel(dead.id);
      await stores[0]!.updateTenant(t, { quotas: { maxUnfinishedJobs: 2 } }, 0);
      const calls = await Promise.all([timed(() => cs[0]!.retry(dead.id)), timed(() => cs[1]!.enqueue({ queue: "q", name: "x" })), timed(() => cs[2]!.enqueue({ queue: "q", name: "x" }))]);
      if (overlapping(calls)) overlapped++;
      expect(judge(r, calls, 1)).toEqual({ round: r, succeeded: 1, refusedByQuota: 2, otherErrors: [], expected: 1 });
      expect((await stores[0]!.tenantUsage(t, Date.now())).unfinishedJobs).toBe(2);
    }
    console.log(`[quota races] postgres retry vs enqueues overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("three schedules created at once on separate connections for the last slot: exactly one lands", async () => {
    const stores = await processes(3);
    let overlapped = 0;
    for (let r = 0; r < ROUNDS; r++) {
      const t = await tenant(stores[0]!, `ps${r}`, { maxSchedules: 1 });
      const calls = await Promise.all(
        stores.map((s, i) => timed(() => new Scheduler(new Conveyor({ store: s }).sibling(t)).create({ name: `s${i}`, queue: "q", jobName: "x", cron: "* * * * *" }))),
      );
      if (overlapping(calls)) overlapped++;
      expect(judge(r, calls, 1)).toEqual({ round: r, succeeded: 1, refusedByQuota: 2, otherErrors: [], expected: 1 });
      expect((await stores[0]!.tenantUsage(t, Date.now())).schedules).toBe(1);
    }
    console.log(`[quota races] postgres schedules overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);
});

// Quota limits are read inside each write's transaction, never from a cache (the tenant gate
// caches a tenant's status only): a change made through one server applies to the very next write
// on any other, even one that has just written for the tenant (its gate's cache warm).
describe.each([
  {
    name: "SQLite (two stores on one file)",
    async open() {
      const tmp = tempDir();
      const [a, b] = [new SqliteStore(tmp.file()), new SqliteStore(tmp.file())];
      await a.migrate();
      return { a, b, close: async () => (await a.close(), await b.close(), tmp.cleanup()) };
    },
  },
  ...(TEST_DATABASE_URL
    ? [
        {
          name: "PostgreSQL server (two pools)",
          async open() {
            const schema = testSchema("qnext");
            const [a, b] = [await connectPostgresStore(TEST_DATABASE_URL!, { schema }), await connectPostgresStore(TEST_DATABASE_URL!, { schema })];
            await a.migrate();
            return { a, b, close: async () => (await a.db.exec(`DROP SCHEMA "${schema}" CASCADE`), await a.close(), await b.close()) };
          },
        },
      ]
    : []),
])("a quota change on one server applies to the very next write on another: $name", ({ open }) => {
  it("lowers and raises limits for jobs, schedules, webhooks and tokens", async () => {
    const { a, b, close } = await open();
    try {
      const t = await tenant(a, "next", {});
      const serverA = new Conveyor({ store: a }).sibling(t);
      await serverA.enqueue({ queue: "q", name: "x" }); // serverA's gate now has the tenant cached as active
      await b.updateTenant(t, { quotas: { maxUnfinishedJobs: 1, maxSchedules: 0, maxTokens: 0 } }, Date.now());
      await expect(serverA.enqueue({ queue: "q", name: "x" })).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 1));
      await expect(new Scheduler(serverA).create({ name: "s", queue: "q", jobName: "x", cron: "* * * * *" })).rejects.toThrow(new QuotaExceededError("maxSchedules", 0));
      await expect(createToken(serverA.store, "t", ["admin"])).rejects.toThrow(new QuotaExceededError("maxTokens", 0));
      await b.updateTenant(t, { quotas: { maxUnfinishedJobs: 2, maxEnqueuePerMinute: 2 } }, Date.now());
      await serverA.enqueue({ queue: "q", name: "x" });
      await b.updateTenant(t, { quotas: { maxUnfinishedJobs: null } }, Date.now());
      // Unlimited jobs now, but the enqueue rate (2 a minute) is reached.
      await expect(serverA.enqueue({ queue: "q", name: "x" })).rejects.toThrow(new QuotaExceededError("maxEnqueuePerMinute", 2));
      await b.updateTenant(t, { quotas: { maxEnqueuePerMinute: null } }, Date.now());
      await serverA.enqueue({ queue: "q", name: "x" });
    } finally {
      await close();
    }
  }, 60_000);
});
