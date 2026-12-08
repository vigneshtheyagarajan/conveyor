// Job logs (docs/job-logs.md): the contract on every backend (SQLite, PGlite, and a PostgreSQL
// server when CONVEYOR_TEST_DATABASE_URL is set), and what is particular to SQLite. The races
// between connections are in job-log-races.test.ts (a server only).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { tenantId } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { tempDir } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { A, describeJobLogContract, expectCountersMatchLines, ROOMY, sized, tenantUsage } from "./job-log-contract.js";
import { makeJob, T } from "./store-contract.js";

describeJobLogContract(sqliteFileSpec);
describeJobLogContract(pgliteSpec());
if (TEST_DATABASE_URL) describeJobLogContract(postgresSpec(TEST_DATABASE_URL));

describe("job logs on SQLite: several connections to one file", () => {
  let tmp: ReturnType<typeof tempDir>;
  const open: SqliteStore[] = [];

  beforeEach(() => {
    tmp = tempDir();
  });
  afterEach(async () => {
    for (const s of open.splice(0)) await s.close();
    tmp.cleanup();
  });

  // The caps are checked by the statement that stores a line, against the counters in the
  // database: what another connection (another process) stored counts, though this one never read it.
  it("a cap holds against lines another connection stored", async () => {
    const file = tmp.file();
    const [one, two] = [new SqliteStore(file), new SqliteStore(file)];
    open.push(one, two);
    await one.migrate();
    await two.migrate();
    await one.insertTenant({ id: A, name: A, status: "active", createdAt: T, updatedAt: T });
    const running = async (store: SqliteStore, queue: string) => {
      const view = store.forTenant(A);
      const job = makeJob({ tenantId: A, queue });
      await view.insertJob(job);
      await view.claimNext({ queues: [queue], workerId: "w", leaseToken: `lease-${queue}`, leaseExpiresAt: T + 60_000, now: T });
      return { view, id: job.id, token: `lease-${queue}` };
    };
    const caps = { ...ROOMY, maxTenantBytes: 1000 };
    const x = await running(one, "x");
    const y = await running(two, "y");
    expect(await x.view.appendJobLogs(x.id, x.token, [sized(600)], caps)).toMatchObject({ stored: 1 });
    expect(await y.view.appendJobLogs(y.id, y.token, [sized(300), sized(200), sized(100)], caps)).toEqual({ attempt: 1, stored: 2, dropped: 1 });
    expect(await x.view.appendJobLogs(x.id, x.token, [sized(64)], caps)).toMatchObject({ stored: 0, dropped: 1 });
    expect(await tenantUsage(one, A)).toBe(1000);
    await expectCountersMatchLines(two);
  });
});

// The locks of appendJobLogs on PostgreSQL, in a fixed order rather than a race: an append is
// paused right after one of its statements (a gate on its connection) while another connection
// does what would conflict, and the test looks at whether that waited. Random races of the same
// things are in job-log-races.test.ts. A real server only: PGlite has one connection, which the
// paused append would hold.
describe.runIf(TEST_DATABASE_URL)("job logs on PostgreSQL: what waits for an append in flight (two connections, in a fixed order)", () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin?.close();
  });

  /**
   * A store whose transactions stop after the first statement matching `at` (once per `pause()`):
   * `reached` resolves when it got there; `release()` lets it go on.
   */
  function gate() {
    let armed: { at: RegExp; reached: () => void; go: Promise<void> } | undefined;
    let release = () => {};
    const wrap = (db: Db): Db => {
      const gated = (tx: Queryable): Queryable => ({
        query: async <R,>(sql: string, params?: readonly unknown[]) => {
          const res = await tx.query<R>(sql, params);
          const a = armed;
          if (a && a.at.test(sql)) {
            armed = undefined;
            a.reached();
            await a.go;
          }
          return res;
        },
        exec: (sql) => tx.exec(sql),
      });
      return { ...db, transaction: (fn) => db.transaction((tx) => fn(gated(tx))) };
    };
    const pause = (at: RegExp) => {
      let reached = () => {};
      const atGate = new Promise<void>((r) => (reached = r));
      const go = new Promise<void>((r) => (release = r));
      armed = { at, reached, go };
      return atGate;
    };
    return { wrap, pause, release: () => release() };
  }

  async function twoConnections() {
    const schema = testSchema("logorder");
    schemas.push(schema);
    const g = gate();
    const paused = new PostgresStore({ db: g.wrap(await connectPg(TEST_DATABASE_URL!, { poolSize: 2 })), schema });
    const other = new PostgresStore({ db: await connectPg(TEST_DATABASE_URL!, { poolSize: 2 }), schema });
    open.push(paused, other);
    await other.migrate();
    await other.insertTenant({ id: A, name: A, status: "active", createdAt: T, updatedAt: T });
    return { g, paused: paused.forTenant(A), other, view: other.forTenant(A) };
  }

  let n = 0;
  async function running(view: TenantStore) {
    const queue = `order-${++n}`;
    const job = makeJob({ tenantId: A, queue, maxAttempts: 5 });
    await view.insertJob(job);
    const token = `lease-${n}`;
    await view.claimNext({ queues: [queue], workerId: "w", leaseToken: token, leaseExpiresAt: T + 60_000, now: T });
    // Its attempt exists already: the append below is not its first.
    await view.appendJobLogs(job.id, token, [sized(100)], ROOMY);
    return { id: job.id, queue, token, leaseExpiresAt: T + 60_000 };
  }

  /** Whether `p` settles within `ms`. */
  const settlesWithin = (p: Promise<unknown>, ms: number) => Promise.race([p.then(() => true, () => true), new Promise<boolean>((r) => setTimeout(() => r(false), ms))]);

  const ends: [string, (other: PostgresStore, view: TenantStore, job: Awaited<ReturnType<typeof running>>) => Promise<unknown>][] = [
    ["completing the job", (_o, v, job) => v.completeJob(job.id, job.token, null, T + 1)],
    ["reaping its lease", (_o, v, job) => v.expireLease({ id: job.id, leaseToken: job.token, leaseExpiresAt: job.leaseExpiresAt, now: T + 70_000, error: "expired", retryAt: T, event: null })],
    ["cancelling the job", (_o, v, job) => v.cancelJob(job.id, T + 1)],
    ["deleting the job", (o, _v, job) => o.db.query(`DELETE FROM "${o.schema}".jobs WHERE id = $1`, [job.id])],
  ];

  it.each(ends)("%s waits for an append that holds the lease, which stores its lines first", async (_what, end) => {
    const { g, paused, other, view } = await twoConnections();
    const job = await running(view);
    // The append has checked and locked the lease, and stops there.
    const atGate = g.pause(/AS held/);
    const appending = paused.appendJobLogs(job.id, job.token, [sized(100), sized(100)], ROOMY);
    await atGate;
    const ending = end(other, view, job);
    expect(await settlesWithin(ending, 300), "the lease ended while an append holding it was in flight").toBe(false);
    g.release();
    expect(await appending).toEqual({ attempt: 1, stored: 2, dropped: 0 });
    await ending;
    // The lease is over now: a later append is refused, and nothing more was stored.
    expect(await view.appendJobLogs(job.id, job.token, [sized(100)], ROOMY)).toBeUndefined();
    const left = await view.listJobLogs(job.id);
    expect(left === undefined ? "deleted" : left.items.length).toBe(_what === "deleting the job" ? "deleted" : 3);
    await expectCountersMatchLines(other);
  });

  it("appends to two jobs of one tenant take turns at the tenant's counter, so the tenant cap holds", async () => {
    const { g, paused, view, other } = await twoConnections();
    const [one, two] = [await running(view), await running(view)];
    const caps = { ...ROOMY, maxTenantBytes: 300 }; // 200 are stored already; room for one more line
    // The first append holds the tenant's counter (its second statement) and stops there.
    const atGate = g.pause(/AS u \(tenant_id, bytes\)/);
    const first = paused.appendJobLogs(one.id, one.token, [sized(100)], caps);
    await atGate;
    const second = view.appendJobLogs(two.id, two.token, [sized(100)], caps);
    expect(await settlesWithin(second, 300), "an append of the same tenant went ahead of the one holding its counter").toBe(false);
    g.release();
    expect(await first).toMatchObject({ stored: 1, dropped: 0 });
    expect(await second).toMatchObject({ stored: 0, dropped: 1 });
    expect(await tenantUsage(other, A)).toBe(300);
  });

  it("a manual retry waits for a prune that holds the finished job; the prune takes only the old attempt, the new one's lines are kept", async () => {
    const { g, paused, other, view } = await twoConnections();
    const job = await running(view); // one line already
    await view.appendJobLogs(job.id, job.token, [sized(100)], ROOMY);
    expect(await view.markDead(job.id, job.token, "boom", T)).toBeDefined();
    // The prune has picked (and locked) the job, and stops there.
    const atGate = g.pause(/ORDER BY j\.finished_at, j\.id LIMIT/);
    const pruning = paused.pruneJobLogs(T + 10 ** 9, T + 1, { jobs: 100, lines: 1000 });
    await atGate;
    const retrying = (async () => {
      expect(await view.retryJob(job.id, T)).toBeDefined();
      const token = "after-the-retry";
      expect(await view.claimNext({ queues: [job.queue], workerId: "w2", leaseToken: token, leaseExpiresAt: T + 60_000, now: T })).toBeDefined();
      return view.appendJobLogs(job.id, token, [sized(100), sized(100), sized(100)], ROOMY);
    })();
    const wentAhead = await settlesWithin(retrying, 300);
    g.release();
    await pruning;
    expect(await retrying).toMatchObject({ attempt: 2, stored: 3 });
    // The old attempt pruned, the new one kept with its lines, numbered after the old ones.
    expect((await view.listJobLogAttempts(job.id))!.map((a) => [a.attempt, a.lines, a.prunedAt === null ? "kept" : "pruned"])).toEqual([
      [1, 2, "pruned"],
      [2, 3, "kept"],
    ]);
    expect((await view.listJobLogs(job.id))!.items.map((l) => l.seq)).toEqual([3, 4, 5]);
    await expectCountersMatchLines(other);
    expect(wentAhead, "the retry went ahead while a prune held the job").toBe(false);
  });

  it("an append of another tenant doesn't wait for it", async () => {
    const { g, paused, other, view } = await twoConnections();
    await other.insertTenant({ id: tenantId("bravo"), name: "bravo", status: "active", createdAt: T, updatedAt: T });
    const mine = await running(view);
    const theirs = other.forTenant(tenantId("bravo"));
    const job = makeJob({ tenantId: theirs.tenantId, queue: "theirs" });
    await theirs.insertJob(job);
    await theirs.claimNext({ queues: ["theirs"], workerId: "w", leaseToken: "theirs", leaseExpiresAt: T + 60_000, now: T });
    const atGate = g.pause(/AS u \(tenant_id, bytes\)/);
    const first = paused.appendJobLogs(mine.id, mine.token, [sized(100)], ROOMY);
    await atGate;
    expect(await settlesWithin(theirs.appendJobLogs(job.id, "theirs", [sized(100)], ROOMY), 2000)).toBe(true);
    g.release();
    await first;
  });
});
