// PostgreSQL specifics that the store contract doesn't cover: the migration runner on PostgreSQL,
// the schema the tables live in, how numbers come back, and the transaction and connection
// handling of the Db layer. On PGlite always, and on a real server when
// CONVEYOR_TEST_DATABASE_URL is set (some tests need real connections and run only there).
import type { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { checksumOf } from "../../src/storage/migrate.js";
import { checkSchemaName, type Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PG_MIGRATIONS } from "../../src/storage/postgres/migrations.js";
import { connectPostgresStore, DEFAULT_SCHEMA, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import type { Job } from "../../src/core/types.js";
import { makeJob, makeQueue, T } from "./store-contract.js";
import { testSchema } from "../pg-schemas.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

/** One backend: how to open a store on a given schema, and a connection for looking around. */
interface Backend {
  name: string;
  open(schema: string): Promise<PostgresStore>;
  /**
   * A store whose own connections have `searchPath` as their search_path (nothing else's does),
   * and a Db on the same database for setting things up. Close the store when done.
   */
  openOnSearchPath(schema: string, searchPath: string): Promise<{ store: PostgresStore; setup: Db; done(): Promise<void> }>;
  /** Not through the store under test. */
  admin: () => Db;
}

const backends: { name: string; setup(): Promise<Backend & { close(): Promise<void> }> }[] = [
  {
    name: "PGlite",
    async setup() {
      const pg: PGlite = await createPGlite();
      const admin = pgliteDb(pg, { shared: true });
      return {
        name: "PGlite",
        open: async (schema) => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema }),
        // PGlite has one connection per instance: this store gets an instance of its own.
        openOnSearchPath: async (schema, searchPath) => {
          const own = await createPGlite();
          const setup = pgliteDb(own, { shared: true });
          const store = new PostgresStore({ db: pgliteDb(own, { shared: true }), schema });
          return { store, setup, done: async () => void (await own.close()) };
        },
        admin: () => admin,
        close: () => pg.close(),
      };
    },
  },
];
if (TEST_DATABASE_URL) {
  backends.push({
    name: "server",
    async setup() {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      return {
        name: "server",
        open: (schema) => connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 4 }),
        // The search_path is a startup option of this pool's connections only.
        openOnSearchPath: async (schema, searchPath) => {
          const url = new URL(TEST_DATABASE_URL!);
          url.searchParams.set("options", `-c search_path=${searchPath}`);
          const store = await connectPostgresStore(url.toString(), { schema, poolSize: 2 });
          return { store, setup: admin, done: async () => {} };
        },
        admin: () => admin,
        close: () => admin.close(),
      };
    },
  });
}

let n = 0;
const freshSchema = () => testSchema("pgdb");

describe.each(backends)("PostgreSQL on $name", ({ setup }) => {
  let b: Backend & { close(): Promise<void> };
  const opened: { store: PostgresStore; schema: string }[] = [];
  const open = async (schema = freshSchema()) => {
    const store = await b.open(schema);
    opened.push({ store, schema });
    return store;
  };
  const rows = async (sql: string, params: unknown[] = []) => (await b.admin().query(sql, params)).rows as Record<string, unknown>[];

  beforeAll(async () => {
    b = await setup();
  }, 120_000);

  afterEach(async () => {
    for (const { store, schema } of opened.splice(0)) {
      await store.close().catch(() => {});
      await b.admin().exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    }
  });

  afterAll(async () => {
    await b.close();
  });

  describe("migrations", () => {
    it("creates the schema, applies the baseline and every later migration, and records each with its checksum", async () => {
      const store = await open();
      const before = Date.now();
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
      const history = await rows(`SELECT version, name, checksum, applied_at FROM "${store.schema}".schema_migrations ORDER BY version`);
      expect(history).toEqual(PG_MIGRATIONS.map((m) => ({ version: m.version, name: m.name, checksum: checksumOf(m.sql), applied_at: expect.any(Number) })));
      expect(history[0]).toMatchObject({ version: 9, name: "baseline" });
      expect(history.at(-1)!.version).toBe(SCHEMA_VERSION);
      for (const h of history) expect(h.applied_at as number).toBeGreaterThanOrEqual(before);
      // Up to date: nothing more is written.
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
      expect(await rows(`SELECT version, applied_at FROM "${store.schema}".schema_migrations ORDER BY version`)).toEqual(
        history.map((h) => ({ version: h.version, applied_at: h.applied_at })),
      );
    });

    it("upgrades a schema an older release left at the baseline (version 9), keeping its tokens and webhooks", async () => {
      const store = await open();
      const later = PG_MIGRATIONS.splice(1);
      try {
        expect(await store.migrate()).toBe(9);
      } finally {
        PG_MIGRATIONS.push(...later);
      }
      await b.admin().query(`INSERT INTO "${store.schema}".api_tokens (id, name, hash, scopes, created_at) VALUES ('t1', 'ops', 'h1', '["admin"]', 5)`);
      await b.admin().query(`INSERT INTO "${store.schema}".webhooks (id, url, secret, events, created_at) VALUES ('w1', 'https://x.test/', 'whsec_x', '["*"]', 5)`);
      const again = await open(store.schema);
      expect(await again.migrate()).toBe(SCHEMA_VERSION);
      expect(await again.findTokenByHash("h1")).toMatchObject({ id: "t1", scopes: ["admin"], expiresAt: null, replacedBy: null });
      expect(await again.forTenant(DEFAULT_TENANT).getWebhook("w1")).toMatchObject({ secret: "whsec_x", previousSecret: null, previousSecretExpiresAt: null });
    });

    it("works in a schema an administrator created beforehand", async () => {
      const schema = freshSchema();
      await b.admin().exec(`CREATE SCHEMA "${schema}"`);
      const store = await open(schema);
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
    });

    it("refuses a schema whose baseline was edited since it was applied, changing nothing", async () => {
      const store = await open();
      await store.migrate();
      await b.admin().query(`UPDATE "${store.schema}".schema_migrations SET checksum = 'edited' WHERE version = 9`);
      const again = await open(store.schema);
      await expect(again.migrate()).rejects.toThrow("migration 9 (baseline) was changed after it was applied");
    });

    it("refuses a schema migrated by a newer release, changing nothing", async () => {
      const store = await open();
      await store.migrate();
      await b.admin().query(`INSERT INTO "${store.schema}".schema_migrations (version, name, checksum, applied_at) VALUES (99, 'future', 'x', 1)`);
      const tables = await rows(`SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`, [store.schema]);
      await expect((await open(store.schema)).migrate()).rejects.toThrow(
        `database schema version 99 is newer than this version of Conveyor supports (${SCHEMA_VERSION}); upgrade Conveyor to open it`,
      );
      expect(await rows(`SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`, [store.schema])).toEqual(tables);
    });

    it("rolls back a migration that fails part-way", async () => {
      const store = await open();
      PG_MIGRATIONS[0]!.sql += "\nCREATE TABLE {{schema}}.half_done (x int);\nSELECT * FROM no_such_table;";
      try {
        await expect(store.migrate()).rejects.toThrow(/no_such_table/);
      } finally {
        PG_MIGRATIONS[0]!.sql = PG_MIGRATIONS[0]!.sql.split("\nCREATE TABLE {{schema}}.half_done")[0]!;
      }
      // Not even the schema is left behind: it was created in the same transaction.
      expect(await rows(`SELECT nspname FROM pg_namespace WHERE nspname = $1`, [store.schema])).toEqual([]);
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
    });
  });

  describe("the schema", () => {
    it("keeps every table in the configured schema, and uses none outside it", async () => {
      const store = await open();
      await store.migrate();
      const mine = await rows(`SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`, [store.schema]);
      expect(mine.map((r) => r.table_name)).toEqual([
        "api_tokens",
        "audit_log",
        "audit_retention",
        "batches",
        "event_consumers",
        "event_sequence",
        "events",
        "flow_events",
        "group_limits",
        "job_archive",
        "job_dependencies",
        "job_events",
        "job_groups",
        "job_log_attempts",
        "job_log_usage",
        "job_logs",
        "jobs",
        "metric_samples",
        "queue_breakers",
        "queues",
        "rate_limit_buckets",
        "schedules",
        "schema_migrations",
        "system_tokens",
        "tenants",
        "webhook_deliveries",
        "webhooks",
        "workers",
      ]);
      expect(store.schema).not.toBe("public");
    });

    // Every table name is qualified, so an application's own "jobs" table, even first on
    // search_path, is never touched.
    it("never touches a table of the same name elsewhere on search_path", async () => {
      const decoy = freshSchema();
      const schema = freshSchema();
      const { store, setup, done } = await b.openOnSearchPath(schema, `${decoy},public`);
      try {
        // For PGlite (its own instance, whose one connection is the store's), set it here.
        if (b.name === "PGlite") await setup.exec(`SET search_path = ${decoy}, public`);
        await setup.exec(`CREATE SCHEMA "${decoy}"; CREATE TABLE "${decoy}".jobs (id int PRIMARY KEY, note text); INSERT INTO "${decoy}".jobs VALUES (1, 'app data');`);
        // Not vacuous: the store's own connection really resolves "jobs" to the decoy.
        const path = (await store.db.query<{ path: string }>("SELECT current_setting('search_path') AS path")).rows[0]!.path;
        expect(path.replaceAll(" ", "")).toBe(`${decoy},public`);
        expect((await store.db.query("SELECT note FROM jobs")).rows).toEqual([{ note: "app data" }]);
        await store.migrate();
        const job = makeJob();
        await store.forTenant(DEFAULT_TENANT).insertJob(job);
        expect(await store.forTenant(DEFAULT_TENANT).getJob(job.id)).toEqual(job);
        expect((await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1, now: T }))?.job.id).toBe(job.id);
        expect((await store.promoteDelayed(T, 10)).jobs).toEqual([]);
        expect(await store.deleteFinishedBefore(T, 10)).toBe(0);
        expect((await setup.query(`SELECT id, note FROM "${decoy}".jobs`)).rows).toEqual([{ id: 1, note: "app data" }]);
        // Nobody else's connections were affected.
        expect((await b.admin().query<{ path: string }>("SELECT current_setting('search_path') AS path")).rows[0]!.path).not.toContain(decoy);
      } finally {
        await store.close();
        await setup.exec(`DROP SCHEMA IF EXISTS "${decoy}" CASCADE; DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        await done();
      }
      // PGlite: this test starts an instance of its own, which takes seconds (more under coverage).
    }, 60_000);

    it("is called conveyor unless configured otherwise", () => {
      expect(DEFAULT_SCHEMA).toBe("conveyor");
      expect(new PostgresStore({ db: b.admin() }).schema).toBe("conveyor");
    });

    it.each(["Conveyor", "1queue", "pg_queue", "my-queue", 'x"; DROP TABLE jobs; --', "", "a".repeat(64), "café"])(
      "refuses the schema name %j before connecting",
      async (name) => {
        expect(() => checkSchemaName(name)).toThrow(`invalid PostgreSQL schema name ${JSON.stringify(name)}`);
        expect(() => new PostgresStore({ db: b.admin(), schema: name })).toThrow("invalid PostgreSQL schema name");
        await expect(connectPostgresStore("postgres://nowhere.invalid/db", { schema: name })).rejects.toThrow("invalid PostgreSQL schema name");
      },
    );

    it.each(["conveyor", "_q", "app_queue_2", "a".repeat(63)])("accepts the schema name %j", (name) => {
      expect(checkSchemaName(name)).toBe(name);
    });
  });

  // The sweep should find nothing in normal operation, so to test it these tests change jobs
  // behind the store's back, as SqliteStore's own tests do.
  describe("reconcileBlocked", () => {
    const edge = (child: Job, parent: Job) => ({ childId: child.id, parentId: parent.id, onFailure: "fail" as const });
    const behindTheStore = (store: PostgresStore, sql: string, params: unknown[]) => b.admin().query(sql.replaceAll("{{jobs}}", `"${store.schema}".jobs`), params);

    it("settles blocked jobs whose dependencies settled without them: released, cancelled (with the cascade), or dependency deleted", async () => {
      const store = await open();
      await store.migrate();
      const [done, dead, gone] = [makeJob(), makeJob(), makeJob()];
      const [released, cancelled, grandchild, orphan] = [makeJob({ state: "blocked" }), makeJob({ state: "blocked" }), makeJob({ state: "blocked" }), makeJob({ state: "blocked" })];
      await store.forTenant(DEFAULT_TENANT).insertJobs([done, dead, gone, released, cancelled, grandchild, orphan], [], [edge(released, done), edge(cancelled, dead), edge(grandchild, cancelled), edge(orphan, gone)]);
      await behindTheStore(store, "UPDATE {{jobs}} SET state = 'completed' WHERE id = $1", [done.id]);
      await behindTheStore(store, "UPDATE {{jobs}} SET state = 'dead', last_error = 'boom' WHERE id = $1", [dead.id]);
      await behindTheStore(store, "DELETE FROM {{jobs}} WHERE id = $1", [gone.id]);

      const res = await store.reconcileBlocked(T, 100);
      expect(res.jobs.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([
        [released.id, "waiting", null],
        [cancelled.id, "cancelled", dead.id],
        [grandchild.id, "cancelled", cancelled.id], // settled by cancelled's cascade, in the same call
        [orphan.id, "cancelled", gone.id],
      ]);
      expect((await store.forTenant(DEFAULT_TENANT).getJob(orphan.id))!.lastError).toBe(`dependency ${gone.id} no longer exists`);
      expect(await store.reconcileBlocked(T, 100)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
    });

    it("handles at most `limit` jobs per call, and records the verdict of a flow it finishes", async () => {
      const store = await open();
      await store.migrate();
      const p = makeJob();
      await store.forTenant(DEFAULT_TENANT).insertJob(p);
      const kids = [makeJob({ state: "blocked", flowId: "f", flowKey: "a" }), makeJob({ state: "blocked", flowId: "f", flowKey: "b" })];
      await store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: kids, dependencies: kids.map((k) => edge(k, p)), events: [] });
      await behindTheStore(store, "UPDATE {{jobs}} SET state = 'cancelled' WHERE id = $1", [p.id]);
      expect((await store.reconcileBlocked(T, 1)).jobs.map((t) => t.job.id)).toEqual([kids[0]!.id]);
      const second = await store.reconcileBlocked(T, 1);
      expect(second.jobs.map((t) => t.job.id)).toEqual([kids[1]!.id]);
      expect(second.flowOutcomes).toEqual([]); // the first call already decided it
      expect(await store.forTenant(DEFAULT_TENANT).getFlowOutcome("f")).toMatchObject({ event: "flow.failed", reason: "cancelled", jobId: kids[0]!.id });
    });
  });

  // A limit set between a claim's first look (outside the transaction) and its transaction:
  // the claim took the queue's lock shared, which doesn't protect a count. It must start again
  // with the exclusive lock, and respect the limit.
  it("a claim that finds a concurrency limit set since its first look starts again and respects it", async () => {
    const store = await open();
    await store.migrate();
    await store.forTenant(DEFAULT_TENANT).updateQueue("q", { concurrency: 0 }, T);
    for (let i = 0; i < 3; i++) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob());
    await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t0", leaseExpiresAt: T + 1, now: T });
    // Right after the claim's first look, someone sets a limit of 1, already reached.
    const db = store.db;
    let injected = 0;
    let transactions = 0;
    const intercepted: Db = {
      ...db,
      transaction: (fn) => (transactions++, db.transaction(fn)),
      query: async (sql, params) => {
        const res = await db.query(sql, params);
        if (sql.includes(" AS due") && injected++ === 0) await b.admin().query(`UPDATE "${store.schema}".queues SET concurrency = 1 WHERE name = 'q'`);
        return res as never;
      },
    };
    const racing = new PostgresStore({ db: intercepted, schema: store.schema });
    expect(await racing.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t1", leaseExpiresAt: T + 1, now: T })).toBeUndefined();
    expect(injected).toBe(1);
    expect(transactions).toBe(2); // the first saw the unprotected limit and ended; the second claimed under the exclusive lock
    expect(await store.forTenant(DEFAULT_TENANT).countActive("q")).toBe(1);
  });

  describe("numbers", () => {
    it("returns bigint, count() and sum() as numbers", async () => {
      const store = await open();
      const [row] = (await store.db.query(`SELECT 9007199254740991::bigint AS big, count(*) AS n, sum(x) AS s FROM (VALUES (1::bigint), (2)) t(x)`)).rows;
      expect(row).toEqual({ big: Number.MAX_SAFE_INTEGER, n: 2, s: 3 });
      await store.migrate();
      const job = makeJob({ runAt: 253402300799999, leaseExpiresAt: 0 });
      await store.forTenant(DEFAULT_TENANT).insertJob(job);
      const raw = (await store.db.query(`SELECT run_at, lease_expires_at, attempts FROM "${store.schema}".jobs`)).rows[0]!;
      expect(raw).toEqual({ run_at: 253402300799999, lease_expires_at: 0, attempts: 0 });
      expect(typeof raw.run_at).toBe("number");
    });

    it("refuses a bigint a JavaScript number can't hold exactly, instead of rounding it", async () => {
      const store = await open();
      await expect(store.db.query("SELECT 9007199254740993::bigint AS big")).rejects.toThrow("int8 value 9007199254740993 is outside JavaScript's safe integer range");
    });
  });

  describe("transactions", () => {
    it("refuses a query on the pool, or a nested transaction, while a transaction is open in the same call", async () => {
      const store = await open();
      await expect(store.db.transaction(async () => store.db.query("SELECT 1"))).rejects.toThrow(
        "a query on the pool while a transaction is open in the same call: use the transaction's client",
      );
      await expect(store.db.transaction(async () => store.db.transaction(async () => 1))).rejects.toThrow("a nested transaction while a transaction is open");
      // Outside a transaction, and in concurrent calls, the pool is fine.
      await Promise.all([store.db.transaction(async (tx) => tx.query("SELECT 1")), store.db.query("SELECT 1")]);
    });

    it("rolls back everything when the function throws", async () => {
      const store = await open();
      await store.migrate();
      const job = makeJob();
      await expect(
        store.db.transaction(async (tx) => {
          await tx.query(`INSERT INTO "${store.schema}".jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ($1, 'q', 'n', 'waiting', 0, 0, 0, 'default')`, [job.id]);
          throw new Error("changed my mind");
        }),
      ).rejects.toThrow("changed my mind");
      expect(await store.forTenant(DEFAULT_TENANT).getJob(job.id)).toBeUndefined();
    });
  });
});

describe.runIf(TEST_DATABASE_URL)("PostgreSQL server only: connections", () => {
  const stores: PostgresStore[] = [];
  let admin: Db;
  const schemas: string[] = [];
  const fresh = () => {
    const s = freshSchema();
    schemas.push(s);
    return s;
  };

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterEach(async () => {
    for (const s of stores.splice(0)) await s.close().catch(() => {});
    for (const s of schemas.splice(0)) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
  });

  afterAll(async () => {
    await admin.close();
  });

  const open = async (schema: string, poolSize: number) => {
    const s = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize });
    stores.push(s);
    return s;
  };

  /** Two stores on one new schema with a two-row table, counting retries per store. */
  async function twoConnections() {
    const schema = fresh();
    await admin.exec(`CREATE SCHEMA "${schema}"; CREATE TABLE "${schema}".t (id int PRIMARY KEY, n int); INSERT INTO "${schema}".t VALUES (1, 0), (2, 0);`);
    const retries: string[] = [];
    const open2 = async () => {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 1, onRetry: (err) => retries.push((err as { code: string }).code) });
      const store = new PostgresStore({ db, schema });
      stores.push(store);
      return db;
    };
    return { schema, retries, a: await open2(), b: await open2() };
  }

  it("runs a transaction that PostgreSQL aborted for a deadlock again, and both finish", async () => {
    const { schema, retries, a, b } = await twoConnections();
    let bothLocked!: () => void;
    const barrier = new Promise<void>((r) => (bothLocked = r));
    let locked = 0;
    // Each locks one row, waits until the other has locked the other row, then wants it.
    const crossing = (db: Db, first: number, second: number) =>
      db.transaction(async (tx) => {
        await tx.query(`UPDATE "${schema}".t SET n = n + 1 WHERE id = $1`, [first]);
        if (++locked === 2) bothLocked();
        await barrier; // on a retry it is already open, so no deadlock the second time
        await tx.query(`UPDATE "${schema}".t SET n = n + 1 WHERE id = $1`, [second]);
        return "done";
      });
    expect(await Promise.all([crossing(a, 1, 2), crossing(b, 2, 1)])).toEqual(["done", "done"]);
    expect(retries).toEqual(["40P01"]); // PostgreSQL aborted exactly one, which ran again
    expect((await admin.query(`SELECT id, n FROM "${schema}".t ORDER BY id`)).rows).toEqual([
      { id: 1, n: 2 },
      { id: 2, n: 2 },
    ]);
  });

  it("runs a transaction that PostgreSQL aborted for a serialization failure again", async () => {
    const { schema, retries, a, b } = await twoConnections();
    let bothRead!: () => void;
    const barrier = new Promise<void>((r) => (bothRead = r));
    let read = 0;
    // Write skew under SERIALIZABLE: each reads the total, then writes based on it.
    const skew = (db: Db, id: number) =>
      db.transaction(async (tx) => {
        await tx.query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        const total = (await tx.query<{ s: number }>(`SELECT sum(n) AS s FROM "${schema}".t`)).rows[0]!.s;
        if (++read === 2) bothRead();
        await barrier;
        await tx.query(`UPDATE "${schema}".t SET n = $1 WHERE id = $2`, [total + 1, id]);
        return total;
      });
    const totals = await Promise.all([skew(a, 1), skew(b, 2)]);
    expect(retries).toEqual(["40001"]);
    // The retried one saw the other's write: the outcome is a serial order.
    expect(totals.toSorted()).toEqual([0, 1]);
  });

  // A backstop for a process that stalls inside a transaction (paused, stuck): the server ends the
  // session and releases its locks, and the pool goes on with a new connection.
  it("ends a session idle inside a transaction for longer than idle_in_transaction_session_timeout", async () => {
    const schema = fresh();
    const store = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 1, idleInTransactionTimeoutMs: 300 });
    stores.push(store);
    await store.migrate();
    const setting = (await store.db.query<{ t: string }>("SELECT current_setting('idle_in_transaction_session_timeout') AS t")).rows[0]!.t;
    expect(setting).toBe("300ms");
    await expect(
      store.db.transaction(async (tx) => {
        await tx.query(`SELECT * FROM "${schema}".jobs FOR UPDATE`);
        await new Promise((r) => setTimeout(r, 800)); // a stall, holding the transaction open
        await tx.query("SELECT 1");
      }),
    ).rejects.toThrow(/idle-in-transaction timeout|terminat|connection error/i);
    // The session is gone, its locks with it; the next call gets a new connection.
    expect((await store.db.query("SELECT 1 AS ok")).rows).toEqual([{ ok: 1 }]);
  });

  it("lets several processes' stores migrate a new schema at the same moment: one applies it, all succeed", async () => {
    const schema = fresh();
    const racers = await Promise.all(Array.from({ length: 6 }, () => open(schema, 1)));
    expect(await Promise.all(racers.map((s) => s.migrate()))).toEqual(racers.map(() => SCHEMA_VERSION));
    // Each migration was applied once (one row each), by whichever process got there first.
    expect((await admin.query(`SELECT version, count(*) AS n FROM "${schema}".schema_migrations GROUP BY version ORDER BY version`)).rows).toEqual(
      PG_MIGRATIONS.map((m) => ({ version: m.version, n: 1 })),
    );
  });

  // With a pool of one connection, a connection that wasn't given back would make the next call
  // wait forever.
  it("gives the connection back after a transaction commits, throws, or fails in SQL", async () => {
    const store = await open(fresh(), 1);
    await store.migrate();
    for (let i = 0; i < 3; i++) {
      await store.db.transaction(async (tx) => tx.query("SELECT 1"));
      await expect(store.db.transaction(async () => Promise.reject(new Error("app error")))).rejects.toThrow("app error");
      await expect(store.db.transaction(async (tx) => tx.query("SELECT * FROM no_such_table"))).rejects.toThrow(/no_such_table/);
      await expect(store.db.transaction(async (tx) => tx.query("SELECT 1/0"))).rejects.toThrow(/division by zero/);
    }
    expect((await store.db.query("SELECT 42 AS n")).rows).toEqual([{ n: 42 }]);
  });

  it("discards a connection that was killed during a transaction, and goes on with a new one", async () => {
    const store = await open(fresh(), 1);
    await store.migrate();
    await expect(
      store.db.transaction(async (tx) => {
        const pid = (await tx.query<{ pid: number }>("SELECT pg_backend_pid() AS pid")).rows[0]!.pid;
        await admin.query("SELECT pg_terminate_backend($1)", [pid]);
        // Let the connection's error arrive while the client is still checked out (this is
        // what a server restart or failover does to a running transaction).
        await new Promise((r) => setTimeout(r, 200));
        await tx.query("SELECT 1");
      }),
    ).rejects.toThrow();
    expect((await store.db.query("SELECT 1 AS ok")).rows).toEqual([{ ok: 1 }]);
    const job = makeJob();
    await store.forTenant(DEFAULT_TENANT).insertJob(job);
    expect(await store.forTenant(DEFAULT_TENANT).getJob(job.id)).toEqual(job);
  });
});
