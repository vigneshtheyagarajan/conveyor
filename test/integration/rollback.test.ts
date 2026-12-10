// The rollback scripts of the worker registry, retention and fairness migrations (scripts/rollback/42-to-41, 41-to-40, 40-to-36, 36-to-31, 31-to-29, 29-to-28, 28-to-21, 21-to-20, 20-to-17 and 17-to-12.*.sql, docs/upgrading.md
// "Rolling back"): a database at the latest version, with fairness, worker and label data in every new table and column, rolled
// back has exactly the schema of a fresh version 12 database, keeps its jobs and queues, and migrates
// forward to 17 again. On SQLite, PGlite and (with CONVEYOR_TEST_DATABASE_URL) a real server.
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import { PG_MIGRATIONS, withSchema } from "../../src/storage/postgres/migrations.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION, type Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { T } from "./store-contract.js";

const SQLITE_SCRIPT =
  readFileSync(new URL("../../scripts/rollback/42-to-41.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/41-to-40.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/40-to-36.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/36-to-31.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/31-to-29.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/29-to-28.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/28-to-21.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/21-to-20.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/20-to-17.sqlite.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/17-to-12.sqlite.sql", import.meta.url), "utf8");
const PG_SCRIPT =
  readFileSync(new URL("../../scripts/rollback/42-to-41.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/41-to-40.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/40-to-36.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/36-to-31.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/31-to-29.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/29-to-28.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/28-to-21.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/21-to-20.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/20-to-17.postgres.sql", import.meta.url), "utf8") +
  readFileSync(new URL("../../scripts/rollback/17-to-12.postgres.sql", import.meta.url), "utf8");

/** Migrate with only the migrations up to version 12, as the release before the fairness work would. */
async function atVersion12<R>(fn: () => Promise<R>): Promise<R> {
  const sqliteLater = MIGRATIONS.splice(12);
  const pgLater = PG_MIGRATIONS.splice(PG_MIGRATIONS.findIndex((m) => m.version === 13));
  try {
    return await fn();
  } finally {
    MIGRATIONS.push(...sqliteLater);
    PG_MIGRATIONS.push(...pgLater);
  }
}

/** Fairness data in every table and column versions 13-17 added, and jobs and queues that must survive. */
async function useEverything(store: Store): Promise<void> {
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store, clock, config: { leaseMs: 60_000 } });
  await conveyor.updateQueue("emails", { concurrency: 4, rateLimitMax: 10, rateLimitIntervalMs: 1000, groupConcurrency: 1, groupRateLimitMax: 5, groupRateLimitIntervalMs: 60_000, agingMs: 60_000 });
  await conveyor.enqueueBulk(["a", "a", "b", undefined].map((group) => ({ queue: "emails", name: "send", ...(group ? { group } : {}) })));
  const broker = new Broker(conveyor);
  for (let i = 0; i < 3; i++) await broker.claim(["emails"], "w");
  // The worker registry: a registered worker with labels, and a job that requires one.
  await conveyor.registerWorker({ id: "gpu-1", labels: ["gpu"], queues: ["emails"], name: "gpu", concurrency: 2 });
  await conveyor.enqueue({ queue: "emails", name: "render", requiredLabels: ["gpu"] });
  // Job deadlines: a queue default, a job that has expired (in a batch, so that its count is used), and one waiting with a deadline.
  await conveyor.updateQueue("late", { defaultExpireAfterMs: 60_000 });
  await conveyor.createBatch({ name: "late", jobs: [{ queue: "late", name: "x", expireAfterMs: 10 }] });
  await conveyor.enqueue({ queue: "late", name: "y", expireAfterMs: 3_600_000 });
  clock.advance(11);
  await new Maintenance(conveyor).expireOverdue();
  // Concurrency groups: a limit, jobs of the group (one running, one held back), and a schedule with a key.
  await conveyor.setGroupLimit("emails", "customer:1", 1);
  await conveyor.enqueueBulk([1, 2].map(() => ({ queue: "emails", name: "keyed", concurrencyKey: "customer:1" })));
  await broker.claim(["emails"], "w");
  await new Scheduler(conveyor).create({ name: "keyed-nightly", queue: "emails", jobName: "digest", cron: "0 3 * * *", concurrencyKey: "customer:1" });
  // Job tags: tagged jobs, a tagged schedule, and a webhook with a tag filter.
  await conveyor.enqueue({ queue: "emails", name: "tagged", tags: ["customer:1", "vip"] });
  await new Scheduler(conveyor).create({ name: "tagged-nightly", queue: "emails", jobName: "digest", cron: "0 4 * * *", tags: ["nightly"] });
  await store.forTenant(DEFAULT_TENANT).insertWebhook({ id: "hook", url: "https://example.test/h", secret: "s", events: ["*"], queues: [], tags: ["vip"], tagMatch: "any", enabled: true, createdAt: T, previousSecret: null, previousSecretExpiresAt: null });
  // Job logs: a running job with lines (one dropped), and a tenant's own caps.
  await conveyor.enqueue({ queue: "logs", name: "chatty" });
  const logged = (await broker.claim(["logs"], "w"))!;
  await broker.appendLogs(logged.job.id, logged.token, [{ level: "info", message: "hello", at: T }], 1);
  await store.setTenantJobLogCaps(DEFAULT_TENANT, { jobBytes: 100_000 }, T);
}

/** What must survive a rollback: the jobs, and the queue settings version 12 has. */
async function survivors(store: Store) {
  const t = store.forTenant(DEFAULT_TENANT);
  const jobs = (await t.listJobs({ queue: "emails" })).items.map((j) => [j.id, j.state, j.attempts]).sort();
  const q = await t.getQueue("emails");
  return { jobs, settings: q && { concurrency: q.concurrency, rateLimitMax: q.rateLimitMax, rateLimitIntervalMs: q.rateLimitIntervalMs } };
}

describe("rolling back the fairness migrations: SQLite", () => {
  const tmp = tempDir();
  afterAll(() => tmp.cleanup());
  const norm = (sql: unknown) => String(sql ?? "").replace(/\s+/g, " ").replace(/\( /g, "(").replace(/ \)/g, ")").trim();
  const schemaOf = (file: string) => {
    const db = new DatabaseSync(file);
    try {
      const objects = (db.prepare("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name").all() as Record<string, unknown>[]).map((o): Record<string, unknown> => ({ ...o, sql: norm(o.sql) }));
      const columns = objects.filter((o) => o.type === "table").map((o) => [o.name, db.prepare(`PRAGMA table_info(${String(o.name)})`).all()]);
      return { objects, columns, version: (db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version };
    } finally {
      db.close();
    }
  };

  it("gives exactly a fresh version 12 schema, keeps the jobs and queues, and migrates forward again", async () => {
    const fresh = new SqliteStore(tmp.file("fresh12.db"));
    expect(await atVersion12(() => fresh.migrate())).toBe(12);
    await fresh.close();

    const file = tmp.file("rolled.db");
    let store = new SqliteStore(file);
    expect(await store.migrate()).toBe(SCHEMA_VERSION);
    await useEverything(store);
    const before = await survivors(store);
    await store.close();

    const db = new DatabaseSync(file);
    db.exec(SQLITE_SCRIPT);
    db.close();
    expect(schemaOf(file)).toEqual(schemaOf(tmp.file("fresh12.db")));

    store = new SqliteStore(file);
    expect((await store.migrationStatus()).version).toBe(12);
    expect(await store.migrate()).toBe(SCHEMA_VERSION);
    expect(await survivors(store)).toEqual(before);
    // The fairness features work again (from scratch: groups, settings and buckets were dropped).
    const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
    expect(await conveyor.updateQueue("emails", { agingMs: 1000, groupConcurrency: 2 })).toMatchObject({ agingMs: 1000, groupConcurrency: 2 });
    expect((await conveyor.enqueue({ queue: "emails", name: "send", group: "g" })).group).toBe("g");
    await store.close();
  });
});

interface PgTarget {
  name: string;
  prepare(): Promise<void>;
  /** A new store on a new, empty schema. */
  open(): Promise<PostgresStore>;
  teardown(): Promise<void>;
}

function pgliteTarget(): PgTarget {
  let pg: Awaited<ReturnType<typeof createPGlite>>;
  let n = 0;
  return {
    name: "PGlite",
    prepare: async () => void (pg = await createPGlite()),
    open: async () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `rb${++n}` }),
    teardown: async () => pg?.close(),
  };
}

function serverTarget(url: string): PgTarget {
  const opened: PostgresStore[] = [];
  return {
    name: "PostgreSQL (server)",
    prepare: async () => {},
    open: async () => {
      const s = await connectPostgresStore(url, { schema: testSchema("rb"), poolSize: 2 });
      opened.push(s);
      return s;
    },
    teardown: async () => {
      for (const s of opened) {
        await s.db.exec(`DROP SCHEMA IF EXISTS "${s.schema}" CASCADE`);
        await s.close();
      }
    },
  };
}

for (const target of [pgliteTarget(), ...(TEST_DATABASE_URL ? [serverTarget(TEST_DATABASE_URL)] : [])]) {
  describe(`rolling back the fairness migrations: ${target.name}`, () => {
    beforeAll(() => target.prepare(), 60_000);
    afterAll(() => target.teardown());

    /** A schema's columns (not their positions: PostgreSQL keeps a dropped column's slot), indexes, constraints and triggers. */
    async function schemaOf(store: PostgresStore) {
      const q = async (sql: string) => (await store.db.query(sql, [store.schema])).rows.map((r) => JSON.stringify(r).split(`"${store.schema}".`).join("S.").split(`${store.schema}.`).join("S."));
      return {
        columns: (await q(`SELECT table_name, column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = $1`)).sort(),
        indexes: (await q(`SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = $1`)).sort(),
        constraints: (await q(`SELECT t.relname, c.conname, pg_get_constraintdef(c.oid) AS def FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace WHERE n.nspname = $1`)).sort(),
        triggers: (await q(`SELECT c.relname, tg.tgname FROM pg_trigger tg JOIN pg_class c ON c.oid = tg.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND NOT tg.tgisinternal`)).sort(),
      };
    }

    it("gives exactly a fresh version 12 schema, keeps the jobs and queues, and migrates forward again", async () => {
      const fresh = await target.open();
      expect(await atVersion12(() => fresh.migrate())).toBe(12);

      const store = await target.open();
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
      await useEverything(store);
      const before = await survivors(store);
      await store.db.exec(withSchema(PG_SCRIPT, `"${store.schema}"`));
      expect(await schemaOf(store)).toEqual(await schemaOf(fresh));
      expect((await store.migrationStatus()).version).toBe(12);

      expect(await store.migrate()).toBe(SCHEMA_VERSION);
      expect(await survivors(store)).toEqual(before);
      const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
      expect(await conveyor.updateQueue("emails", { agingMs: 1000, groupConcurrency: 2 })).toMatchObject({ agingMs: 1000, groupConcurrency: 2 });
      expect((await conveyor.enqueue({ queue: "emails", name: "send", group: "g" })).group).toBe("g");
    }, 60_000);
  });
}
