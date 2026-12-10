// The PostgreSQL baseline must be the schema SQLite reaches at the same version: the same tables,
// columns, nullability, primary keys, unique constraints and foreign keys, with types mapped as
// documented in src/storage/postgres/migrations.ts. A migration added to one backend and not the
// other (or written differently) fails here.
import type { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import { PG_MIGRATIONS } from "../../src/storage/postgres/migrations.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { MAX_TAGS } from "../../src/core/types.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";

interface Column {
  type: string;
  notNull: boolean;
}
interface Schema {
  tables: Record<string, Record<string, Column>>;
  primaryKeys: Record<string, string[]>;
  /** "table(col, col)" plus " partial" for a partial index. */
  unique: string[];
  /** "table.column -> table.column on delete action" */
  foreignKeys: string[];
  /** "table: trigger name" */
  triggers: string[];
  /** The default of each table's tenant_id, as the database reports it (null: none). */
  tenantDefaults: Record<string, string | null>;
}

type SqliteRow = Record<string, unknown>;

function sqliteSchema(store: SqliteStore): Schema {
  const all = (sql: string) => store.db.prepare(sql).all() as SqliteRow[];
  const schema: Schema = { tables: {}, primaryKeys: {}, unique: [], foreignKeys: [], triggers: [], tenantDefaults: {} };
  for (const { name } of all("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")) {
    const table = String(name);
    const cols = all(`PRAGMA table_info(${table})`);
    const tenant = cols.find((c) => c.name === "tenant_id");
    if (tenant) schema.tenantDefaults[table] = tenant.dflt_value === null ? null : String(tenant.dflt_value);
    schema.tables[table] = Object.fromEntries(
      // A PRIMARY KEY column is NOT NULL in PostgreSQL; SQLite only enforces it for INTEGER keys.
      cols.map((c) => [String(c.name), { type: String(c.type).toUpperCase(), notNull: Number(c.notnull) === 1 || Number(c.pk) > 0 }]),
    );
    schema.primaryKeys[table] = cols.filter((c) => Number(c.pk) > 0).sort((a, b) => Number(a.pk) - Number(b.pk)).map((c) => String(c.name));
    for (const idx of all(`PRAGMA index_list(${table})`)) {
      if (Number(idx.unique) !== 1 || idx.origin === "pk") continue;
      const columns = all(`PRAGMA index_info("${String(idx.name)}")`).map((c) => String(c.name));
      schema.unique.push(`${table}(${columns.join(", ")})${Number(idx.partial) === 1 ? " partial" : ""}`);
    }
    for (const fk of all(`PRAGMA foreign_key_list(${table})`)) {
      schema.foreignKeys.push(`${table}.${String(fk.from)} -> ${String(fk.table)}.${String(fk.to)} on delete ${String(fk.on_delete).toLowerCase()}`);
    }
  }
  for (const t of all("SELECT tbl_name, name FROM sqlite_master WHERE type = 'trigger'")) schema.triggers.push(`${String(t.tbl_name)}: ${String(t.name)}`);
  schema.unique.sort();
  schema.foreignKeys.sort();
  schema.triggers.sort();
  return schema;
}

async function postgresSchema(store: PostgresStore): Promise<Schema> {
  const q = async (sql: string) => (await store.db.query(sql, [store.schema])).rows as Record<string, unknown>[];
  const schema: Schema = { tables: {}, primaryKeys: {}, unique: [], foreignKeys: [], triggers: [], tenantDefaults: {} };
  for (const c of await q(
    `SELECT table_name, column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = $1 ORDER BY table_name, ordinal_position`,
  )) {
    if (c.column_name === "tenant_id") schema.tenantDefaults[String(c.table_name)] = c.column_default === null ? null : String(c.column_default);
    (schema.tables[String(c.table_name)] ??= {})[String(c.column_name)] = { type: String(c.data_type), notNull: c.is_nullable === "NO" };
  }
  const indexes = await q(
    `SELECT t.relname AS table_name, i.indisprimary AS primary, i.indpred IS NOT NULL AS partial,
            ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(attnum, n)
                    JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum ORDER BY k.n)::text[] AS columns
       FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace ns ON ns.oid = t.relnamespace
      WHERE ns.nspname = $1 AND i.indisunique`,
  );
  for (const i of indexes) {
    const columns = i.columns as string[];
    if (i.primary) schema.primaryKeys[String(i.table_name)] = columns;
    else schema.unique.push(`${String(i.table_name)}(${columns.join(", ")})${i.partial ? " partial" : ""}`);
  }
  for (const table of Object.keys(schema.tables)) schema.primaryKeys[table] ??= [];
  const actions: Record<string, string> = { a: "no action", r: "restrict", c: "cascade", n: "set null", d: "set default" };
  for (const fk of await q(
    `SELECT t.relname AS table_name, a.attname AS column_name, rt.relname AS ref_table, ra.attname AS ref_column, c.confdeltype AS on_delete
       FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace ns ON ns.oid = t.relnamespace
       JOIN pg_class rt ON rt.oid = c.confrelid
       JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
       JOIN pg_attribute ra ON ra.attrelid = c.confrelid AND ra.attnum = c.confkey[1]
      WHERE ns.nspname = $1 AND c.contype = 'f'`,
  )) {
    schema.foreignKeys.push(`${String(fk.table_name)}.${String(fk.column_name)} -> ${String(fk.ref_table)}.${String(fk.ref_column)} on delete ${actions[String(fk.on_delete)]}`);
  }
  for (const t of await q(
    `SELECT c.relname AS table_name, tg.tgname AS name FROM pg_trigger tg JOIN pg_class c ON c.oid = tg.tgrelid JOIN pg_namespace ns ON ns.oid = c.relnamespace
      WHERE ns.nspname = $1 AND NOT tg.tgisinternal`,
  )) {
    schema.triggers.push(`${String(t.table_name)}: ${String(t.name)}`);
  }
  schema.unique.sort();
  schema.foreignKeys.sort();
  schema.triggers.sort();
  return schema;
}

/** The PostgreSQL type of each SQLite column. INTEGER is bigint unless listed here. */
const INTEGER_AS = {
  boolean: ["queues.paused", "schedules.enabled", "webhooks.enabled"],
  integer: ["jobs.priority", "webhook_deliveries.last_status_code", "schema_migrations.version"],
};

function expectedPgType(table: string, column: string, sqliteType: string): string {
  if (sqliteType === "TEXT") return "text";
  if (sqliteType === "REAL") return "double precision";
  if (sqliteType === "INTEGER") {
    const name = `${table}.${column}`;
    return INTEGER_AS.boolean.includes(name) ? "boolean" : INTEGER_AS.integer.includes(name) ? "integer" : "bigint";
  }
  throw new Error(`no PostgreSQL type for SQLite ${sqliteType} (${table}.${column})`);
}

describe("schema parity: SQLite and PostgreSQL at SCHEMA_VERSION", () => {
  let pg: PGlite;
  let pgStore: PostgresStore;
  let sqlite: Schema;
  let postgres: Schema;
  let sqliteEventsSql: string;
  /** The tag slot indexes (migration 14): name -> [partial, the indexed columns (null: an expression)]. */
  let sqliteTagIndexes: Record<string, [boolean, (string | null)[]]>;
  let pgTagIndexes: Record<string, string>;

  beforeAll(async () => {
    const s = new SqliteStore();
    expect(await s.migrate()).toBe(SCHEMA_VERSION);
    sqlite = sqliteSchema(s);
    sqliteEventsSql = String((s.db.prepare("SELECT sql FROM sqlite_master WHERE name = 'events'").get() as { sql: string }).sql);
    sqliteTagIndexes = Object.fromEntries(
      (s.db.prepare("PRAGMA index_list(jobs)").all() as { name: string; partial: number }[])
        .filter((i) => i.name.startsWith("idx_jobs_tag_"))
        .map((i) => [i.name, [i.partial === 1, (s.db.prepare(`PRAGMA index_info(${i.name})`).all() as { name: string | null }[]).map((c) => c.name)]]),
    );
    await s.close();
    pg = await createPGlite();
    const p = (pgStore = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "parity" }));
    expect(await p.migrate()).toBe(SCHEMA_VERSION);
    postgres = await postgresSchema(p);
    pgTagIndexes = Object.fromEntries(
      (await p.db.query("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'parity' AND indexname LIKE 'idx\\_jobs\\_tag\\_%'")).rows.map((r) => [String(r.indexname), String(r.indexdef)]),
    );
  }, 120_000);

  afterAll(async () => {
    await pg?.close();
  });

  it("both migration lists end at SCHEMA_VERSION; PostgreSQL starts at its version 9 baseline, then has every later version", () => {
    expect(MIGRATIONS.length).toBe(SCHEMA_VERSION);
    const later = Array.from({ length: SCHEMA_VERSION - 9 }, (_, i) => [10 + i, undefined]);
    expect(PG_MIGRATIONS.map((m) => [m.version, m.baseline])).toEqual([[9, true], ...later]);
  });

  it("has the same tables and columns, with the same nullability", () => {
    const shape = (s: Schema) => Object.fromEntries(Object.entries(s.tables).map(([t, cols]) => [t, Object.fromEntries(Object.entries(cols).map(([c, v]) => [c, v.notNull]))]));
    expect(shape(postgres)).toEqual(shape(sqlite));
    // Same column order too, so SELECT * rows line up when comparing by eye.
    for (const table of Object.keys(sqlite.tables)) expect(Object.keys(postgres.tables[table]!)).toEqual(Object.keys(sqlite.tables[table]!));
  });

  it("maps every column's type as documented: times and counts bigint, flags boolean, text text", () => {
    for (const [table, cols] of Object.entries(sqlite.tables)) {
      for (const [column, { type }] of Object.entries(cols)) {
        expect(`${table}.${column}: ${postgres.tables[table]![column]!.type}`).toBe(`${table}.${column}: ${expectedPgType(table, column, type)}`);
      }
    }
  });

  it("has the same primary keys, unique constraints (partial where SQLite's are) and foreign keys", () => {
    expect(postgres.primaryKeys).toEqual(sqlite.primaryKeys);
    // The one difference: SQLite gives an event's position on insert and makes it the row id
    // (CHECK (position = id)), so it is unique through the primary key, without an index of its
    // own (one page less written per commit). PostgreSQL gives positions after commit, in a
    // column with a unique index.
    expect(postgres.unique).toContain("events(position)");
    expect(postgres.unique.filter((u) => u !== "events(position)")).toEqual(sqlite.unique);
    expect(sqliteEventsSql).toContain("CHECK (position = id)");
    expect(postgres.foreignKeys).toEqual(sqlite.foreignKeys);
  });

  it("has the same tag slot indexes (schema version 14): one per tag a job can have, (tenant_id, its k-th tag, id), only over jobs with a k-th tag", () => {
    const names = Array.from({ length: MAX_TAGS }, (_, k) => `idx_jobs_tag_${k}`);
    expect(Object.keys(sqliteTagIndexes).sort()).toEqual(names);
    expect(Object.keys(pgTagIndexes).sort()).toEqual(names);
    for (const [k, name] of names.entries()) {
      expect(sqliteTagIndexes[name]).toEqual([true, ["tenant_id", null, "id"]]);
      expect(pgTagIndexes[name]).toContain(`(tenant_id, (((tags)::json ->> ${k})), id) WHERE (((tags)::json ->> ${k}) IS NOT NULL)`);
    }
  });

  describe("tenants (schema version 11)", () => {
    // (group_limits, schema version 13, is created with its tenant and has the same guards.)
    const TENANT_TABLES = ["api_tokens", "flow_events", "group_limits", "job_dependencies", "jobs", "queues", "schedules", "webhooks"];
    // audit_log has a tenant too, created with it (NOT NULL, and a CHECK against '' on both), and
    // an append-only trigger instead of the per-column ones: no row of it changes at all.
    // The event log's tables (schema version 12) carry a tenant as well: an event's is never empty
    // and never changes (a trigger, like the rows' above); a consumer's may be empty (a system
    // consumer: the metrics folder); folded samples are per tenant (never empty).
    const EVENT_TABLES = ["event_consumers", "events", "metric_samples"];
    // The job archive (schema version 19), batches (21) and the worker registry (22) are created
    // with their tenant (NOT NULL, a CHECK against ''), which for all but the registry never changes
    // (the same trigger as the rows above); the registry is keyed by (tenant_id, id) and has none.
    const ARCHIVE_TABLES = ["job_archive"];
    const BATCH_TABLES = ["batches"];
    const WORKER_TABLES = ["workers"];
    // Job logs (schema version 37): an attempt's row and a tenant's usage carry the tenant, never
    // empty; an attempt's never changes (a trigger). The lines themselves have none: like job_events,
    // each belongs to its job.
    const JOB_LOG_TABLES = ["job_log_attempts", "job_log_usage"];
    // The circuit breakers' state (schema version 41), like the events: a tenant never empty (a
    // CHECK on both) that never changes (a trigger).
    const BREAKER_TABLES = ["queue_breakers"];
    const WITH_TENANT = [...TENANT_TABLES, "audit_log", ...EVENT_TABLES, "rate_limit_buckets", "job_groups", ...ARCHIVE_TABLES, ...BATCH_TABLES, ...WORKER_TABLES, ...JOB_LOG_TABLES, ...BREAKER_TABLES].sort();
    const NOT_EMPTY = WITH_TENANT.filter((t) => t !== "event_consumers");
    const APPEND_ONLY = "audit_log: audit_log_append_only";
    // The other guards, the same on both: the audit log's deletes only by retention (and its
    // cutoff only moving forward), and dependency edges within one tenant.
    // SQLite alone: the high-water mark of the event positions, saved as the newest events are deleted.
    const SQLITE_ONLY = "events: events_high_water";
    // Job logs: lines never change, and the triggers that keep the counters the caps are checked
    // against (a stored line adds to its attempt and tenant; a deleted attempt gives its bytes back).
    const OTHER_GUARDS = [
      APPEND_ONLY,
      "audit_log: audit_log_delete_retained",
      "audit_retention: audit_retention_forward",
      "audit_retention: audit_retention_kept",
      "job_dependencies: job_dependencies_same_tenant",
      "job_dependencies: job_dependencies_same_tenant_update",
      // A job's batch is of its own tenant and never changes (schema version 21).
      "jobs: jobs_batch_immutable",
      "jobs: jobs_batch_same_tenant",
      "job_logs: job_logs_append_only",
      "job_logs: job_logs_counted",
      "job_log_attempts: job_log_attempts_released",
      // Retention: pruning an attempt gives its bytes back to its tenant.
      "job_log_attempts: job_log_attempts_pruned",
      // Metrics: a dropped count adds to the tenant's lifetime totals (and counts a capped job once).
      "job_log_attempts: job_log_attempts_dropped",
    ];

    it("gives tenant_id, NOT NULL, to the same tables on both, and keys them by tenant", () => {
      expect(Object.keys(sqlite.tenantDefaults).sort()).toEqual(WITH_TENANT);
      expect(Object.keys(postgres.tenantDefaults).sort()).toEqual(WITH_TENANT);
      for (const t of WITH_TENANT) expect(sqlite.tables[t]!.tenant_id!.notNull && postgres.tables[t]!.tenant_id!.notNull, t).toBe(true);
      expect(sqlite.primaryKeys.queues).toEqual(["tenant_id", "name"]);
      expect(sqlite.unique).toContain("schedules(tenant_id, name)");
      expect(sqlite.unique).toContain("jobs(tenant_id, queue, unique_key) partial");
      expect(sqlite.primaryKeys.workers).toEqual(["tenant_id", "id"]);
      // No composite (or any) foreign key involves the tenant: both backends stay alike.
      expect([...sqlite.foreignKeys, ...postgres.foreignKeys].filter((fk) => fk.includes("tenant"))).toEqual([]);
    });

    it("guards every tenant-scoped table with the same triggers: no row changes tenant, on either", () => {
      const immutable = (s: Schema) => s.triggers.filter((t) => t.endsWith("_tenant_immutable"));
      expect(immutable(sqlite)).toEqual([...TENANT_TABLES, "events", ...ARCHIVE_TABLES, ...BATCH_TABLES, "job_log_attempts", ...BREAKER_TABLES].sort().map((t) => `${t}: ${t}_tenant_immutable`));
      expect(immutable(postgres)).toEqual(immutable(sqlite));
      // Every trigger is one of these, the audit log's (or SQLite's "required" below): none unaccounted for.
      expect(postgres.triggers).toEqual([...immutable(postgres), ...OTHER_GUARDS].sort());
      expect(sqlite.triggers.filter((t) => OTHER_GUARDS.includes(t))).toEqual([...OTHER_GUARDS].sort());
    });

    it("refuses an empty tenant on both: SQLite's trigger, PostgreSQL's check constraint on every tenant table", async () => {
      const checks = (
        await pgStore.db.query(
          `SELECT c.conname, t.relname FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace ns ON ns.oid = t.relnamespace
            WHERE ns.nspname = 'parity' AND c.contype = 'c' AND c.conname LIKE '%tenant_id_not_empty' ORDER BY t.relname`,
        )
      ).rows.map((r) => `${String(r.relname)}: ${String(r.conname)}`);
      expect(checks).toEqual(NOT_EMPTY.map((t) => `${t}: ${t}_tenant_id_not_empty`));
      expect(sqlite.triggers.filter((t) => t.endsWith("_tenant_required"))).toEqual(TENANT_TABLES.map((t) => `${t}: ${t}_tenant_required`));
    });

    it("leaves no default a write that forgets the tenant could land in", () => {
      // PostgreSQL: the column was added with DEFAULT 'default' to fill existing rows, which was
      // then dropped, so a write without a tenant fails (NOT NULL).
      for (const t of WITH_TENANT) expect(postgres.tenantDefaults[t], t).toBeNull();
      expect(sqlite.tenantDefaults.audit_log).toBeNull();
      // SQLite can't add a NOT NULL column without a default, nor drop one: the tables that got
      // the column in place have the default '', which the "required" trigger refuses. The
      // rebuilt ones (queues, schedules) have none. Every table has the trigger either way.
      for (const t of TENANT_TABLES) expect([null, "''"], t).toContain(sqlite.tenantDefaults[t]);
      expect(sqlite.triggers.filter((t) => t.endsWith("_tenant_required"))).toEqual(TENANT_TABLES.map((t) => `${t}: ${t}_tenant_required`));
      expect(sqlite.triggers).toEqual([...sqlite.triggers.filter((t) => t.endsWith("_tenant_required")), ...sqlite.triggers.filter((t) => t.endsWith("_tenant_immutable")), ...OTHER_GUARDS, SQLITE_ONLY].sort());
    });
  });
});
