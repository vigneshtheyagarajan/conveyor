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
}

type SqliteRow = Record<string, unknown>;

function sqliteSchema(store: SqliteStore): Schema {
  const all = (sql: string) => store.db.prepare(sql).all() as SqliteRow[];
  const schema: Schema = { tables: {}, primaryKeys: {}, unique: [], foreignKeys: [] };
  for (const { name } of all("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")) {
    const table = String(name);
    const cols = all(`PRAGMA table_info(${table})`);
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
  schema.unique.sort();
  schema.foreignKeys.sort();
  return schema;
}

async function postgresSchema(store: PostgresStore): Promise<Schema> {
  const q = async (sql: string) => (await store.db.query(sql, [store.schema])).rows as Record<string, unknown>[];
  const schema: Schema = { tables: {}, primaryKeys: {}, unique: [], foreignKeys: [] };
  for (const c of await q(
    `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = $1 ORDER BY table_name, ordinal_position`,
  )) {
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
  schema.unique.sort();
  schema.foreignKeys.sort();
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
  let sqlite: Schema;
  let postgres: Schema;
  let sqliteEventsSql: string;

  beforeAll(async () => {
    const s = new SqliteStore();
    expect(await s.migrate()).toBe(SCHEMA_VERSION);
    sqlite = sqliteSchema(s);
    sqliteEventsSql = String((s.db.prepare("SELECT sql FROM sqlite_master WHERE name = 'events'").get() as { sql: string }).sql);
    await s.close();
    pg = await createPGlite();
    const p = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "parity" });
    expect(await p.migrate()).toBe(SCHEMA_VERSION);
    postgres = await postgresSchema(p);
  }, 120_000);

  afterAll(async () => {
    await pg?.close();
  });

  it("both migration lists end at SCHEMA_VERSION; PostgreSQL starts at a baseline of version 9, then follows SQLite", () => {
    expect(MIGRATIONS.length).toBe(SCHEMA_VERSION);
    expect(PG_MIGRATIONS.map((m) => [m.version, m.baseline ?? false])).toEqual([[9, true], ...Array.from({ length: SCHEMA_VERSION - 9 }, (_, i) => [10 + i, false])]);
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
});
