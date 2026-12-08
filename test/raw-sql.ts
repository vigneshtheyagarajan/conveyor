// Raw SQL on either backend, behind the store's back: for tests that check what the database
// itself allows, or what the store actually wrote. Table names are written as {jobs}, {queues}...
// and qualified with the schema on PostgreSQL.
import { PostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { Store } from "../src/storage/store.js";

export type RawRow = Record<string, unknown>;

function qualify(store: Store, sql: string): string {
  return store instanceof PostgresStore ? sql.replace(/\{(\w+)\}/g, (_, t: string) => `"${store.schema}".${t}`) : sql.replace(/\{(\w+)\}/g, "$1");
}

/** Run one statement without parameters and return its rows (none for a write). */
export async function raw(store: Store, sql: string): Promise<RawRow[]> {
  const q = qualify(store, sql);
  if (store instanceof SqliteStore) {
    const stmt = store.db.prepare(q);
    return /^\s*(select|with)\b/i.test(q) ? (stmt.all() as RawRow[]) : (stmt.run(), []);
  }
  if (store instanceof PostgresStore) return (await store.db.query(q)).rows;
  throw new Error("raw SQL needs a SqliteStore or a PostgresStore");
}

/** Every tenant-scoped table (migration 11, and group_limits from 13), and the columns a row needs besides its tenant. */
export const TENANT_TABLES: { table: string; columns: string }[] = [
  { table: "jobs", columns: "(id, queue, name, state, run_at, created_at, updated_at) VALUES ('raw-job', 'q', 'x', 'waiting', 0, 0, 0)" },
  { table: "job_dependencies", columns: "(child_id, parent_id, on_failure) VALUES ('guard-child', 'guard-parent', 'fail')" },
  { table: "queues", columns: "(name, created_at, updated_at) VALUES ('raw-queue', 0, 0)" },
  { table: "schedules", columns: "(id, name, queue, job_name, cron, next_run_at, created_at, updated_at) VALUES ('raw-s', 'raw-s', 'q', 'x', '* * * * *', 0, 0, 0)" },
  { table: "webhooks", columns: "(id, url, secret, events, created_at) VALUES ('raw-w', 'https://x.test/', 'whsec_raw', '[\"*\"]', 0)" },
  { table: "flow_events", columns: "(flow_id, event, at) VALUES ('raw-f', 'flow.completed', 0)" },
  { table: "api_tokens", columns: "(id, name, hash, scopes, created_at) VALUES ('raw-t', 'raw', 'raw-hash', '[\"admin\"]', 0)" },
  { table: "group_limits", columns: "(queue, concurrency_key, max_active, created_at, updated_at) VALUES ('q', 'raw-key', 1, 0, 0)" },
];

/**
 * Rewrite the stored group events (group.limit_set, group.limit_removed) to the shape they were
 * written in before the limit was renamed: `maxActive` and `previousMaxActive` for `limit` and
 * `previousLimit`. For tests that replay old events through today's readers.
 */
export async function writeGroupEventsAsBeforeRename(store: Store): Promise<void> {
  await raw(
    store,
    `UPDATE {events} SET data = replace(replace(data, '"previousLimit"', '"previousMaxActive"'), '"limit"', '"maxActive"')
      WHERE type IN ('group.limit_set', 'group.limit_removed')`,
  );
}
