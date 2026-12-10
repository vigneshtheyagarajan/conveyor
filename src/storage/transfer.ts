// Moving a database from SQLite to PostgreSQL: `conveyor export` and `conveyor import`.
//
// The export is a stream of JSON lines:
//   1. a header: the format, the source's schema version, and each table's columns;
//   2. one line per row, table by table (parents before children), in primary key order, with the
//      values as stored;
//   3. a footer: each table's row count and a checksum of its content.
// Nothing is held in memory but the row being written or a batch being inserted, so memory stays
// flat however big the database is.
//
// Tenants travel with everything else: the tenants table (status and quotas), system tokens, API
// tokens with their tenant, the audit log (with its details). So do job logs: the lines, each attempt's
// counters and dropped count, and each tenant's usage, which the import checks against the lines (a file
// whose counters don't add up is refused: the caps would be wrong from then on). So do job deadlines (expires_at,
// expire_after_ms), expired jobs and queues' default deadlines, as stored: a job whose deadline
// passed before the import is imported waiting (or delayed) as it was, the claim refuses it, and
// the first sweep expires it. Deadline data no Conveyor can have written is refused
// (deadlineProblem). The import refuses a file with a row whose tenant isn't
// among the file's tenants, and sets the identity sequences (job_events, audit_log) past the
// highest id imported, so the restored database goes on without reusing an id.
//
// The import writes everything into an empty PostgreSQL schema in one transaction, then reads
// every table back and compares its row count and checksum with the export's (computed from the
// source): any difference, or any failure on the way, rolls the whole import back.
//
// Workers and labels: a job's required labels (jobs.required_labels) and a tenant's worker quotas
// (maxWorkers, maxLabelsPerJob) are columns of the tables exported, so they travel with them. The
// worker registry (the workers table) does not: its rows are live processes of the source, which
// can't reach the target, so an imported tenant has no workers until they register with the new
// database (its labelled waiting jobs are listed as unroutable until then). The worker retention
// (config.workerRetentionMs) is a setting of the deployment, not data: the header records the
// exporting process's, and the import reports it, for the target's configuration.
// The import refuses (importing nothing) a job whose labels break the rules (LABEL_PATTERN, at most
// MAX_LABELS, sorted, no duplicates, not empty), a tenant whose quotas are out of range, a job with
// more labels than its tenant's maxLabelsPerJob (the file's, or the target's default), and a
// target with workers registered (they would count against the imported tenants' maxWorkers).
//
// Checksums are of a canonical form of each row (values in column order; booleans as 1/0, since
// SQLite stores them that way), in primary key order (byte order on both sides: SQLite's BINARY
// collation, and "C" in PostgreSQL), so equal content gives equal checksums on both backends.
import { createHash, type Hash } from "node:crypto";
import { checkJobLogLine, JOB_LOG_LINE_OVERHEAD_BYTES, type JobLogInput } from "../core/job-logs.js";
import type { DatabaseSync } from "node:sqlite";
import type { Readable, Writable } from "node:stream";
import { quoteIdent, type Queryable } from "./postgres/db.js";
import type { PostgresStore } from "./postgres/postgres-store.js";
import { SCHEMA_VERSION } from "./store.js";
import { effectiveQuotas, NO_QUOTAS, type QuotaDefaults } from "../core/tenant.js";
import { MAX_LABELS } from "../util/validate.js";
import { checkQuotas, checkStorableTagFilter, checkTagList, effectiveQuota, QUOTA_COLUMNS, requiredLabelsColumn, toQuotas } from "./shared.js";
import type { TagMatch } from "../core/types.js";

export const EXPORT_FORMAT = "conveyor-export";
export const EXPORT_FORMAT_VERSION = 1;

interface TableSpec {
  name: string;
  key: string[];
  /** Columns that are booleans in PostgreSQL (0/1 in SQLite). */
  booleans: string[];
  /** A GENERATED ALWAYS identity column whose values are kept. */
  identity?: string;
  /**
   * Rows the migrations themselves insert (the 'default' tenant): a freshly migrated target
   * counts as empty with only these, and they are replaced by the export's.
   */
  seeded?: { column: string; values: string[] };
  /** What the export reads instead of the table's rows (columns in the table's order). */
  exportSql?: string;
}

/**
 * Every table, in the order rows are written and inserted (so foreign keys are satisfied), but
 * one: queue_breakers, the circuit breakers' state. Their settings travel with the queues (columns
 * of queues); their state doesn't, so every breaker starts closed in the imported database (a
 * breaker with no state row is closed).
 */
export const TABLES: TableSpec[] = [
  { name: "tenants", key: ["id"], booleans: [], seeded: { column: "id", values: ["default"] } },
  { name: "queues", key: ["tenant_id", "name"], booleans: ["paused"] },
  { name: "group_limits", key: ["tenant_id", "queue", "concurrency_key"], booleans: [] },
  { name: "webhooks", key: ["id"], booleans: ["enabled"] },
  { name: "api_tokens", key: ["id"], booleans: [] },
  { name: "system_tokens", key: ["id"], booleans: [] },
  { name: "schedules", key: ["id"], booleans: ["enabled"] },
  // Before jobs (their foreign key); a batch's counts travel as stored, with its jobs.
  { name: "batches", key: ["id"], booleans: [] },
  { name: "jobs", key: ["id"], booleans: [] },
  { name: "job_dependencies", key: ["child_id", "parent_id"], booleans: [] },
  { name: "job_events", key: ["id"], booleans: [], identity: "id" },
  // Job logs. The lines come before their counters: inserting lines fires the trigger that adds
  // them to their attempts and tenants, which finds no counter rows yet and so adds nothing; the
  // counters then arrive with the values they had. (In the other order they would count twice,
  // and the import would fail its checksums.) checkJobLogs verifies them afterwards.
  { name: "job_logs", key: ["job_id", "seq"], booleans: [] },
  { name: "job_log_attempts", key: ["job_id", "attempt"], booleans: [] },
  { name: "job_log_usage", key: ["tenant_id"], booleans: [] },
  { name: "flow_events", key: ["flow_id"], booleans: [] },
  { name: "webhook_deliveries", key: ["id"], booleans: [] },
  { name: "audit_log", key: ["id"], booleans: [], identity: "id" },
  { name: "events", key: ["id"], booleans: [], identity: "id" },
  // SQLite writes its counter only before deleting events (positions are row ids there): the
  // last position given is the higher of it and the newest event. PostgreSQL goes on from it.
  {
    name: "event_sequence",
    key: ["id"],
    booleans: [],
    exportSql: `SELECT 1 AS id, max(COALESCE((SELECT last_position FROM event_sequence WHERE id = 1), 0), COALESCE((SELECT max(position) FROM events), 0)) AS last_position
                 WHERE EXISTS (SELECT 1 FROM event_sequence) OR EXISTS (SELECT 1 FROM events)`,
  },
  // A consumer's cursor and a tenant's samples belong to a tenant ('' is a system consumer).
  { name: "event_consumers", key: ["tenant_id", "name"], booleans: [] },
  { name: "metric_samples", key: ["tenant_id", "name", "queue", "labels", "le"], booleans: [] },
];

/**
 * Exports of an earlier schema version that this release still imports, with the columns added
 * since: each was added by a migration that did nothing else, nullable and without a default, so
 * the export holds everything the target needs and the import leaves those columns NULL. (Exports of
 * any other version are refused: migrate the SQLite database and export it again.)
 */
export const IMPORTABLE_OLDER_EXPORTS: Record<number, { table: string; column: string }[]> = {
  // Migration 42: queue hours. A queue exported without them has none.
  41: [{ table: "queues", column: "hours" }],
};

/** The columns the target has and an export of `schemaVersion` doesn't, for `table`. */
function addedSince(schemaVersion: number, table: string): string[] {
  return (IMPORTABLE_OLDER_EXPORTS[schemaVersion] ?? []).filter((c) => c.table === table).map((c) => c.column);
}

export interface ExportHeader {
  format: typeof EXPORT_FORMAT;
  formatVersion: number;
  schemaVersion: number;
  source: "sqlite";
  exportedAt: number;
  tables: { name: string; columns: string[] }[];
  /** The exporting deployment's settings that concern the data but aren't in it (absent: not known). */
  settings?: ExportSettings;
}

export interface ExportSettings {
  /** How long the registry keeps stale and left workers (config.workerRetentionMs; 0: forever). */
  workerRetentionMs: number;
}

export interface TableSummary {
  rows: number;
  checksum: string;
}

export interface ExportFooter {
  end: true;
  tables: Record<string, TableSummary>;
  /** Jobs that were active (leased to a worker of the source) when exported. */
  activeJobs: number;
}

type Value = string | number | boolean | bigint | null;

/** A row's canonical form for the checksum. */
function canonical(values: Value[], booleanAt: boolean[]): string {
  return JSON.stringify(values.map((v, i) => (v === null ? null : booleanAt[i] ? (v === true || Number(v) === 1 ? 1 : 0) : typeof v === "bigint" ? Number(v) : v)));
}

class TableHasher {
  rows = 0;
  private hash: Hash = createHash("sha256");
  constructor(private booleanAt: boolean[]) {}
  add(values: Value[]): void {
    this.rows++;
    this.hash.update(canonical(values, this.booleanAt) + "\n");
  }
  summary(): TableSummary {
    return { rows: this.rows, checksum: this.hash.digest("hex") };
  }
}

const booleanMask = (spec: TableSpec, columns: string[]) => columns.map((c) => spec.booleans.includes(c));

/** Write one line, waiting when the stream asks to (so memory stays flat with a slow reader). */
async function writeLine(out: Writable, value: unknown): Promise<void> {
  if (!out.write(JSON.stringify(value) + "\n")) await new Promise<void>((resolve) => out.once("drain", resolve));
}

// ---------------------------------------------------------------------------------------------
// Export (SQLite)

/**
 * Stream a SQLite database to `out`. Reads in one read transaction, so the export is one consistent
 * snapshot even while other processes write. The connection must not be used for anything else
 * meanwhile (the CLI opens its own).
 */
export async function exportSqlite(db: DatabaseSync, out: Writable, now = Date.now(), opts: { settings?: ExportSettings } = {}): Promise<ExportFooter> {
  db.exec("BEGIN");
  try {
    const schemaVersion = Number((db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version);
    const tables = TABLES.map((t) => ({ name: t.name, columns: (db.prepare(`PRAGMA table_info(${t.name})`).all() as { name: string }[]).map((c) => c.name) }));
    const missing = tables.filter((t) => t.columns.length === 0).map((t) => t.name);
    if (missing.length > 0) throw new Error(`the SQLite database has no ${missing.join(", ")} table: is it a Conveyor database at schema version ${SCHEMA_VERSION}?`);
    const header: ExportHeader = {
      format: EXPORT_FORMAT,
      formatVersion: EXPORT_FORMAT_VERSION,
      schemaVersion,
      source: "sqlite",
      exportedAt: now,
      tables,
      ...(opts.settings ? { settings: opts.settings } : {}),
    };
    await writeLine(out, header);
    const footer: ExportFooter = { end: true, tables: {}, activeJobs: 0 };
    for (const spec of TABLES) {
      const { columns } = tables.find((t) => t.name === spec.name)!;
      const hasher = new TableHasher(booleanMask(spec, columns));
      const stmt = db.prepare(spec.exportSql ?? `SELECT ${columns.join(", ")} FROM ${spec.name} ORDER BY ${spec.key.join(", ")}`);
      stmt.setReturnArrays?.(true);
      for (const raw of stmt.iterate()) {
        const values = (Array.isArray(raw) ? raw : columns.map((c) => (raw as Record<string, Value>)[c])) as Value[];
        hasher.add(values);
        await writeLine(out, { t: spec.name, r: values });
      }
      footer.tables[spec.name] = hasher.summary();
    }
    footer.activeJobs = Number((db.prepare("SELECT count(*) AS n FROM jobs WHERE state = 'active'").get() as { n: number }).n);
    await writeLine(out, footer);
    return footer;
  } finally {
    db.exec("COMMIT");
  }
}

// ---------------------------------------------------------------------------------------------
// Import (PostgreSQL)

export interface TableCheck {
  table: string;
  source: TableSummary;
  /** What the file held (must equal the source: a damaged or truncated file doesn't). */
  file: TableSummary;
  target: TableSummary;
  ok: boolean;
}

export interface ImportReport {
  header: ExportHeader;
  tables: TableCheck[];
  ok: boolean;
  activeJobs: number;
  /** Waiting jobs that require labels: no worker has registered with the target yet, so none can claim them (they are unroutable until one does). */
  labelledWaitingJobs: number;
}

/** An export that is consistent with itself but can't go into the target as it is (its batches); nothing was imported. */
export class ImportRefused extends Error {
  constructor(message: string) {
    super(`${message}; nothing was imported`);
    this.name = "ImportRefused";
  }
}

/** Thrown when the target's content doesn't match the export; the import was rolled back. */
export class ImportMismatch extends Error {
  constructor(readonly report: ImportReport) {
    super(`the imported data doesn't match the export (${report.tables.filter((t) => !t.ok).map((t) => t.table).join(", ")}); nothing was imported`);
    this.name = "ImportMismatch";
  }
}

/**
 * Read the export's lines one at a time. Lines end at "\n" only (a trailing "\r" is dropped): the
 * export writes every other control character escaped, but U+2028 and U+2029 (which readline would
 * also split on, as of newer Node versions) appear as themselves in a string, e.g. a job log line.
 */
async function* lines(input: Readable): AsyncGenerator<unknown> {
  input.setEncoding("utf8");
  let n = 0;
  let rest = "";
  const parse = (line: string): { value: unknown } | undefined => {
    n++;
    if (line.trim() === "") return undefined;
    try {
      return { value: JSON.parse(line) };
    } catch {
      throw new Error(`line ${n} of the export is not JSON: the file is damaged`);
    }
  };
  for await (const chunk of input) {
    rest += chunk as string;
    let i: number;
    while ((i = rest.indexOf("\n")) >= 0) {
      const line = rest.slice(0, i).replace(/\r$/, "");
      rest = rest.slice(i + 1);
      const parsed = parse(line);
      if (parsed) yield parsed.value;
    }
  }
  const parsed = parse(rest.replace(/\r$/, ""));
  if (parsed) yield parsed.value;
}

function checkHeader(value: unknown): ExportHeader {
  const h = value as ExportHeader;
  if (!h || h.format !== EXPORT_FORMAT) throw new Error("not a Conveyor export (its first line is not an export header)");
  if (h.formatVersion !== EXPORT_FORMAT_VERSION) throw new Error(`export format version ${h.formatVersion} is not supported (this release reads ${EXPORT_FORMAT_VERSION})`);
  if (h.schemaVersion !== SCHEMA_VERSION && !(h.schemaVersion in IMPORTABLE_OLDER_EXPORTS)) {
    throw new Error(
      `the export is of schema version ${h.schemaVersion}, and this release imports version ${SCHEMA_VERSION}: ` +
        (h.schemaVersion < SCHEMA_VERSION ? "migrate the SQLite database first (conveyor migrate --db ...) and export it again" : "use the release that made the export"),
    );
  }
  const names = Array.isArray(h.tables) ? h.tables.map((t) => t?.name) : [];
  const extra = names.filter((n) => !TABLES.some((t) => t.name === n));
  if (extra.length > 0) throw new Error(`the export has tables this release doesn't import (${extra.join(", ")}): the file is damaged or edited`);
  const missing = TABLES.filter((t) => !names.includes(t.name)).map((t) => t.name);
  if (missing.length > 0) throw new Error(`the export's header has no ${missing.join(", ")} table: the file is damaged`);
  return h;
}

/**
 * The target's columns of each table, which must be the export's, in the same order, followed by
 * the columns added since the export's schema version (IMPORTABLE_OLDER_EXPORTS: added at the end).
 */
async function checkColumns(q: Queryable, schema: string, header: ExportHeader): Promise<void> {
  for (const { name, columns } of header.tables) {
    const target = (
      await q.query<{ column_name: string }>("SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", [schema, name])
    ).rows.map((r) => r.column_name);
    if (JSON.stringify(target) !== JSON.stringify([...columns, ...addedSince(header.schemaVersion, name)])) {
      throw new Error(`table ${name} has columns ${target.join(", ")} in the target but ${columns.join(", ")} in the export`);
    }
  }
}

/** Count and checksum a target table, reading it in key order a page at a time (flat memory). */
async function summarizeTarget(q: Queryable, qualified: string, spec: TableSpec, columns: string[]): Promise<TableSummary> {
  const hasher = new TableHasher(booleanMask(spec, columns));
  const keyIdx = spec.key.map((k) => columns.indexOf(k));
  const keyList = spec.key.map(quoteIdent).join(", ");
  let last: Value[] | undefined;
  for (;;) {
    const where = last ? `WHERE (${keyList}) > (${spec.key.map((_, i) => `$${i + 1}`).join(", ")})` : "";
    const page = (await q.query(`SELECT ${columns.map(quoteIdent).join(", ")} FROM ${qualified} ${where} ORDER BY ${keyList} LIMIT 5000`, last ?? [])).rows;
    for (const row of page) hasher.add(columns.map((c) => row[c] as Value));
    if (page.length < 5000) return hasher.summary();
    const lastRow = page.at(-1)!;
    last = keyIdx.map((i) => lastRow[columns[i]!] as Value);
  }
}

/**
 * The checks of what job deadlines (schema version 13) added, per row: a file with deadline data
 * that Conveyor can't have written is refused, as inconsistent, before anything is kept. Returns
 * what is wrong with the row, or undefined. A job without a deadline passes as it always has.
 *
 * - jobs: expires_at a whole number or null; expire_after_ms null or a whole number of at least 1;
 *   an expired job has a deadline and no worker or lease; a waiting or delayed job with a relative
 *   deadline has its deadline, after its run time (every transition that makes a job runnable sets
 *   it so); a blocked one has none yet. (An absolute deadline can legitimately be at or before the
 *   run time: a retry scheduled past it. Such a job is imported as it is, and expires.)
 * - queues: default_expire_after_ms a whole number, 0 or more.
 * - audit_log: details null or JSON text.
 */
export function deadlineProblem(table: string, columns: string[], r: Value[]): string | undefined {
  const at = (name: string) => {
    const i = columns.indexOf(name);
    return i < 0 ? undefined : r[i];
  };
  const whole = (v: Value | undefined) => typeof v === "number" && Number.isSafeInteger(v);
  if (table === "jobs") {
    const state = at("state");
    const expiresAt = at("expires_at") ?? null;
    const expireAfterMs = at("expire_after_ms") ?? null;
    if (expiresAt !== null && !whole(expiresAt)) return `expires_at ${JSON.stringify(expiresAt)} is not a whole number of ms`;
    if (expireAfterMs !== null && !(whole(expireAfterMs) && (expireAfterMs as number) >= 1)) return `expire_after_ms ${JSON.stringify(expireAfterMs)} is not a whole number of ms of at least 1`;
    if (state === "expired") {
      if (expiresAt === null) return "it is expired but has no deadline";
      if ((at("worker_id") ?? null) !== null || (at("lease_token") ?? null) !== null) return "it is expired but has a worker or a lease";
    }
    if (expireAfterMs !== null && (state === "waiting" || state === "delayed")) {
      if (expiresAt === null) return `it is ${state} with a relative deadline (expire_after_ms) but no expires_at`;
      if ((expiresAt as number) <= (at("run_at") as number)) return `it is ${state} with a relative deadline that is not after its run time`;
    }
    if (expireAfterMs !== null && state === "blocked" && expiresAt !== null) return "it is blocked with a relative deadline already counted (expires_at is set only once it is released)";
  }
  if (table === "queues") {
    const d = at("default_expire_after_ms");
    if (d !== undefined && !(whole(d) && (d as number) >= 0)) return `default_expire_after_ms ${JSON.stringify(d)} is not a whole number of ms of 0 or more`;
  }
  if (table === "audit_log") {
    const details = at("details") ?? null;
    if (details !== null) {
      try {
        if (typeof details !== "string") throw new Error();
        JSON.parse(details);
      } catch {
        return "its details are not JSON";
      }
    }
  }
  return undefined;
}

/**
 * Check a row's tags as the stores check them on every insert (docs/tags.md, "Abuse and limits"):
 * a job's and a schedule's tags (checkTagList: the tag rules, at most MAX_TAGS, no repeats), a
 * webhook's tag filter (checkStorableTagFilter). The database would take anything in these text
 * columns; an export of a database written outside Conveyor, or an edited file, could hold tags no
 * path of Conveyor accepts, which the tag indexes and filters don't expect. Refused, naming the row.
 */
function checkImportedRow(table: string, columns: string[], row: Value[]): void {
  if (table !== "jobs" && table !== "schedules" && table !== "webhooks") return;
  const id = String(row[columns.indexOf("id")]);
  const at = columns.indexOf("tags");
  try {
    const raw = at >= 0 ? row[at] : "[]";
    let tags: unknown;
    try {
      tags = typeof raw === "string" ? JSON.parse(raw) : raw;
    } catch {
      throw new Error("tags is not a JSON array");
    }
    if (!Array.isArray(tags) || tags.some((t) => typeof t !== "string")) throw new Error("tags is not a JSON array of strings");
    if (table === "webhooks") {
      const m = columns.indexOf("tag_match");
      checkStorableTagFilter({ id, tags: tags as string[], tagMatch: (m >= 0 ? row[m] : "all") as TagMatch });
    } else checkTagList(tags as string[], `${table === "jobs" ? "job" : "schedule"} ${id}`);
  } catch (err) {
    throw new Error(`the export has a ${table} row (${id}) whose tags no path of Conveyor accepts: ${(err as Error).message}; nothing was imported`);
  }
}

/** Insert one table's batch of rows. */
async function insertBatch(q: Queryable, qualified: string, spec: TableSpec, columns: string[], rows: Value[][]): Promise<void> {
  const boolAt = booleanMask(spec, columns);
  const params: unknown[] = [];
  const tuples = rows.map((r) => `(${r.map((v, i) => (params.push(v === null ? null : boolAt[i] ? Number(v) === 1 : v), `$${params.length}`)).join(", ")})`);
  const overriding = spec.identity ? " OVERRIDING SYSTEM VALUE" : "";
  try {
    await q.query(`INSERT INTO ${qualified} (${columns.map(quoteIdent).join(", ")})${overriding} VALUES ${tuples.join(", ")}`, params);
  } catch (err) {
    const keys = rows.map((r) => spec.key.map((k) => r[columns.indexOf(k)]).join("/"));
    throw new Error(`could not import ${spec.name} rows ${keys[0]} .. ${keys.at(-1)}: ${(err as Error).message}`, { cause: err });
  }
}

/**
 * The batches as imported, checked before the import commits (a refusal rolls it all back):
 * - Each batch's counts against its jobs: every unfinished and dead job is counted exactly; a
 *   finished batch may count more completed and cancelled jobs than are left (retention removes
 *   those, and the counts keep them), an unfinished one may not (retention never touches its jobs).
 * - Each tenant's batches against its batch quotas (its own, or the importing deployment's
 *   defaults): open batches against maxOpenBatches, and each open batch's jobs against
 *   maxJobsPerBatch. Importing more than a quota allows is refused rather than letting the tenant
 *   start over its limits.
 */
async function checkBatches(tx: Queryable, qualified: (name: string) => string, defaults: QuotaDefaults): Promise<void> {
  const count = (st: string) => `COALESCE(s.${st}, 0)`;
  const bad = (
    await tx.query<{ tenant_id: string; id: string; state: string }>(
      `WITH s AS (
         SELECT tenant_id, batch_id,
                count(*) FILTER (WHERE state = 'blocked') AS blocked, count(*) FILTER (WHERE state = 'delayed') AS delayed,
                count(*) FILTER (WHERE state = 'waiting') AS waiting, count(*) FILTER (WHERE state = 'active') AS active,
                count(*) FILTER (WHERE state = 'completed') AS completed, count(*) FILTER (WHERE state = 'dead') AS dead,
                count(*) FILTER (WHERE state = 'cancelled') AS cancelled
           FROM ${qualified("jobs")} WHERE batch_id IS NOT NULL GROUP BY tenant_id, batch_id)
       SELECT b.tenant_id, b.id, b.state FROM ${qualified("batches")} b LEFT JOIN s ON s.tenant_id = b.tenant_id AND s.batch_id = b.id
        WHERE ${count("blocked")} <> b.jobs_blocked OR ${count("delayed")} <> b.jobs_delayed OR ${count("waiting")} <> b.jobs_waiting
           OR ${count("active")} <> b.jobs_active OR ${count("dead")} <> b.jobs_dead
           OR ${count("completed")} > b.jobs_completed OR ${count("cancelled")} > b.jobs_cancelled
           OR (b.state IN ('open', 'running') AND (${count("completed")} <> b.jobs_completed OR ${count("cancelled")} <> b.jobs_cancelled))
        ORDER BY b.tenant_id, b.id LIMIT 1`,
    )
  ).rows[0];
  if (bad) throw new ImportRefused(`the counts of batch ${bad.id} (tenant ${bad.tenant_id}, ${bad.state}) don't match its jobs in the export: the file is inconsistent`);
  const tenants = (
    await tx.query<{ id: string; max_open_batches: number | null; max_jobs_per_batch: number | null; open: number; largest: number }>(
      `SELECT t.id, t.max_open_batches, t.max_jobs_per_batch,
              (SELECT count(*) FROM ${qualified("batches")} b WHERE b.tenant_id = t.id AND b.state IN ('open', 'running'))::bigint AS open,
              (SELECT COALESCE(max(b.jobs_blocked + b.jobs_delayed + b.jobs_waiting + b.jobs_active + b.jobs_completed + b.jobs_dead + b.jobs_cancelled), 0)
                 FROM ${qualified("batches")} b WHERE b.tenant_id = t.id AND b.state IN ('open', 'running'))::bigint AS largest
         FROM ${qualified("tenants")} t ORDER BY t.id`,
    )
  ).rows;
  for (const t of tenants) {
    const q = effectiveQuotas({ ...NO_QUOTAS, maxOpenBatches: t.max_open_batches === null ? null : Number(t.max_open_batches), maxJobsPerBatch: t.max_jobs_per_batch === null ? null : Number(t.max_jobs_per_batch) }, defaults);
    if (q.maxOpenBatches !== null && Number(t.open) > q.maxOpenBatches) {
      throw new ImportRefused(`tenant ${t.id} would have ${Number(t.open)} open batches, over its maxOpenBatches quota (${q.maxOpenBatches})`);
    }
    if (q.maxJobsPerBatch !== null && Number(t.largest) > q.maxJobsPerBatch) {
      throw new ImportRefused(`tenant ${t.id} would have an open batch of ${Number(t.largest)} jobs, over its maxJobsPerBatch quota (${q.maxJobsPerBatch})`);
    }
  }
}

/**
 * The job logs' counters must be what their lines add up to, as the store keeps them: each line's
 * size is what its text makes, each line has its attempt, each attempt not pruned counts exactly
 * its lines (in all and per level) and their bytes, a pruned attempt has no lines left, each
 * attempt belongs to its job's tenant, each tenant's usage is its unpruned attempts' bytes, and no
 * line's seq is past what its job's attempts have counted (the next line's seq comes from them).
 * Otherwise the caps would be checked against wrong numbers from then on. Throws, naming the
 * first few problems; the import's transaction then rolls everything back.
 */
export async function checkJobLogs(q: Queryable, qualified: (table: string) => string): Promise<void> {
  const [logs, attempts, usage, jobs] = ["job_logs", "job_log_attempts", "job_log_usage", "jobs"].map(qualified);
  const problems = (
    await q.query<{ problem: string }>(
      `SELECT 'line ' || l.job_id || '#' || l.seq || ' has size ' || l.bytes || ', but its text makes ' || ($1::bigint + octet_length(l.message) + COALESCE(octet_length(l.fields), 0)) AS problem
         FROM ${logs} l WHERE l.bytes <> $1::bigint + octet_length(l.message) + COALESCE(octet_length(l.fields), 0)
       UNION ALL
       SELECT 'line ' || l.job_id || '#' || l.seq || ' has no attempt ' || l.attempt
         FROM ${logs} l WHERE NOT EXISTS (SELECT 1 FROM ${attempts} a WHERE a.job_id = l.job_id AND a.attempt = l.attempt)
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' counts ' || a.lines || ' lines of ' || a.bytes || ' bytes, but has ' || c.n || ' of ' || c.b
         FROM ${attempts} a CROSS JOIN LATERAL (SELECT count(*) AS n, COALESCE(sum(l.bytes), 0) AS b FROM ${logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt) c
        WHERE a.pruned_at IS NULL AND (a.lines <> c.n OR a.bytes <> c.b)
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' was pruned, but ' || c.n || ' of its lines are left'
         FROM ${attempts} a CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt) c
        WHERE a.pruned_at IS NOT NULL AND c.n > 0
       UNION ALL
       SELECT 'line ' || l.job_id || '#' || l.seq || ' is past the ' || COALESCE(c.n, 0) || ' lines its job''s attempts have counted'
         FROM ${logs} l LEFT JOIN (SELECT job_id, sum(lines) AS n FROM ${attempts} GROUP BY job_id) c ON c.job_id = l.job_id
        WHERE l.seq > COALESCE(c.n, 0)
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' counts ' || a.debug_lines || '/' || a.info_lines || '/' || a.warn_lines || '/' || a.error_lines
              || ' lines per level (debug/info/warn/error), but has ' || c.d || '/' || c.i || '/' || c.w || '/' || c.e
         FROM ${attempts} a CROSS JOIN LATERAL (
           SELECT count(*) FILTER (WHERE l.level = 'debug') AS d, count(*) FILTER (WHERE l.level = 'info') AS i,
                  count(*) FILTER (WHERE l.level = 'warn') AS w, count(*) FILTER (WHERE l.level = 'error') AS e
             FROM ${logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt) c
        WHERE a.pruned_at IS NULL AND (a.debug_lines, a.info_lines, a.warn_lines, a.error_lines) <> (c.d, c.i, c.w, c.e)
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' has ' || a.dropped || ' dropped lines'
         FROM ${attempts} a WHERE a.dropped < 0
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' is of tenant ' || a.tenant_id || ', its job of ' || j.tenant_id
         FROM ${attempts} a JOIN ${jobs} j ON j.id = a.job_id WHERE j.tenant_id <> a.tenant_id
       UNION ALL
       SELECT 'attempt ' || a.job_id || '/' || a.attempt || ' has ' || a.capped || ' lines refused by a cap but only ' || a.dropped || ' dropped'
         FROM ${attempts} a WHERE a.capped > a.dropped
       UNION ALL
       SELECT 'tenant ' || u.tenant_id || ' counts ' || u.lines || ' log lines kept, ' || u.dropped_total || ' dropped, ' || u.pruned_total || ' pruned and ' || u.capped_jobs
              || ' capped jobs, but its attempts have ' || s.kept || ', at least ' || s.dropped || ', ' || s.pruned || ' and ' || s.capped
         FROM ${usage} u CROSS JOIN LATERAL (
           SELECT COALESCE(sum(a.lines) FILTER (WHERE a.pruned_at IS NULL), 0) AS kept, COALESCE(sum(a.dropped), 0) AS dropped,
                  COALESCE(sum(a.lines) FILTER (WHERE a.pruned_at IS NOT NULL), 0) AS pruned, count(DISTINCT a.job_id) FILTER (WHERE a.capped > 0) AS capped
             FROM ${attempts} a WHERE a.tenant_id = u.tenant_id) s
        WHERE u.lines <> s.kept OR u.dropped_total < s.dropped OR u.pruned_total < s.pruned OR u.capped_jobs < s.capped
       UNION ALL
       SELECT 'tenant ' || COALESCE(u.tenant_id, s.tenant_id) || ' uses ' || COALESCE(u.bytes, 0) || ' bytes of logs, but its attempts have ' || COALESCE(s.bytes, 0)
         FROM ${usage} u FULL JOIN (SELECT tenant_id, sum(bytes) AS bytes FROM ${attempts} WHERE pruned_at IS NULL GROUP BY tenant_id) s ON s.tenant_id = u.tenant_id
        WHERE COALESCE(u.bytes, 0) <> COALESCE(s.bytes, 0)
       LIMIT 5`,
      [JOB_LOG_LINE_OVERHEAD_BYTES],
    )
  ).rows.map((r) => r.problem);
  if (problems.length > 0) throw new Error(`the export's job logs don't add up (${problems.join("; ")}): the file is inconsistent; nothing was imported`);
}

/**
 * A job_logs row of an export, checked as every append checks a line (checkJobLogLine: level,
 * message, fields, time), so an import can't bring in a line no append would have stored: a
 * known level, a message without NUL (appends replace it), fields that are null or a JSON object of
 * at most 16 scalar fields with valid names, and a time in whole ms. Throws, naming the line.
 */
function checkImportedLogLine(row: Value[], columns: string[]): void {
  const col = (name: string) => row[columns.indexOf(name)];
  const where = `job log line ${String(col("job_id"))}#${String(col("seq"))}`;
  const refuse = (why: string) => {
    throw new Error(`the export's ${where} is not a line an append would store (${why}): the file is inconsistent; nothing was imported`);
  };
  const message = col("message");
  if (typeof message === "string" && message.includes("\0")) refuse("its message has a NUL character");
  const rawFields = col("fields");
  let fields: unknown = null;
  if (rawFields !== null) {
    if (typeof rawFields !== "string") refuse("its fields are not JSON text");
    try {
      fields = JSON.parse(rawFields as string);
    } catch {
      refuse("its fields are not JSON");
    }
    if (fields === null || typeof fields !== "object" || Array.isArray(fields) || Object.keys(fields as object).length === 0) refuse("its fields are not an object with fields (none is null)");
  }
  const at = col("at");
  try {
    checkJobLogLine({ level: col("level"), message, fields, at } as JobLogInput);
  } catch (err) {
    refuse((err as Error).message);
  }
}

/**
 * Import an export into `store`'s schema, which must be empty (it is migrated first if it doesn't
 * exist yet). One transaction: the tables are locked against other writers, filled, checked
 * against the export, and committed only if everything matches. With `verifyOnly`, nothing is
 * written: the target's current content is compared with the export.
 */
export interface ImportOptions {
  /** Compare only: write nothing. */
  verifyOnly?: boolean;
  /**
   * The importing deployment's quota defaults (quotaDefaults(config): the batch quotas, maxWorkers,
   * maxLabelsPerJob): a tenant that sets none of its own is held to these. None given: only the
   * tenants' own quotas apply (and a job can have at most MAX_LABELS labels).
   */
  quotaDefaults?: QuotaDefaults;
  /** The same as quotaDefaults. */
  defaults?: QuotaDefaults;
}

export async function importPostgres(store: PostgresStore, input: Readable, opts: ImportOptions = {}): Promise<ImportReport> {
  const it = lines(input)[Symbol.asyncIterator]();
  const first = await it.next();
  const header = checkHeader(first.value);
  if (!opts.verifyOnly) {
    const status = await store.migrationStatus();
    if (status.version === 0) await store.migrate();
  }
  const status = await store.migrationStatus();
  if (status.error) throw new Error(status.error);
  if (header.schemaVersion === SCHEMA_VERSION && status.version !== header.schemaVersion) {
    throw new Error(`the target schema is at version ${status.version} and the export at ${header.schemaVersion}: they must be the same`);
  }
  if (header.schemaVersion !== SCHEMA_VERSION && status.version !== SCHEMA_VERSION) {
    throw new Error(`the target schema is at version ${status.version}; an export of version ${header.schemaVersion} is imported into version ${SCHEMA_VERSION}`);
  }
  const columnsOf = new Map(header.tables.map((t) => [t.name, t.columns]));
  const qualified = (name: string) => `${quoteIdent(store.schema)}.${quoteIdent(name)}`;

  const run = async (tx: Queryable): Promise<ImportReport> => {
    // The one transaction that waits on something other than the database between statements:
    // it reads the export as it goes (streaming). A slow input (a pipe) must not trip the
    // idle-in-transaction backstop, so it is off for this transaction.
    if (!opts.verifyOnly) await tx.query("SET LOCAL idle_in_transaction_session_timeout = 0");
    await checkColumns(tx, store.schema, header);
    if (!opts.verifyOnly) {
      // No other writer until this commits; and the target must be empty.
      // The worker registry too, though it isn't imported: a worker registered with the target
      // would claim imported jobs before the import is checked, and count against the imported
      // tenants' maxWorkers (which the file's workers, none, can't be over).
      await tx.exec(`LOCK TABLE ${[...TABLES.map((t) => t.name), "workers"].map(qualified).join(", ")} IN SHARE ROW EXCLUSIVE MODE`);
      const workers = (await tx.query<{ n: number }>(`SELECT count(*) AS n FROM ${qualified("workers")}`)).rows[0]!.n;
      if (workers > 0) {
        throw new Error(
          `the target is not empty: ${store.schema}.workers has ${workers} rows (workers registered with it, which would count against the imported tenants' maxWorkers). ` +
            "Stop them, and import only into an empty schema",
        );
      }
      for (const spec of TABLES) {
        const own = spec.seeded ? ` WHERE ${quoteIdent(spec.seeded.column)} <> ALL($1::text[])` : "";
        const n = (await tx.query<{ n: number }>(`SELECT count(*) AS n FROM ${qualified(spec.name)}${own}`, spec.seeded ? [spec.seeded.values] : [])).rows[0]!.n;
        if (n > 0) throw new Error(`the target is not empty: ${store.schema}.${spec.name} has ${n} rows. Import only into an empty schema`);
      }
      // What the migrations inserted is replaced by the export's rows (the source has them too).
      for (const spec of TABLES) if (spec.seeded) await tx.exec(`DELETE FROM ${qualified(spec.name)}`);
    }
    const fileHashers = new Map(TABLES.map((spec) => [spec.name, new TableHasher(booleanMask(spec, columnsOf.get(spec.name)!))]));
    let footer: ExportFooter | undefined;
    let batch: Value[][] = [];
    let batchTable: string | undefined;
    let batchBytes = 0;
    const flush = async () => {
      if (batch.length > 0 && !opts.verifyOnly) {
        const spec = TABLES.find((t) => t.name === batchTable)!;
        await insertBatch(tx, qualified(spec.name), spec, columnsOf.get(spec.name)!, batch);
      }
      batch = [];
      batchBytes = 0;
    };
    const seen: string[] = [];
    // The file's tenants (their rows come first): every row with a tenant must name one of them.
    // Nothing in the schema ties tenant_id to tenants (no foreign key, for SQLite's sake), so an
    // export of an inconsistent database, or an edited file, is refused here.
    const tenants = new Set<string>();
    const tenantAt = new Map(header.tables.map((t) => [t.name, t.columns.indexOf(t.name === "tenants" ? "id" : "tenant_id")]));
    // Each tenant's label limit (its maxLabelsPerJob, or the target's default), and each job's
    // labels checked against it and against the rules (as a job is stored: requiredLabelsColumn).
    const labelLimit = new Map<string, number>();
    const quotaAt = Object.entries(QUOTA_COLUMNS).map(([name, column]) => [name, columnsOf.get("tenants")!.indexOf(column)] as const);
    const jobColumns = columnsOf.get("jobs")!;
    const jobIdAt = jobColumns.indexOf("id");
    const jobStateAt = jobColumns.indexOf("state");
    const labelsAt = jobColumns.indexOf("required_labels");
    let labelledWaitingJobs = 0;
    const checkTenant = (r: Value[], tenant: string) => {
      const row = Object.fromEntries(quotaAt.filter(([, at]) => at >= 0).map(([name, at]) => [QUOTA_COLUMNS[name as keyof typeof QUOTA_COLUMNS], r[at]]));
      const quotas = { ...NO_QUOTAS, ...toQuotas(row) };
      try {
        checkQuotas(quotas);
      } catch (err) {
        throw new Error(`tenant ${JSON.stringify(tenant)} in the export has a quota out of range (${(err as Error).message}); nothing was imported`);
      }
      labelLimit.set(tenant, effectiveQuota(quotas, "maxLabelsPerJob", opts.quotaDefaults ?? opts.defaults)!);
    };
    const checkJob = (r: Value[], tenant: string) => {
      const stored = labelsAt >= 0 ? r[labelsAt] : null;
      if (stored === null || stored === undefined) return;
      const id = String(r[jobIdAt]);
      let labels: unknown;
      try {
        labels = typeof stored === "string" ? JSON.parse(stored) : undefined;
      } catch {
        labels = undefined;
      }
      const bad = (why: string) => new Error(`job ${id} of tenant ${JSON.stringify(tenant)} in the export has required labels ${String(stored).slice(0, 200)}: ${why}; nothing was imported`);
      if (!Array.isArray(labels)) throw bad("not a list of labels");
      if (labels.length > MAX_LABELS) throw bad(`a job can require at most ${MAX_LABELS} labels`);
      let column: string | null;
      try {
        column = requiredLabelsColumn({ id, requiredLabels: labels as string[] });
      } catch (err) {
        throw bad((err as Error).message.replace(`job ${id}: `, ""));
      }
      // Stored exactly as the store writes them (the claim compares these strings' elements).
      if (column !== stored) throw bad("not in the form they are stored in (a JSON array, sorted, without duplicates)");
      const limit = labelLimit.get(tenant) ?? MAX_LABELS;
      if (labels.length > limit) {
        throw new Error(
          `job ${id} of tenant ${JSON.stringify(tenant)} in the export requires ${labels.length} labels, over the tenant's maxLabelsPerJob of ${limit} ` +
            "(its own quota, or the target's default when it has none): raise the quota (or CONVEYOR_MAX_LABELS_PER_JOB) and import again; nothing was imported",
        );
      }
      if (r[jobStateAt] === "waiting") labelledWaitingJobs++;
    };
    for (let next = await it.next(); !next.done; next = await it.next()) {
      const line = next.value as { t?: string; r?: Value[]; end?: true };
      if (line.end) {
        footer = line as ExportFooter;
        break;
      }
      const spec = TABLES.find((t) => t.name === line.t);
      if (!spec || !Array.isArray(line.r)) throw new Error(`unexpected line in the export: ${JSON.stringify(line).slice(0, 100)}`);
      if (spec.name !== batchTable) {
        await flush();
        if (seen.includes(spec.name)) throw new Error(`the export has ${spec.name} rows in two places: the file is damaged`);
        seen.push(spec.name);
        batchTable = spec.name;
      }
      const at = tenantAt.get(spec.name) ?? -1;
      if (at >= 0) {
        const tenant = String(line.r[at]);
        if (spec.name === "tenants") {
          tenants.add(tenant);
          checkTenant(line.r, tenant);
        }
        // (An event consumer of tenant '' is a system consumer: of no tenant.)
        else if (!tenants.has(tenant) && !(spec.name === "event_consumers" && tenant === "")) {
          throw new Error(`the export has a ${spec.name} row of tenant ${JSON.stringify(tenant)}, which is not among its tenants: the file is inconsistent; nothing was imported`);
        }
        if (spec.name === "jobs") checkJob(line.r, tenant);
      }
      const problem = deadlineProblem(spec.name, columnsOf.get(spec.name)!, line.r);
      if (problem) {
        const key = spec.key.map((k) => line.r![columnsOf.get(spec.name)!.indexOf(k)]).join("/");
        throw new Error(`the export has an inconsistent ${spec.name} row (${key}): ${problem}; nothing was imported`);
      }
      checkImportedRow(spec.name, columnsOf.get(spec.name)!, line.r);
      if (spec.name === "job_logs") checkImportedLogLine(line.r, columnsOf.get("job_logs")!);
      fileHashers.get(spec.name)!.add(line.r);
      batch.push(line.r);
      batchBytes += JSON.stringify(line.r).length;
      // At most 65535 parameters per statement; and keep batches small in memory.
      if ((batch.length + 1) * line.r.length > 60_000 || batch.length >= 1000 || batchBytes > 4_000_000) await flush();
    }
    await flush();
    if (!footer) throw new Error("the export ends without its footer: the file is truncated");
    if (!opts.verifyOnly) {
      // Keep the ids of the history and the event log, and go on after the highest. (Event
      // positions go on from event_sequence, imported with the rest.)
      for (const spec of TABLES.filter((t) => t.identity)) {
        await tx.query(
          `SELECT setval(pg_get_serial_sequence($1, $2), COALESCE((SELECT max(${quoteIdent(spec.identity!)}) FROM ${qualified(spec.name)}), 0) + 1, false)`,
          [`${quoteIdent(store.schema)}.${quoteIdent(spec.name)}`, spec.identity],
        );
      }
    }
    await checkJobLogs(tx, qualified);
    const tables: TableCheck[] = [];
    for (const spec of TABLES) {
      const source = footer.tables[spec.name] ?? { rows: -1, checksum: "(missing from the export)" };
      const file = fileHashers.get(spec.name)!.summary();
      const target = await summarizeTarget(tx, qualified(spec.name), spec, columnsOf.get(spec.name)!);
      const same = (a: TableSummary, b: TableSummary) => a.rows === b.rows && a.checksum === b.checksum;
      tables.push({ table: spec.name, source, file, target, ok: same(source, file) && same(source, target) });
    }
    const report: ImportReport = { header, tables, ok: tables.every((t) => t.ok), activeJobs: footer.activeJobs, labelledWaitingJobs };
    if (!report.ok) throw new ImportMismatch(report);
    await checkBatches(tx, qualified, opts.quotaDefaults ?? opts.defaults ?? {});
    return report;
  };
  return opts.verifyOnly ? run(store.db) : store.db.transaction(run);
}
