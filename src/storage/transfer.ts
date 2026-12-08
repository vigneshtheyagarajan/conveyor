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
// tokens with their tenant, the audit log. The import refuses a file with a row whose tenant isn't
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
import type { DatabaseSync } from "node:sqlite";
import { createInterface } from "node:readline";
import type { Readable, Writable } from "node:stream";
import { quoteIdent, type Queryable } from "./postgres/db.js";
import type { PostgresStore } from "./postgres/postgres-store.js";
import { SCHEMA_VERSION } from "./store.js";
import { NO_QUOTAS, type QuotaDefaults } from "../core/tenant.js";
import { MAX_LABELS } from "../util/validate.js";
import { checkQuotas, effectiveQuota, QUOTA_COLUMNS, requiredLabelsColumn, toQuotas } from "./shared.js";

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

/** Every table, in the order rows are written and inserted (so foreign keys are satisfied). */
export const TABLES: TableSpec[] = [
  { name: "tenants", key: ["id"], booleans: [], seeded: { column: "id", values: ["default"] } },
  { name: "queues", key: ["tenant_id", "name"], booleans: ["paused"] },
  { name: "webhooks", key: ["id"], booleans: ["enabled"] },
  { name: "api_tokens", key: ["id"], booleans: [] },
  { name: "system_tokens", key: ["id"], booleans: [] },
  { name: "schedules", key: ["id"], booleans: ["enabled"] },
  { name: "jobs", key: ["id"], booleans: [] },
  { name: "job_dependencies", key: ["child_id", "parent_id"], booleans: [] },
  { name: "job_events", key: ["id"], booleans: [], identity: "id" },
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

/** Thrown when the target's content doesn't match the export; the import was rolled back. */
export class ImportMismatch extends Error {
  constructor(readonly report: ImportReport) {
    super(`the imported data doesn't match the export (${report.tables.filter((t) => !t.ok).map((t) => t.table).join(", ")}); nothing was imported`);
    this.name = "ImportMismatch";
  }
}

/** Read the export's lines one at a time. */
async function* lines(input: Readable): AsyncGenerator<unknown> {
  const rl = createInterface({ input, crlfDelay: Infinity });
  let n = 0;
  for await (const line of rl) {
    n++;
    if (line.trim() === "") continue;
    try {
      yield JSON.parse(line);
    } catch {
      throw new Error(`line ${n} of the export is not JSON: the file is damaged`);
    }
  }
}

function checkHeader(value: unknown): ExportHeader {
  const h = value as ExportHeader;
  if (!h || h.format !== EXPORT_FORMAT) throw new Error("not a Conveyor export (its first line is not an export header)");
  if (h.formatVersion !== EXPORT_FORMAT_VERSION) throw new Error(`export format version ${h.formatVersion} is not supported (this release reads ${EXPORT_FORMAT_VERSION})`);
  if (h.schemaVersion !== SCHEMA_VERSION) {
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

/** The target's columns of each table, which must be the export's, in the same order. */
async function checkColumns(q: Queryable, schema: string, header: ExportHeader): Promise<void> {
  for (const { name, columns } of header.tables) {
    const target = (
      await q.query<{ column_name: string }>("SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", [schema, name])
    ).rows.map((r) => r.column_name);
    if (JSON.stringify(target) !== JSON.stringify(columns)) {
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
 * Import an export into `store`'s schema, which must be empty (it is migrated first if it doesn't
 * exist yet). One transaction: the tables are locked against other writers, filled, checked
 * against the export, and committed only if everything matches. With `verifyOnly`, nothing is
 * written: the target's current content is compared with the export.
 */
export async function importPostgres(
  store: PostgresStore,
  input: Readable,
  opts: {
    verifyOnly?: boolean;
    /** The target deployment's quota defaults (config.maxWorkers, config.maxLabelsPerJob), for tenants whose quota is null. */
    defaults?: Partial<QuotaDefaults>;
  } = {},
): Promise<ImportReport> {
  const it = lines(input)[Symbol.asyncIterator]();
  const first = await it.next();
  const header = checkHeader(first.value);
  if (!opts.verifyOnly) {
    const status = await store.migrationStatus();
    if (status.version === 0) await store.migrate();
  }
  const status = await store.migrationStatus();
  if (status.error) throw new Error(status.error);
  if (status.version !== header.schemaVersion) {
    throw new Error(`the target schema is at version ${status.version} and the export at ${header.schemaVersion}: they must be the same`);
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
      labelLimit.set(tenant, effectiveQuota(quotas, "maxLabelsPerJob", opts.defaults)!);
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
    return report;
  };
  return opts.verifyOnly ? run(store.db) : store.db.transaction(run);
}
