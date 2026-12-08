// Export/import and the worker registry: a SQLite source with labelled jobs (waiting, and one
// running on a registered worker), workers in every state and tenants with worker quotas, exported
// and imported into PostgreSQL (PGlite, and a real server with CONVEYOR_TEST_DATABASE_URL).
//
// - Jobs keep their required labels; tenants keep maxWorkers and maxLabelsPerJob; the header
//   records the exporting deployment's worker retention (a setting, reported, not applied).
// - Workers don't travel: the imported tenants have none, so labelled waiting jobs are unroutable
//   until a worker with their labels registers with the new database, and the quotas hold there.
// - Refused, importing nothing: another schema version, a damaged file, labels that break the
//   rules, a job over its tenant's label quota (the file's, or the target's default), a quota out
//   of range, a file with a workers table, and a target with workers registered.
import type { PGlite } from "@electric-sql/pglite";
import { copyFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { QuotaExceededError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { AuditInput } from "../../src/core/types.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { exportSqlite, type ExportSettings, importPostgres, TABLES } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ACME = tenantId("acme");
const RETENTION: ExportSettings = { workerRetentionMs: 123_456 };
const created: AuditInput = { actor: { kind: "cli", tokenId: null, requestId: null }, action: "tenant.create", targetId: "acme", at: T };

/**
 * The default tenant: a waiting job requiring gpu and region=eu, one requiring nothing, and one
 * requiring gpu running on w-gpu; workers active (w-gpu), draining (w-drain) and stale (w-old).
 * acme (maxWorkers 1, maxLabelsPerJob 3): a waiting job requiring gpu, and its one worker.
 */
async function workerSource(file: string) {
  const store = new SqliteStore(file);
  const clock = new ManualClock(T - 60_000);
  const base = new Conveyor({ store, clock });
  await base.init();
  await store.insertTenant({ id: ACME, name: "Acme", status: "active", createdAt: T, updatedAt: T, quotas: { maxWorkers: 1, maxLabelsPerJob: 3 } }, created);
  const acme = base.sibling(ACME);
  await base.registerWorker({ id: "w-old", labels: ["gpu"], queues: ["q"] });
  clock.advance(60_000);
  await base.registerWorker({ id: "w-gpu", labels: ["region=eu", "gpu"], queues: ["q", "busy"] });
  await base.registerWorker({ id: "w-drain", labels: [], queues: ["q"] });
  await base.drainWorker("w-drain");
  await acme.registerWorker({ id: "a-worker", labels: ["gpu"], queues: ["q"] });
  expect((await store.forTenant(DEFAULT_TENANT).sweepWorkers({ now: T, timeoutMs: 30_000, limit: 100 })).stale.map((w) => w.id)).toEqual(["w-old"]);
  const labelled = await base.enqueue({ queue: "q", name: "render", requiredLabels: ["region=eu", "gpu"] });
  const plain = await base.enqueue({ queue: "q", name: "plain" });
  const running = await base.enqueue({ queue: "busy", name: "render", requiredLabels: ["gpu"] });
  const claimed = await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["busy"], workerId: "w-gpu", leaseToken: "tok", leaseExpiresAt: T + 30_000, now: T });
  expect(claimed?.job.id).toBe(running.id);
  const acmeJob = await acme.enqueue({ queue: "q", name: "render", requiredLabels: ["gpu"] });
  await store.close();
  return { labelled, plain, running, acmeJob };
}

async function exportToString(file: string, settings?: ExportSettings): Promise<string> {
  const db = new DatabaseSync(file, { readOnly: true });
  const out = new PassThrough();
  const chunks: Buffer[] = [];
  out.on("data", (c) => chunks.push(c));
  try {
    await exportSqlite(db, out, T, settings ? { settings } : {});
  } finally {
    db.close();
  }
  return Buffer.concat(chunks).toString("utf8");
}

const targets: { name: string; setup(): Promise<{ open(): Promise<PostgresStore>; admin: Db; close(): Promise<void> }> }[] = [
  {
    name: "PGlite",
    async setup() {
      const pg: PGlite = await createPGlite();
      let n = 0;
      return { open: async () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `tw${++n}` }), admin: pgliteDb(pg, { shared: true }), close: () => pg.close() };
    },
  },
];
if (TEST_DATABASE_URL) {
  targets.push({
    name: "server",
    async setup() {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      return { open: () => connectPostgresStore(TEST_DATABASE_URL!, { schema: testSchema("tw") }), admin, close: () => admin.close() };
    },
  });
}

describe.each(targets)("export and import with workers and labels ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  let source: string;
  let made: Awaited<ReturnType<typeof workerSource>>;
  let exported: string;
  const opened: PostgresStore[] = [];
  const open = async () => {
    const s = await t.open();
    opened.push(s);
    return s;
  };
  /** Row counts of every imported table, and of workers. */
  const counts = async (s: PostgresStore) =>
    Object.fromEntries(
      await Promise.all([...TABLES.map((tb) => tb.name), "workers"].map(async (name) => [name, Number((await t.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${s.schema}".${name}`)).rows[0]!.n)])),
    );
  /** Nothing imported: only the tenant the migrations insert. */
  const onlySeeded = (workers = 0) => ({ ...Object.fromEntries(TABLES.map((tb) => [tb.name, tb.name === "tenants" ? 1 : 0])), workers });
  /** A copy of the source changed by `sql` (check constraints off: a database damaged or edited), exported. */
  let variants = 0;
  const variant = async (sql: string) => {
    const file = tmp.file(`variant-${++variants}.db`);
    copyFileSync(source, file);
    const db = new DatabaseSync(file);
    db.exec("PRAGMA ignore_check_constraints = ON");
    db.exec(sql);
    db.close();
    return exportToString(file, RETENTION);
  };
  /** Import `file` into `target` (migrated, empty), expecting a refusal: its message, and what the target holds after. */
  const refused = async (target: PostgresStore, file: string, opts: Parameters<typeof importPostgres>[2] = {}) => {
    const err = await importPostgres(target, Readable.from([file]), opts).then(
      () => undefined,
      (e: unknown) => e as Error,
    );
    return { message: err?.message, counts: await counts(target) };
  };

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
    source = tmp.file("source.db");
    made = await workerSource(source);
    exported = await exportToString(source, RETENTION);
  }, 120_000);
  afterEach(async () => {
    for (const s of opened.splice(0)) {
      await t.admin.exec(`DROP SCHEMA IF EXISTS "${s.schema}" CASCADE`);
      await s.close();
    }
  });
  afterAll(async () => {
    await t?.close();
    tmp?.cleanup();
  });

  it("carries jobs' required labels and tenants' worker quotas, records the worker retention, and leaves the workers behind", async () => {
    const lines = exported.trim().split("\n");
    const header = JSON.parse(lines[0]!);
    const columns = Object.fromEntries(header.tables.map((tb: { name: string; columns: string[] }) => [tb.name, tb.columns]));
    expect(columns.jobs).toContain("required_labels");
    expect(columns.tenants).toEqual(expect.arrayContaining(["max_workers", "max_labels_per_job"]));
    expect(header.settings).toEqual({ workerRetentionMs: 123_456 });
    // The registry is not exported: no table, no row. (Its history is: the audit log and the event log.)
    expect(columns.workers).toBeUndefined();
    expect(lines.filter((l) => l.startsWith('{"t":"workers"'))).toEqual([]);

    const target = await open();
    const report = await importPostgres(target, Readable.from([exported]));
    expect(report.ok).toBe(true);
    expect(report.header.settings).toEqual(RETENTION);
    // Waiting jobs that require labels: the default tenant's and acme's.
    expect(report.labelledWaitingJobs).toBe(2);
    expect(report.activeJobs).toBe(1);
    const src = new SqliteStore(source, { readOnly: true });
    try {
      for (const [tenant, ids] of [
        [DEFAULT_TENANT, [made.labelled.id, made.plain.id, made.running.id]],
        [ACME, [made.acmeJob.id]],
      ] as const) {
        for (const id of ids) expect(await target.forTenant(tenant).getJob(id), id).toEqual(await src.forTenant(tenant).getJob(id));
      }
      expect((await src.forTenant(DEFAULT_TENANT).listWorkers()).map((w) => `${w.id}:${w.state}`)).toEqual(["w-drain:draining", "w-gpu:active", "w-old:stale"]);
    } finally {
      await src.close();
    }
    expect((await target.forTenant(DEFAULT_TENANT).getJob(made.labelled.id))!.requiredLabels).toEqual(["gpu", "region=eu"]);
    expect((await target.forTenant(DEFAULT_TENANT).getJob(made.plain.id))!.requiredLabels).toBeUndefined();
    expect((await target.getTenant(ACME))!.quotas).toMatchObject({ maxWorkers: 1, maxLabelsPerJob: 3 });
    expect(await target.forTenant(DEFAULT_TENANT).listWorkers()).toEqual([]);
    expect(await target.forTenant(ACME).listWorkers()).toEqual([]);
    expect((await counts(target)).workers).toBe(0);
    expect((await target.listAudit({ tenantId: DEFAULT_TENANT, limit: 50 })).items.filter((e) => e.targetId === "w-drain").map((e) => e.action)).toEqual(["worker.drain", "worker.register"]);
    // The running job keeps its worker's id (its history), as it keeps its lease.
    expect((await target.forTenant(DEFAULT_TENANT).getJob(made.running.id))!).toMatchObject({ state: "active", workerId: "w-gpu" });
  });

  it("labelled waiting jobs are unroutable on the target until a worker with their labels registers; the quotas hold there", async () => {
    const target = await open();
    await importPostgres(target, Readable.from([exported]));
    const clock = new ManualClock(T + 1_000);
    const base = new Conveyor({ store: target, clock });
    const acme = base.sibling(ACME);
    expect((await base.listUnroutableJobs()).items.map((j) => j.id)).toEqual([made.labelled.id]);
    expect((await acme.listUnroutableJobs()).items.map((j) => j.id)).toEqual([made.acmeJob.id]);
    expect(await target.forTenant(DEFAULT_TENANT).countUnroutableJobs(100)).toBe(1);
    const claim = (id: string) => target.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: id, leaseToken: `tok-${id}`, leaseExpiresAt: T + 31_000, now: T + 1_000 });
    // w-gpu was registered with the old database, not this one: it claims like any unregistered worker, only jobs that require nothing.
    expect((await claim("w-gpu"))?.job.id).toBe(made.plain.id);
    expect(await claim("w-gpu")).toBeUndefined();
    // Once it registers here with the labels, the job is routable and it takes it.
    await base.registerWorker({ id: "w-gpu", labels: ["gpu", "region=eu"], queues: ["q"] });
    expect((await base.listUnroutableJobs()).items).toEqual([]);
    expect((await claim("w-gpu"))?.job.id).toBe(made.labelled.id);
    // acme's quotas came along: one worker, three labels a job.
    await acme.registerWorker({ id: "a-1", labels: ["gpu"], queues: ["q"] });
    await expect(acme.registerWorker({ id: "a-2", labels: ["gpu"], queues: ["q"] })).rejects.toThrow(new QuotaExceededError("maxWorkers", 1));
    await expect(acme.enqueue({ queue: "q", name: "x", requiredLabels: ["a", "b", "c", "d"] })).rejects.toThrow(new QuotaExceededError("maxLabelsPerJob", 3));
    expect((await acme.listUnroutableJobs()).items).toEqual([]);
  });

  it("refuses an export of another schema version and a damaged file, importing nothing", async () => {
    const lines = exported.split("\n");
    const header = JSON.parse(lines[0]!);
    const older = [JSON.stringify({ ...header, schemaVersion: SCHEMA_VERSION - 1 }), ...lines.slice(1)].join("\n");
    // Refused before the target is even migrated: its schema isn't there.
    const target = await open();
    await expect(importPostgres(target, Readable.from([older]))).rejects.toThrow(
      `the export is of schema version ${SCHEMA_VERSION - 1}, and this release imports version ${SCHEMA_VERSION}: migrate the SQLite database first (conveyor migrate --db ...) and export it again`,
    );
    expect((await target.migrationStatus()).version).toBe(0);
    await target.migrate();
    // A job line cut in half (the labelled one).
    const at = lines.findIndex((l) => l.includes(made.labelled.id) && l.startsWith('{"t":"jobs"'));
    const cut = [...lines.slice(0, at), lines[at]!.slice(0, 40), ...lines.slice(at + 1)].join("\n");
    expect(await refused(target, cut)).toEqual({ message: `line ${at + 1} of the export is not JSON: the file is damaged`, counts: onlySeeded() });
    // The labels edited in the file (valid, but not what the source held): the checksum tells.
    const edited = exported.replace('[\\"gpu\\",\\"region=eu\\"]', '[\\"gpu\\"]');
    expect(edited).not.toBe(exported);
    expect(await refused(target, edited)).toEqual({ message: "the imported data doesn't match the export (jobs); nothing was imported", counts: onlySeeded() });
    // A workers table: this release doesn't import one.
    const withWorkers = [JSON.stringify({ ...header, tables: [...header.tables, { name: "workers", columns: ["tenant_id", "id"] }] }), ...lines.slice(1)].join("\n");
    expect(await refused(target, withWorkers)).toEqual({ message: "the export has tables this release doesn't import (workers): the file is damaged or edited", counts: onlySeeded() });
    // A header without one of the tables.
    const without = [JSON.stringify({ ...header, tables: header.tables.filter((tb: { name: string }) => tb.name !== "event_consumers") }), ...lines.slice(1)].join("\n");
    expect(await refused(target, without)).toEqual({ message: "the export's header has no event_consumers table: the file is damaged", counts: onlySeeded() });
  });

  it("refuses a job whose labels break the rules, importing nothing", async () => {
    const cases: [string, string][] = [
      ['["GPU"]', 'invalid label "GPU" in requiredLabels: use 1-63 lower case letters, digits and _ . : = - (starting with a letter or digit)'],
      [`["${"a".repeat(64)}"]`, `invalid label "${"a".repeat(64)}" in requiredLabels: use 1-63 lower case letters, digits and _ . : = - (starting with a letter or digit)`],
      ['["gp u"]', 'invalid label "gp u" in requiredLabels: use 1-63 lower case letters, digits and _ . : = - (starting with a letter or digit)'],
      ['["region=eu","gpu"]', "requiredLabels must be non-empty, sorted and without duplicates (leave it out for none)"],
      ['["gpu","gpu"]', "requiredLabels must be non-empty, sorted and without duplicates (leave it out for none)"],
      ["[]", "requiredLabels must be non-empty, sorted and without duplicates (leave it out for none)"],
      ['["gpu", "region=eu"]', "not in the form they are stored in (a JSON array, sorted, without duplicates)"],
      ["gpu", "not a list of labels"],
      ['{"gpu":true}', "not a list of labels"],
      [JSON.stringify(Array.from({ length: 33 }, (_, i) => `l${String(i).padStart(2, "0")}`)), "a job can require at most 32 labels"],
    ];
    const target = await open();
    await target.migrate();
    for (const [labels, why] of cases) {
      const file = await variant(`UPDATE jobs SET required_labels = '${labels}' WHERE id = '${made.plain.id}'`);
      expect(await refused(target, file), labels).toEqual({
        message: `job ${made.plain.id} of tenant "default" in the export has required labels ${labels}: ${why}; nothing was imported`,
        counts: onlySeeded(),
      });
    }
    // --verify-only checks the file the same way, against a target that holds the good import.
    const good = await open();
    expect((await importPostgres(good, Readable.from([exported]))).ok).toBe(true);
    const bad = await variant(`UPDATE jobs SET required_labels = '["GPU"]' WHERE id = '${made.plain.id}'`);
    await expect(importPostgres(good, Readable.from([bad]), { verifyOnly: true })).rejects.toThrow(`job ${made.plain.id} of tenant "default" in the export has required labels ["GPU"]: invalid label "GPU"`);
    expect((await importPostgres(good, Readable.from([exported]), { verifyOnly: true })).ok).toBe(true);
  });

  it("refuses a job over its tenant's maxLabelsPerJob (the file's quota, or the target's default) and a quota out of range, importing nothing", async () => {
    // acme allows 3 labels a job; one of its jobs requires 4.
    const four = await variant(`UPDATE jobs SET required_labels = '["a","b","c","d"]' WHERE id = '${made.acmeJob.id}'`);
    const over = (id: string, tenant: string, n: number, limit: number) =>
      `job ${id} of tenant "${tenant}" in the export requires ${n} labels, over the tenant's maxLabelsPerJob of ${limit} ` +
      "(its own quota, or the target's default when it has none): raise the quota (or CONVEYOR_MAX_LABELS_PER_JOB) and import again; nothing was imported";
    const target = await open();
    await target.migrate();
    expect(await refused(target, four)).toEqual({ message: over(made.acmeJob.id, "acme", 4, 3), counts: onlySeeded() });
    // The default tenant has no quota of its own: the target's default decides (1 refuses its two-label job, 2 takes it).
    expect(await refused(target, exported, { defaults: { maxLabelsPerJob: 1 } })).toEqual({ message: over(made.labelled.id, "default", 2, 1), counts: onlySeeded() });
    // Quotas a database can't hold (made with its checks off): each refused, with the rule.
    const labelsQuota = await variant(`UPDATE tenants SET max_labels_per_job = 40 WHERE id = 'acme'`);
    expect(await refused(target, labelsQuota)).toEqual({
      message: 'tenant "acme" in the export has a quota out of range (maxLabelsPerJob must be at most 32 (or null: the deployment\'s default)); nothing was imported',
      counts: onlySeeded(),
    });
    const workersQuota = await variant(`UPDATE tenants SET max_workers = -1 WHERE id = 'acme'`);
    expect(await refused(target, workersQuota)).toEqual({
      message: 'tenant "acme" in the export has a quota out of range (maxWorkers must be a whole number from 0, or null (the default)); nothing was imported',
      counts: onlySeeded(),
    });
    // And with a default that allows it, the same file imports.
    expect((await importPostgres(target, Readable.from([exported]), { defaults: { maxLabelsPerJob: 2 } })).ok).toBe(true);
  });

  it("refuses a target with workers registered (they would count against the imported tenants' maxWorkers), importing nothing", async () => {
    // The file's default tenant allows one worker (its quota, set in the source); the target already has two registered.
    const one = await variant(`UPDATE tenants SET max_workers = 1 WHERE id = 'default'`);
    const target = await open();
    await target.migrate();
    const early = new Conveyor({ store: target, clock: new ManualClock(T) });
    await early.registerWorker({ id: "early-1", labels: [], queues: ["q"] });
    await early.registerWorker({ id: "early-2", labels: [], queues: ["q"] });
    const before = await counts(target);
    expect(before.workers).toBe(2);
    await expect(importPostgres(target, Readable.from([one]))).rejects.toThrow(
      `the target is not empty: ${target.schema}.workers has 2 rows (workers registered with it, which would count against the imported tenants' maxWorkers). Stop them, and import only into an empty schema`,
    );
    expect(await counts(target)).toEqual(before);
    expect((await target.getTenant(DEFAULT_TENANT))!.quotas.maxWorkers).toBeNull();
  });
});
