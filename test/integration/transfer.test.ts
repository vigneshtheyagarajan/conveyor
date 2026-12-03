// `conveyor export` / `conveyor import` (src/storage/transfer.ts): SQLite to PostgreSQL, on PGlite
// and (with CONVEYOR_TEST_DATABASE_URL) a real server.
import type { PGlite } from "@electric-sql/pglite";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { Job } from "../../src/core/types.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { exportSqlite, ImportMismatch, importPostgres, TABLES } from "../../src/storage/transfer.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { richSource, T } from "../fixtures/rich-source.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";

/** Everything a store holds, through the Store interface, for comparing two stores. */
async function everything(root: Store) {
  const store = root.forTenant(DEFAULT_TENANT);
  const jobs = (await store.listJobs({ limit: 500 })).items;
  const perJob = await Promise.all(jobs.map(async (j) => ({ events: await store.listJobEvents(j.id), deps: await store.listDependencies(j.id) })));
  const flows = [...new Set(jobs.map((j) => j.flowId).filter(Boolean))] as string[];
  return {
    jobs,
    perJob,
    flows: await Promise.all(flows.sort().map(async (f) => ({ jobs: await store.listFlowJobs(f), edges: await store.listFlowDependencies(f), outcome: await store.getFlowOutcome(f) }))),
    queues: await store.listQueues(),
    schedules: await store.listSchedules(),
    webhooks: await store.listWebhooks(),
    deliveries: await store.listDeliveries("hook-1", 100),
    pending: await root.findPendingDeliveries(100),
    tokens: await store.listTokens(),
  };
}

/** Export `file` into memory, as the CLI writes it to a file. */
async function exportToString(file: string): Promise<string> {
  const db = new DatabaseSync(file, { readOnly: true });
  const out = new PassThrough();
  const chunks: Buffer[] = [];
  out.on("data", (c) => chunks.push(c));
  try {
    await exportSqlite(db, out);
  } finally {
    db.close();
  }
  return Buffer.concat(chunks).toString("utf8");
}

const fromString = (s: string) => Readable.from([s]);

const targets: { name: string; setup(): Promise<{ open(): Promise<PostgresStore>; admin: Db; close(): Promise<void> }> }[] = [
  {
    name: "PGlite",
    async setup() {
      const pg: PGlite = await createPGlite();
      let n = 0;
      return { open: async () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `imp${++n}` }), admin: pgliteDb(pg, { shared: true }), close: () => pg.close() };
    },
  },
];
if (TEST_DATABASE_URL) {
  targets.push({
    name: "server",
    async setup() {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      return { open: () => connectPostgresStore(TEST_DATABASE_URL!, { schema: testSchema("imp") }), admin, close: () => admin.close() };
    },
  });
}

describe.each(targets)("export from SQLite, import into PostgreSQL ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  let source: string;
  let made: Awaited<ReturnType<typeof richSource>>;
  let exported: string;
  const opened: PostgresStore[] = [];
  const open = async () => {
    const s = await t.open();
    opened.push(s);
    return s;
  };
  /** Empty but for what the migrations insert (the default tenant). */
  const onlySeeded = (counts: Record<string, number>) => Object.entries(counts).every(([table, n]) => n === (table === "tenants" ? 1 : 0));
  const tableCounts = async (s: PostgresStore) =>
    Object.fromEntries(await Promise.all(TABLES.map(async (tb) => [tb.name, (await t.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${s.schema}".${tb.name}`)).rows[0]!.n])));

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
    source = tmp.file();
    made = await richSource(source);
    exported = await exportToString(source);
  }, 120_000);

  afterEach(async () => {
    for (const s of opened.splice(0)) {
      await t.admin.exec(`DROP SCHEMA IF EXISTS "${s.schema}" CASCADE`);
      await s.close();
    }
  });

  afterAll(async () => {
    await t.close();
    tmp.cleanup();
  });

  it("moves everything, keeping ids, timestamps, attempts, unique keys and next_run_at, and verifies it", async () => {
    const target = await open();
    const report = await importPostgres(target, fromString(exported));
    expect(report.ok).toBe(true);
    expect(report.activeJobs).toBe(1);
    for (const tb of report.tables) expect(tb.source).toEqual(tb.target);
    const src = new SqliteStore(source, { readOnly: true });
    try {
      expect(await everything(target)).toEqual(await everything(src));
    } finally {
      await src.close();
    }
    expect(await target.forTenant(DEFAULT_TENANT).getJob(made.flow.jobs.find((j) => j.flowKey === "c")!.id)).toMatchObject({ state: "blocked" });
    expect(await target.forTenant(DEFAULT_TENANT).getJob(made.waiting.id)).toMatchObject({ uniqueKey: "user:1", priority: 7, payload: { ünïcode: "✓", n: [1, 2.5] } });
    expect(await target.forTenant(DEFAULT_TENANT).getJob(made.running.id)).toMatchObject({ state: "active", leaseToken: made.lease.token, attempts: 1 });
    expect(await target.forTenant(DEFAULT_TENANT).getSchedule(made.schedule.id)).toEqual(made.schedule);
  });

  it("goes on numbering history after the highest id imported", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    const maxId = Math.max(...(await everything(target)).perJob.flatMap((p) => p.events.map((e) => e.id)));
    await target.forTenant(DEFAULT_TENANT).appendJobEvent(made.waiting.id, "note", null, T);
    const events = await target.forTenant(DEFAULT_TENANT).listJobEvents(made.waiting.id);
    expect(events.at(-1)!.id).toBe(maxId + 1);
  });

  it("carries on after the import: the blocked flow runs to the end, the unique key holds, the schedule fires its slot once", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    const clock = new ManualClock(T + 60_000);
    const conveyor = new Conveyor({ store: target, clock });
    const broker = new Broker(conveyor);
    // The unique key is still held by the imported job.
    expect((await conveyor.enqueue({ queue: "q", name: "x", uniqueKey: "user:1" })).id).toBe(made.waiting.id);
    for (const key of ["b", "c"]) {
      const lease = (await broker.claim(["flow"], "new-worker"))!;
      expect(lease.job.flowKey).toBe(key); // b first; c only once b completed
      await broker.complete(lease.job.id, lease.token, { step: key });
    }
    expect((await conveyor.getFlow(made.flow.id)).outcome).toMatchObject({ event: "flow.completed" });
    const scheduler = new Scheduler(conveyor);
    const fired = await scheduler.tick();
    expect(fired).toHaveLength(1);
    expect(await scheduler.tick()).toEqual([]);
    expect((await target.forTenant(DEFAULT_TENANT).getSchedule(made.schedule.id))!.nextRunAt).toBeGreaterThan(made.schedule.nextRunAt);
  });

  it("imports only into an empty target", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    const before = await tableCounts(target);
    await expect(importPostgres(target, fromString(exported))).rejects.toThrow(`the target is not empty: ${target.schema}.queues has 1 rows. Import only into an empty schema`);
    expect(await tableCounts(target)).toEqual(before);
  });

  it("refuses an export whose schema version differs, before writing anything", async () => {
    const target = await open();
    const older = exported.replace(/"schemaVersion":\d+/, '"schemaVersion":8');
    await expect(importPostgres(target, fromString(older))).rejects.toThrow(`the export is of schema version 8, and this release imports version ${SCHEMA_VERSION}: migrate the SQLite database first`);
    expect((await target.migrationStatus()).version).toBe(0); // not even migrated
  });

  it("leaves the target empty when it fails part-way: a truncated file, a value the target can't hold", async () => {
    const target = await open();
    const truncated = exported.split("\n").slice(0, -3).join("\n");
    await expect(importPostgres(target, fromString(truncated))).rejects.toThrow("the export ends without its footer: the file is truncated");
    expect(onlySeeded(await tableCounts(target))).toBe(true);
    // A legacy fractional time (SQLite stores 1.5 in an INTEGER column; PostgreSQL's bigint won't).
    const lines = exported.split("\n");
    const i = lines.findIndex((l) => l.startsWith('{"t":"jobs"'));
    const row = JSON.parse(lines[i]!);
    row.r[10] = 1.5; // run_at
    lines[i] = JSON.stringify(row);
    await expect(importPostgres(target, fromString(lines.join("\n")))).rejects.toThrow(/could not import jobs rows .*: invalid input syntax for type bigint: "1.5"/);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
  });

  it("refuses a damaged file, a table whose columns differ from the target's, and a target at another version, importing nothing", async () => {
    const target = await open();
    const lines = exported.split("\n");
    const i = lines.findIndex((l) => l.startsWith('{"t":"jobs"'));
    const damaged = [...lines.slice(0, i), '{"t":"jobs","r":[', ...lines.slice(i + 1)].join("\n");
    await expect(importPostgres(target, fromString(damaged))).rejects.toThrow(`line ${i + 1} of the export is not JSON: the file is damaged`);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
    // The header's column list is what the rows are read by: a different one can't be imported.
    const header = JSON.parse(lines[0]!);
    const jobs = header.tables.find((tb: { name: string }) => tb.name === "jobs");
    jobs.columns = [...jobs.columns].reverse();
    const reordered = [JSON.stringify(header), ...lines.slice(1)].join("\n");
    await expect(importPostgres(target, fromString(reordered))).rejects.toThrow(/^table jobs has columns id, queue, .* in the target but tenant_id, terminated_by, .* in the export$/);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
    // --verify-only doesn't migrate: against a schema that doesn't exist, the versions differ.
    const empty = await open();
    await expect(importPostgres(empty, fromString(exported), { verifyOnly: true })).rejects.toThrow(`the target schema is at version 0 and the export at ${SCHEMA_VERSION}: they must be the same`);
  });

  it("rolls back, reporting the table, when the imported content doesn't match the export's checksum", async () => {
    const target = await open();
    // A row changed in the file after the export (its footer still has the source's checksum).
    const tampered = exported.replace('"s3cret"', '"changed"');
    const err = await importPostgres(target, fromString(tampered)).then(() => undefined, (e: unknown) => e);
    expect(err).toBeInstanceOf(ImportMismatch);
    const bad = (err as ImportMismatch).report.tables.filter((t) => !t.ok);
    expect(bad.map((b) => b.table)).toEqual(["webhooks"]);
    expect(bad[0]!.source.rows).toBe(bad[0]!.target.rows);
    expect(bad[0]!.source.checksum).not.toBe(bad[0]!.target.checksum);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
  });

  it("--verify-only compares an import with its export, changing nothing", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    expect((await importPostgres(target, fromString(exported), { verifyOnly: true })).ok).toBe(true);
    await t.admin.query(`UPDATE "${target.schema}".jobs SET attempts = attempts + 1 WHERE id = $1`, [made.delayed.id]);
    const err = await importPostgres(target, fromString(exported), { verifyOnly: true }).then(() => undefined, (e: unknown) => e);
    expect((err as ImportMismatch).report.tables.filter((x) => !x.ok).map((x) => x.table)).toEqual(["jobs"]);
  });
});

// Keep the import's types in use for the type checker.
export type { Job };
