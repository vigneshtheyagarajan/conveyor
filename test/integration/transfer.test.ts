// `conveyor export` / `conveyor import` (src/storage/transfer.ts): SQLite to PostgreSQL, on PGlite
// and (with CONVEYOR_TEST_DATABASE_URL) a real server.
import type { PGlite } from "@electric-sql/pglite";
import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_BREAKER } from "../../src/core/breaker.js";
import type { Job } from "../../src/core/types.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { webhookConsumer, type Store } from "../../src/storage/store.js";
import { MetricsFolder } from "../../src/metrics/folder.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import { exportSqlite, ImportMismatch, importPostgres, ImportRefused, TABLES } from "../../src/storage/transfer.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { LOG_CAPS, richSource, T } from "../fixtures/rich-source.js";
import { jobLogSize } from "../../src/core/job-logs.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";

/** Everything a store holds, through the Store interface, for comparing two stores. */
async function everything(root: Store) {
  const store = root.forTenant(DEFAULT_TENANT);
  const jobs = (await store.listJobs({ limit: 500 })).items;
  const perJob = await Promise.all(
    jobs.map(async (j) => ({
      events: await store.listJobEvents(j.id),
      deps: await store.listDependencies(j.id),
      logs: await store.listJobLogs(j.id, { limit: 500 }),
      logAttempts: await store.listJobLogAttempts(j.id),
    })),
  );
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
    groupLimits: await store.listGroupLimits({ queue: "grouped", limit: 500 }),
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

/**
 * An export with one table's rows edited, and its footer made to match (row count and checksum
 * recomputed as the export computes them): a tampering the checksums can't catch.
 */
function tamper(exported: string, table: string, edit: (row: unknown[], i: number) => unknown[] | null): string {
  const lines = exported.trimEnd().split("\n");
  const footer = JSON.parse(lines.pop()!);
  const hash = createHash("sha256");
  let i = 0;
  let rows = 0;
  const out = lines.flatMap((line) => {
    const parsed = JSON.parse(line);
    if (parsed.t !== table) return [line];
    const r = edit(parsed.r, i++);
    if (r === null) return []; // removed
    rows++;
    hash.update(JSON.stringify(r) + "\n");
    return [JSON.stringify({ t: table, r })];
  });
  footer.tables[table] = { rows, checksum: hash.digest("hex") };
  return [...out, JSON.stringify(footer)].join("\n") + "\n";
}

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
    // Concurrency groups: the job's key, and the limits.
    expect(await target.forTenant(DEFAULT_TENANT).getJob(made.grouped.id)).toMatchObject({ state: "waiting", concurrencyKey: "customer:ä" });
    expect((await target.forTenant(DEFAULT_TENANT).listGroupLimits({ queue: "grouped" })).items.map((l) => [l.concurrencyKey, l.limit, l.createdAt])).toEqual([
      ["api:stripe", 5, T + 1],
      ["customer:ä", 2, T],
    ]);
    expect(report.tables.find((tb) => tb.table === "group_limits")).toMatchObject({ ok: true, target: { rows: 2 } });
  });

  it("carries job tags (given at enqueue or changed later) and schedule tags, and a tag filter finds the same jobs on the target as on the source", async () => {
    const target = await open();
    expect((await importPostgres(target, fromString(exported))).ok).toBe(true);
    const flowB = made.flow.jobs.find((j) => j.flowKey === "b")!;
    expect((await target.forTenant(DEFAULT_TENANT).getJob(made.waiting.id))?.tags).toEqual(["customer:42", "spring-sale"]);
    expect((await target.forTenant(DEFAULT_TENANT).getJob(flowB.id))?.tags).toEqual(["spring-sale", "Campaign.B"]);
    expect((await target.forTenant(DEFAULT_TENANT).getJob(made.delayed.id))?.tags).toEqual(["changed:later"]);
    expect((await target.forTenant(DEFAULT_TENANT).listJobEvents(made.delayed.id)).filter((e) => e.type === "tags_changed").map((e) => e.data)).toEqual([
      { added: ["changed:later", "vip"], removed: [] },
      { added: [], removed: ["vip"] },
    ]);
    expect((await target.forTenant(DEFAULT_TENANT).getSchedule(made.schedule.id))?.tags).toEqual(["nightly"]);
    // Changes after the import go on as on the source: the target's indexes see them.
    await target.forTenant(DEFAULT_TENANT).addJobTags(made.delayed.id, ["after:import"], T + 10);
    expect((await target.forTenant(DEFAULT_TENANT).listJobs({ tags: ["after:import", "changed:later"] })).items.map((j) => j.id)).toEqual([made.delayed.id]);
    const filters = [{ tags: ["spring-sale"] }, { tags: ["customer:42", "spring-sale"] }, { tags: ["Campaign.B", "customer:42"], tagMatch: "any" as const }, { tags: ["campaign.b"] }];
    const src = new SqliteStore(source, { readOnly: true });
    try {
      for (const filter of filters) {
        const ids = async (s: SqliteStore | PostgresStore) => (await s.forTenant(DEFAULT_TENANT).listJobs(filter)).items.map((j) => j.id);
        expect(await ids(target), JSON.stringify(filter)).toEqual(await ids(src));
      }
      expect((await src.forTenant(DEFAULT_TENANT).listJobs({ tags: ["spring-sale"] })).items.map((j) => j.id)).toEqual([flowB.id, made.waiting.id].sort().reverse());
    } finally {
      await src.close();
    }
  });

  it("goes on numbering history after the highest id imported", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    const maxId = Math.max(...(await everything(target)).perJob.flatMap((p) => p.events.map((e) => e.id)));
    await target.forTenant(DEFAULT_TENANT).appendJobEvent(made.waiting.id, "note", null, T);
    const events = await target.forTenant(DEFAULT_TENANT).listJobEvents(made.waiting.id);
    expect(events.at(-1)!.id).toBe(maxId + 1);
  });

  it("carries the event log: every event with its position and id, the consumers' cursors and the counter; then goes on from them", async () => {
    const target = await open();
    const report = await importPostgres(target, fromString(exported));
    for (const name of ["events", "event_sequence", "event_consumers"]) {
      const table = report.tables.find((tb) => tb.table === name)!;
      expect({ name, ok: table.ok, rows: table.target.rows }).toEqual({ name, ok: true, rows: table.source.rows });
    }
    const src = new SqliteStore(source, { readOnly: true });
    try {
      expect(await target.listEvents()).toEqual(await src.listEvents());
      expect(await target.listConsumers()).toEqual(await src.listConsumers());
      expect(await target.eventLogStats()).toEqual(await src.eventLogStats());
    } finally {
      await src.close();
    }
    // The source's log was pruned: it starts above 1, with the counter at its last position.
    const { eventLog } = made;
    expect(eventLog.oldestPosition).toBe(5);
    // (The source's webhooks are consumers too: webhook:hook-1 and webhook:hook-2.)
    expect(eventLog.consumers.filter((c) => !c.name.startsWith("webhook:")).map((c) => [c.name, c.position])).toEqual([
      ["metrics", eventLog.lastPosition],
      ["webhooks", 6],
    ]);
    expect(eventLog.consumers.filter((c) => c.name.startsWith("webhook:")).map((c) => c.name)).toEqual(["webhook:hook-1", "webhook:hook-2"]);
    const maxId = Math.max(...(await target.listEvents()).map((e) => e.id));
    // New events go on: ids after the highest imported (the identity was moved on), positions
    // after the counter, and the consumers read on from their cursors.
    await target.forTenant(DEFAULT_TENANT).insertJob({ ...(await target.forTenant(DEFAULT_TENANT).getJob(made.waiting.id))!, id: "after-import", uniqueKey: null });
    expect(await target.sequenceEvents(10)).toBe(1);
    const [next] = await target.listEvents({ after: eventLog.lastPosition });
    expect(next).toMatchObject({ id: maxId + 1, position: eventLog.lastPosition + 1, jobId: "after-import" });
    const metrics = await target.consumeEvents("metrics", 10, () => {}, T);
    expect(metrics).toMatchObject({ status: "consumed", position: eventLog.lastPosition + 1 });
    const webhooks = await target.consumeEvents("webhooks", 1000, () => {}, T);
    expect(webhooks.status === "consumed" && webhooks.events.map((e) => e.position)).toEqual(Array.from({ length: eventLog.lastPosition + 1 - 6 }, (_, i) => 7 + i));
  });

  it("carries job logs: the lines, each attempt's counters and dropped count, the tenant's usage; appends go on from them", async () => {
    const target = await open();
    const report = await importPostgres(target, fromString(exported));
    for (const name of ["job_logs", "job_log_attempts", "job_log_usage"]) {
      const table = report.tables.find((tb) => tb.table === name)!;
      expect({ name, ok: table.ok, rows: table.target.rows }).toEqual({ name, ok: true, rows: table.source.rows });
      expect(table.source.rows, name).toBeGreaterThan(0);
    }
    const view = target.forTenant(DEFAULT_TENANT);
    const src = new SqliteStore(source, { readOnly: true });
    try {
      for (const id of [made.doomed.id, made.running.id, made.flowA]) {
        expect(await view.listJobLogs(id, { limit: 500 })).toEqual(await src.forTenant(DEFAULT_TENANT).listJobLogs(id, { limit: 500 }));
        expect(await view.listJobLogAttempts(id)).toEqual(await src.forTenant(DEFAULT_TENANT).listJobLogAttempts(id));
      }
    } finally {
      await src.close();
    }
    expect((await view.listJobLogAttempts(made.doomed.id))!.map((a) => [a.attempt, a.lines, a.dropped])).toEqual([[1, 2, 1]]);
    // The pruned job's log reads as pruned after the move too: no lines, its attempt's counts and when.
    expect((await view.listJobLogs(made.flowA))!.items).toEqual([]);
    expect((await view.listJobLogAttempts(made.flowA))!.map((a) => [a.attempt, a.lines, a.prunedAt])).toEqual([[1, 2, T + 5]]);
    // The imported lease of the running job writes on: the same attempt, the next seq, and the
    // caps count what was imported (the tenant's usage came with it).
    const usage = (await t.admin.query<{ bytes: number }>(`SELECT bytes FROM "${target.schema}".job_log_usage WHERE tenant_id = 'default'`)).rows[0]!.bytes;
    const caps = { ...LOG_CAPS, maxTenantBytes: Number(usage) + 100 };
    const line = { level: "info" as const, message: "y".repeat(100 - 64), at: T + 2000 };
    expect(jobLogSize(line)).toBe(100);
    expect(await view.appendJobLogs(made.running.id, made.lease.token, [line, line], caps)).toEqual({ attempt: 1, stored: 1, dropped: 1 });
    expect((await view.listJobLogs(made.running.id))!.items.map((l) => [l.seq, l.message])).toEqual([
      [1, "started"],
      [2, line.message],
    ]);
  });

  it("refuses a file with a line of a pruned attempt put back (checksums matching)", async () => {
    const target = await open();
    const lines = exported.trimEnd().split("\n");
    const footer = JSON.parse(lines.pop()!);
    const first = lines.findIndex((l) => l.startsWith('{"t":"job_logs"'));
    const back = JSON.stringify({ t: "job_logs", r: [made.flowA, 1, 1, T, "info", "step a", null, 70] });
    lines.splice(first, 0, back);
    const hash = createHash("sha256");
    let rows = 0;
    for (const l of lines) {
      const parsed = JSON.parse(l);
      if (parsed.t === "job_logs") (rows++, hash.update(JSON.stringify(parsed.r) + "\n"));
    }
    footer.tables.job_logs = { rows, checksum: hash.digest("hex") };
    const tampered = [...lines, JSON.stringify(footer)].join("\n") + "\n";
    await expect(importPostgres(target, fromString(tampered))).rejects.toThrow(/attempt \S+\/1 was pruned, but 1 of its lines are left/);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
  });

  it.each([
    // (job_logs: job_id, seq, attempt, at, level, message, fields, bytes; job_log_attempts: job_id,
    // attempt, job_attempt, started_at, lease_key, lines, bytes, dropped, tenant_id, debug_lines,
    // info_lines, warn_lines, error_lines.)
    ["a line's text edited (its size no longer matches)", "job_logs", (r: unknown[], i: number) => (i === 0 ? r.map((v, c) => (c === 5 ? `${String(v)} (edited)` : v)) : r), /line \S+#1 has size \d+, but its text makes \d+/],
    ["a line removed (its attempt still counts it)", "job_logs", (r: unknown[], i: number) => (i === 0 ? null : r), /attempt \S+\/1 counts 2 lines of \d+ bytes, but has 1 of \d+/],
    ["a line's size understated", "job_logs", (r: unknown[], i: number) => (i === 0 ? r.map((v, c) => (c === 7 ? 64 : v)) : r), /line \S+#1 has size 64, but its text makes \d+/],
    ["an attempt's bytes lowered (more room than the caps allow)", "job_log_attempts", (r: unknown[]) => r.map((v, c) => (c === 6 ? 1 : v)), /attempt \S+\/1 counts \d+ lines of 1 bytes, but has/],
    ["an attempt's count of one level changed (the total still right)", "job_log_attempts", (r: unknown[]) => (r[0] === made.doomed.id ? r.map((v, c) => (c === 10 ? Number(v) + 1 : c === 12 ? Number(v) - 1 : v)) : r), /attempt \S+\/1 counts \d+\/\d+\/\d+\/\d+ lines per level \(debug\/info\/warn\/error\), but has/],
    // (job_log_usage: tenant_id, bytes, pruned_through_at, pruned_through_id, lines, dropped_total, pruned_total, capped_jobs.)
    ["a tenant's kept lines counted wrong (the metrics)", "job_log_usage", (r: unknown[]) => r.map((v, c) => (c === 4 ? Number(v) + 1 : v)), /tenant default counts \d+ log lines kept/],
    ["a tenant's lifetime dropped total lowered below what its attempts hold", "job_log_usage", (r: unknown[]) => r.map((v, c) => (c === 5 ? 0 : v)), /tenant default counts \d+ log lines kept, 0 dropped/],
    ["a tenant's usage lowered", "job_log_usage", (r: unknown[]) => r.map((v, c) => (c === 1 ? 0 : v)), /tenant default uses 0 bytes of logs, but its attempts have \d+/],
  ] as const)("refuses a file whose job log counters don't add up, with matching checksums: %s", async (_what, table, edit, message) => {
    const target = await open();
    const tampered = tamper(exported, table, edit);
    expect(tampered).not.toBe(exported);
    await expect(importPostgres(target, fromString(tampered))).rejects.toThrow(message);
    await expect(importPostgres(target, fromString(tampered))).rejects.toThrow(/the export's job logs don't add up .*: the file is inconsistent; nothing was imported/);
    expect(onlySeeded(await tableCounts(target))).toBe(true);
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

  it("carries each queue's circuit breaker settings, and starts every breaker closed", async () => {
    const src = new SqliteStore(source, { readOnly: true });
    try {
      expect(await src.forTenant(DEFAULT_TENANT).getBreaker("emails")).toMatchObject({ state: "forced_open" });
    } finally {
      await src.close();
    }
    const target = await open();
    const report = await importPostgres(target, fromString(exported));
    expect(report.ok).toBe(true);
    expect(report.tables.map((tb) => tb.table)).not.toContain("queue_breakers");
    const store = target.forTenant(DEFAULT_TENANT);
    expect((await store.getQueue("emails"))?.breaker).toEqual({ ...DEFAULT_BREAKER, failureRate: 0.25, minCalls: 2, probes: 1 });
    expect(await store.getBreaker("emails")).toBeUndefined();
    // Closed: it counts every job from the start, and trips as configured.
    const conveyor = new Conveyor({ store: target, clock: new ManualClock(T + 60_000) });
    await conveyor.resume("emails");
    const broker = new Broker(conveyor, { random: () => 0.5 });
    for (let i = 0; i < 2; i++) {
      await conveyor.enqueue({ queue: "emails", name: "send" });
      const lease = (await broker.claim(["emails"], "w"))!;
      await broker.fail(lease.job.id, lease.token, new Error("smtp down"));
    }
    expect(await store.getBreaker("emails")).toMatchObject({ state: "open", since: T + 60_000 });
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
    const asExported: string[] = [...jobs.columns];
    // The jobs columns as both backends have them: the first ones, and the last, added by migrations 11-29.
    expect(asExported.slice(0, 2)).toEqual(["id", "queue"]);
    expect(asExported.slice(-5)).toEqual(["required_labels", "expires_at", "expire_after_ms", "concurrency_key", "tags"]);
    jobs.columns = [...asExported].reverse();
    const reordered = [JSON.stringify(header), ...lines.slice(1)].join("\n");
    const refused = await importPostgres(target, fromString(reordered)).then(
      () => undefined,
      (e: unknown) => e as Error,
    );
    // Both lists in full: the target's (which is the source's order) and the export's reversed one.
    expect(refused?.message).toBe(`table jobs has columns ${asExported.join(", ")} in the target but ${[...asExported].reverse().join(", ")} in the export`);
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

/**
 * A SQLite database mid-way through the cross-process pipeline: a webhook's deliveries (one
 * succeeded, one pending a retry, both with the job's trace), the folded metrics, and events
 * neither the webhook's fan-out nor the metrics folder has processed yet.
 */
async function pipelineSource(file: string) {
  const TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
  const store = new SqliteStore(file);
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store, clock, config: { webhookMaxAttempts: 5, webhookAllowPrivate: true } });
  await conveyor.init();
  const broker = new Broker(conveyor, { random: () => 0.5 });
  let answer = 200;
  const dispatcher = new WebhookDispatcher(conveyor, async () => new Response("", { status: answer }), { random: () => 0.5 });
  const hook = await dispatcher.create({ url: "https://example.test/hook", events: ["job.enqueued", "job.completed"] });
  const job = await conveyor.enqueue({ queue: "q", name: "x", traceparent: TP });
  const lease = (await broker.claim(["q"], "w"))!;
  await broker.complete(job.id, lease.token, null);
  await dispatcher.fanOut();
  // job.enqueued is delivered; job.completed is answered 503 and waits for its retry.
  await dispatcher.deliverDue();
  answer = 503;
  await dispatcher.deliverDue();
  await new MetricsFolder(conveyor).fold();
  // Not yet fanned out or folded: one more job.
  await conveyor.enqueue({ queue: "q", name: "later" });
  await store.close();
  return { hook, job, TP };
}

describe.each(targets)("export and import mid-pipeline ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  const opened: PostgresStore[] = [];

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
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

  it("carries deliveries with their trace, the webhook's and the metrics' cursors and the folded metrics; the target goes on without repeating anything", async () => {
    const source = tmp.file(`pipeline-${opened.length}-${Date.now()}.db`);
    const { hook, job, TP } = await pipelineSource(source);
    const target = await t.open();
    opened.push(target);
    const report = await importPostgres(target, fromString(await exportToString(source)));
    expect(report.ok).toBe(true);
    for (const name of ["events", "event_sequence", "event_consumers", "webhook_deliveries", "metric_samples"]) {
      expect(report.tables.find((tb) => tb.table === name)!.target.rows).toBeGreaterThan(0);
    }

    // Everything as it was.
    const src = new SqliteStore(source, { readOnly: true });
    let before: { events: Awaited<ReturnType<Store["listEvents"]>>; lastPosition: number };
    try {
      expect(await target.listEvents()).toEqual(await src.listEvents());
      expect(await target.listConsumers()).toEqual(await src.listConsumers());
      expect(await target.listMetricSamples()).toEqual(await src.listMetricSamples());
      expect(await target.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 100)).toEqual(await src.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 100));
      before = { events: await src.listEvents(), lastPosition: await src.lastEventPosition() };
    } finally {
      await src.close();
    }
    const deliveries = await target.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 100);
    expect(deliveries.map((d) => [d.event, d.status, d.traceparent])).toEqual(
      expect.arrayContaining([
        ["job.enqueued", "succeeded", TP],
        ["job.completed", "pending", TP],
      ]),
    );
    expect(deliveries).toHaveLength(2);
    const consumers = Object.fromEntries((await target.listConsumers()).map((c) => [c.name, c.position]));
    // Both stopped before the last event (the second job's job.enqueued).
    expect(consumers).toEqual({ metrics: before.lastPosition - 1, [webhookConsumer(hook.id)]: before.lastPosition - 1 });

    // The target goes on: a serve's dispatcher and metrics folder, and a new job.
    const clock = new ManualClock(T + 3_600_000);
    const conveyor = new Conveyor({ store: target, clock, config: { webhookMaxAttempts: 5, webhookAllowPrivate: true } });
    const calls: { headers: Record<string, string>; body: string }[] = [];
    const dispatcher = new WebhookDispatcher(conveyor, async (_url, init) => (calls.push({ headers: init.headers as Record<string, string>, body: String(init.body) }), new Response("ok")), {
      random: () => 0.5,
    });
    await conveyor.enqueue({ queue: "q", name: "after" });
    await target.sequenceEvents(100);
    await dispatcher.fanOut();
    while ((await dispatcher.deliverDue()) > 0);
    await new MetricsFolder(conveyor).fold();

    // Positions: the imported ones kept, the new one after them, none twice.
    const events = await target.listEvents();
    expect(events.slice(0, before.events.length)).toEqual(before.events);
    expect(events.map((e) => e.position)).toEqual(Array.from({ length: before.events.length + 1 }, (_, i) => before.events[0]!.position! + i));
    expect(new Set(events.map((e) => e.uid)).size).toBe(events.length);
    // Deliveries: the pending one sent (with its trace), the two events fanned out once each;
    // nothing that was delivered before is sent again.
    const bodies = calls.map((c) => JSON.parse(c.body) as { id: string; event: string; data: { name: string } });
    expect(bodies.map((b) => [b.event, b.data.name]).sort()).toEqual([
      ["job.completed", "x"],
      ["job.enqueued", "after"],
      ["job.enqueued", "later"],
    ]);
    expect(calls.find((c) => JSON.parse(c.body).event === "job.completed")!.headers.traceparent).toMatch(/^00-4bf92f3577b34da6a3ce929d0e0e4736-/);
    const all = await target.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 100);
    expect(all).toHaveLength(4);
    expect(new Set(all.map((d) => d.eventUid)).size).toBe(4);
    expect(all.every((d) => d.status === "succeeded")).toBe(true);
    // Metrics: every job counted once, whichever database folded its events.
    const enqueued = (await target.listMetricSamples()).filter((s) => s.name === "conveyor_jobs_enqueued_total");
    expect(enqueued).toEqual([{ tenantId: "default", name: "conveyor_jobs_enqueued_total", queue: "q", labels: "", le: "", value: 3 }]);
    const completed = (await target.listMetricSamples()).filter((s) => s.name === "conveyor_jobs_completed_total");
    expect(completed.map((s) => s.value)).toEqual([1]);
    expect(job.traceparent).toBe(TP);
  });

  it("a source whose newest events were all deleted: positions go on after the last one given, not after the rows left", async () => {
    const source = tmp.file(`pruned-${Date.now()}.db`);
    const store = new SqliteStore(source);
    const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
    await conveyor.init();
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "q", name: "x" });
    // No consumers: retention may delete every event.
    expect((await store.pruneEvents(T + 1, 100, 0)).expired).toBe(3);
    expect(await store.listEvents()).toEqual([]);
    expect(await store.lastEventPosition()).toBe(3);
    // SQLite itself goes on from there too.
    await conveyor.enqueue({ queue: "q", name: "y" });
    expect((await store.listEvents()).map((e) => e.position)).toEqual([4]);
    await store.pruneEvents(T + 1, 100, 0);
    await store.close();

    const target = await t.open();
    opened.push(target);
    expect((await importPostgres(target, fromString(await exportToString(source)))).ok).toBe(true);
    expect(await target.lastEventPosition()).toBe(4);
    await new Conveyor({ store: target, clock: new ManualClock(T) }).enqueue({ queue: "q", name: "z" });
    await target.sequenceEvents(10);
    expect((await target.listEvents()).map((e) => e.position)).toEqual([5]);
  });
});

describe.each(targets)("export and import of batches ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  const opened: PostgresStore[] = [];

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
  }, 120_000);

  afterAll(async () => {
    for (const s of opened.splice(0)) {
      await t.admin.exec(`DROP SCHEMA IF EXISTS "${s.schema}" CASCADE`);
      await s.close();
    }
    await t.close();
    tmp.cleanup();
  });

  it("carries a batch with its counts, state and metadata, and its jobs' batch; the imported batch goes on and finishes", async () => {
    const source = tmp.file(`batches-${Date.now()}.db`);
    const store = new SqliteStore(source);
    const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
    await conveyor.init();
    const { batch, jobs } = await conveyor.createBatch({ name: "import", metadata: { file: "a.csv" }, jobs: [{ queue: "b", name: "x" }, { queue: "b", name: "x" }, { queue: "b", name: "x" }] });
    const open = await conveyor.createBatch({ name: "still open" });
    const broker = new Broker(conveyor);
    const first = await broker.claim(["b"], "w");
    await broker.complete(first!.job.id, first!.job.leaseToken!, null);
    const before = await conveyor.getBatch(batch.id);
    expect(before).toMatchObject({ state: "running", counts: { waiting: 2, completed: 1 } });
    await store.close();

    const target = await t.open();
    opened.push(target);
    const report = await importPostgres(target, fromString(await exportToString(source)));
    expect(report.ok).toBe(true);
    expect(report.tables.find((tb) => tb.table === "batches")!.target.rows).toBe(2);
    const moved = new Conveyor({ store: target, clock: new ManualClock(T + 10) });
    expect(await moved.getBatch(batch.id)).toEqual(before);
    expect(await moved.getBatch(open.batch.id)).toEqual(open.batch);
    for (const j of jobs) expect((await moved.getJob(j.id)).batchId).toBe(batch.id);
    // The counts go on from where they were, and the batch finishes once.
    const targetBroker = new Broker(moved);
    for (let i = 0; i < 2; i++) {
      const lease = await targetBroker.claim(["b"], "w2");
      await targetBroker.complete(lease!.job.id, lease!.job.leaseToken!, null);
    }
    expect(await moved.getBatch(batch.id)).toMatchObject({ state: "completed", total: 3, counts: { completed: 3, waiting: 0, active: 0 }, finishedAt: T + 10 });
    expect((await moved.addToBatch(open.batch.id, [{ queue: "b", name: "y" }])).batch.total).toBe(1);
  });

  /**
   * A source with batches of every kind: one running (with a callback), one finished whose
   * completed jobs retention removed (its counts keep them), one open; in tenant acme, two open
   * batches of two jobs each (for the quota tests).
   */
  async function batchSource(): Promise<{ file: string; running: string; thinned: string; open: string }> {
    const file = tmp.file(`batch-source-${Date.now()}-${Math.random().toString(36).slice(2, 6)}.db`);
    const store = new SqliteStore(file);
    const clock = new ManualClock(T);
    const conveyor = new Conveyor({ store, clock });
    await conveyor.init();
    const running = await conveyor.createBatch({ name: "running", jobs: [{ queue: "b", name: "x" }], callback: { queue: "after", name: "notify", data: { to: "ops" } } });
    // Two jobs that complete and one that dies (retention keeps dead jobs, so the batch row stays).
    const thinned = await conveyor.createBatch({ name: "thinned", jobs: [{ queue: "t", name: "x" }, { queue: "t", name: "x" }, { queue: "t2", name: "x", maxAttempts: 1 }] });
    const broker = new Broker(conveyor);
    for (let i = 0; i < 2; i++) {
      const l = (await broker.claim(["t"], "w"))!;
      await broker.complete(l.job.id, l.job.leaseToken!, null);
    }
    const d = (await broker.claim(["t2"], "w"))!;
    await broker.fail(d.job.id, d.job.leaseToken!, "boom");
    expect(await store.deleteFinishedBefore(T + 1, 100)).toBe(2); // its completed jobs go; the batch stays with its dead job
    const open = await conveyor.createBatch({ name: "open" });
    const acme = tenantId("acme");
    await store.insertTenant({ id: acme, name: "acme", status: "active", createdAt: T, updatedAt: T });
    const a = await conveyor.forTenant(acme);
    for (let i = 0; i < 2; i++) await a.createBatch({ name: `acme ${i}`, jobs: [{ queue: "q", name: "x" }, { queue: "q", name: "x" }], open: true });
    await store.close();
    return { file, running: running.batch.id, thinned: thinned.batch.id, open: open.batch.id };
  }

  /** Rows of the tables an import writes, in the target ("not created": refused before the schema was). */
  const rowsIn = async (target: PostgresStore) => {
    const created = (await t.admin.query<{ r: string | null }>("SELECT to_regclass($1)::text AS r", [`"${target.schema}".batches`])).rows[0]!.r !== null;
    if (!created) return "not created";
    return Object.fromEntries(await Promise.all(["batches", "jobs", "tenants", "events"].map(async (tb) => [tb, Number((await t.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${target.schema}".${tb}`)).rows[0]!.n)])));
  };
  const nothingImported = { batches: 0, jobs: 0, tenants: 1, events: 0 }; // (the default tenant is the migration's)

  it("carries callbacks, and a finished batch whose jobs retention removed, with its counts as they were", async () => {
    const src = await batchSource();
    const target = await t.open();
    opened.push(target);
    expect((await importPostgres(target, fromString(await exportToString(src.file)))).ok).toBe(true);
    const from = new SqliteStore(src.file, { readOnly: true });
    try {
      for (const id of [src.running, src.thinned, src.open]) {
        expect(await target.forTenant(DEFAULT_TENANT).getBatch(id)).toEqual(await from.forTenant(DEFAULT_TENANT).getBatch(id));
      }
    } finally {
      await from.close();
    }
    expect(await target.forTenant(DEFAULT_TENANT).getBatch(src.running)).toMatchObject({ callback: { queue: "after", name: "notify", data: { to: "ops" } } });
    expect(await target.forTenant(DEFAULT_TENANT).getBatch(src.thinned)).toMatchObject({ state: "failed", total: 3, counts: { completed: 2, dead: 1 } });
    expect((await target.forTenant(DEFAULT_TENANT).listJobs({ batchId: src.thinned })).items.map((j) => j.state)).toEqual(["dead"]);
  });

  it("refuses, importing nothing: batch counts that don't match their jobs, a damaged batch line, another schema version", async () => {
    const src = await batchSource();
    const exported = await exportToString(src.file);
    const lines = exported.trim().split("\n");
    const header = JSON.parse(lines[0]!) as { schemaVersion: number; tables: { name: string; columns: string[] }[] };
    const columns = header.tables.find((tb) => tb.name === "batches")!.columns;
    const batchLine = lines.findIndex((l) => l.startsWith('{"t":"batches"') && l.includes(src.running));
    const tamper = (fn: (row: unknown[]) => void) => {
      const line = JSON.parse(lines[batchLine]!) as { t: string; r: unknown[] };
      fn(line.r);
      return [...lines.slice(0, batchLine), JSON.stringify(line), ...lines.slice(batchLine + 1)];
    };
    // The footer's checksum covers the rows: a changed count that the footer agrees with (a file
    // written that way) is what the counts check is for, so the footer is made to match.
    const refix = async (changed: string[]) => {
      const file = tmp.file(`tampered-${Date.now()}.jsonl`);
      const rows = changed.slice(1, -1);
      const { createHash } = await import("node:crypto");
      const footer = JSON.parse(changed.at(-1)!) as { tables: Record<string, { rows: number; checksum: string }> };
      const hash = createHash("sha256");
      for (const l of rows.filter((x) => x.startsWith('{"t":"batches"'))) hash.update(JSON.stringify((JSON.parse(l) as { r: unknown[] }).r) + "\n");
      footer.tables.batches!.checksum = hash.digest("hex");
      return { file, text: [changed[0], ...rows, JSON.stringify(footer)].join("\n") };
    };
    const waiting = columns.indexOf("jobs_waiting");
    const cases: [string, string, RegExp | string][] = [
      ["counts that don't match", (await refix(tamper((r) => (r[waiting] = Number(r[waiting]) + 1)))).text, new RegExp(`^the counts of batch ${src.running} \\(tenant default, running\\) don't match its jobs in the export: the file is inconsistent; nothing was imported$`)],
      ["a damaged batch line", [...lines.slice(0, batchLine), '{"t":"batches","r":[', ...lines.slice(batchLine + 1)].join("\n"), `line ${batchLine + 1} of the export is not JSON: the file is damaged`],
      ["another schema version", [JSON.stringify({ ...header, schemaVersion: header.schemaVersion - 1 }), ...lines.slice(1)].join("\n"), /^the export is of schema version \d+/],
    ];
    for (const [what, text, error] of cases) {
      const target = await t.open();
      opened.push(target);
      await expect(importPostgres(target, fromString(text)), what).rejects.toThrow(error);
      // Another version is refused from the header, before the target's schema is even created.
      expect(await rowsIn(target), what).toEqual(what === "another schema version" ? "not created" : nothingImported);
    }
  });

  it("a tenant's batches over the target's quotas (its own, or the deployment's defaults) are refused, importing nothing; within them, imported", async () => {
    const src = await batchSource();
    const exported = await exportToString(src.file);
    // acme has two open batches of two jobs each, and no batch quotas of its own.
    let target = await t.open();
    opened.push(target);
    await expect(importPostgres(target, fromString(exported), { quotaDefaults: { maxOpenBatches: 1 } })).rejects.toThrow(
      new ImportRefused("tenant acme would have 2 open batches, over its maxOpenBatches quota (1)"),
    );
    expect(await rowsIn(target)).toEqual(nothingImported);
    target = await t.open();
    opened.push(target);
    await expect(importPostgres(target, fromString(exported), { quotaDefaults: { maxJobsPerBatch: 1 } })).rejects.toThrow(
      new ImportRefused("tenant acme would have an open batch of 2 jobs, over its maxJobsPerBatch quota (1)"),
    );
    expect(await rowsIn(target)).toEqual(nothingImported);
    // Its own quota, set in the file, holds whatever the defaults.
    const store = new SqliteStore(src.file);
    await store.updateTenant(tenantId("acme"), { quotas: { maxOpenBatches: 1 } }, T);
    await store.close();
    target = await t.open();
    opened.push(target);
    await expect(importPostgres(target, fromString(await exportToString(src.file)), { quotaDefaults: { maxOpenBatches: 100 } })).rejects.toThrow(ImportRefused);
    expect(await rowsIn(target)).toEqual(nothingImported);
    // Within the limits: imported.
    target = await t.open();
    opened.push(target);
    expect((await importPostgres(target, fromString(exported), { quotaDefaults: { maxOpenBatches: 2, maxJobsPerBatch: 2 } })).ok).toBe(true);
    expect((await rowsIn(target)).batches).toBe(5);
  });
});
