// Export and import (src/storage/transfer.ts) of what job deadlines added: jobs' deadlines
// (expires_at, expire_after_ms), expired jobs, queues' default deadlines and the audit log's
// details, across tenants; a job without a deadline as before; deadline data no Conveyor can have
// written refused, importing nothing. From SQLite to PostgreSQL on PGlite (and a real server when
// CONVEYOR_TEST_DATABASE_URL is set).
import type { PGlite } from "@electric-sql/pglite";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { jobView } from "../../src/api/serialize.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { exportSqlite, importPostgres, TABLES, type ExportHeader } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ACME = tenantId("acme");
const ACTOR = { kind: "tenant" as const, tokenId: "tok-1", requestId: "req-1" };

/** A SQLite database with every kind of deadline data, in two tenants. */
async function deadlineSource(file: string) {
  const store = new SqliteStore(file);
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store, clock });
  await conveyor.init();
  await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
  const acme = await conveyor.forTenant(ACME);
  const plain = await conveyor.enqueue({ queue: "q", name: "plain" });
  const relative = await conveyor.enqueue({ queue: "q", name: "rel", expireAfterMs: 60_000 });
  const overdue = await conveyor.enqueue({ queue: "late", name: "overdue", expiresAt: T + 10 });
  const delayed = await conveyor.enqueue({ queue: "q", name: "later", delayMs: 5_000, expiresAt: T + 60_000 });
  const blocked = await conveyor.enqueue({ queue: "q", name: "kid", dependsOn: [plain.id], expireAfterMs: 1_000 });
  const expired = await conveyor.enqueue({ queue: "gone", name: "x", expireAfterMs: 5 });
  await acme.updateQueue("q", { defaultExpireAfterMs: 30_000 }, ACTOR);
  const acmeJob = await acme.enqueue({ queue: "q", name: "acme" });
  const acmeExpired = await acme.enqueue({ queue: "gone", name: "y", expiresAt: T + 5 });
  clock.advance(5);
  await store.expireOverdue(clock.now(), 100);
  const acmeRetried = await acme.enqueue({ queue: "gone", name: "z", expiresAt: T + 6 });
  clock.advance(1);
  await store.expireOverdue(clock.now(), 100);
  await acme.retry(acmeRetried.id, { expiresAt: T + 90_000 }, ACTOR);
  await store.close();
  return { plain, relative, overdue, delayed, blocked, expired, acmeJob, acmeExpired, acmeRetried };
}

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

/** Everything deadline-related a tenant has, through the Store interface. */
async function deadlines(root: Store, tenant = DEFAULT_TENANT) {
  const v = root.forTenant(tenant);
  return { jobs: (await v.listJobs({ limit: 500 })).items, queues: await v.listQueues(), audit: (await v.listAudit({ limit: 100 })).items.map(({ id: _id, ...e }) => e), usage: await v.usage(T) };
}

const targets: { name: string; setup(): Promise<{ open(): Promise<PostgresStore>; admin: Db; close(): Promise<void> }> }[] = [
  {
    name: "PGlite",
    async setup() {
      const pg: PGlite = await createPGlite();
      let n = 0;
      return { open: async () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `xim${++n}` }), admin: pgliteDb(pg, { shared: true }), close: () => pg.close() };
    },
  },
];
if (TEST_DATABASE_URL) {
  targets.push({
    name: "server",
    async setup() {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      return { open: () => connectPostgresStore(TEST_DATABASE_URL!, { schema: testSchema("ximp") }), admin, close: () => admin.close() };
    },
  });
}

describe.each(targets)("export and import of deadlines, into PostgreSQL ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  let source: string;
  let made: Awaited<ReturnType<typeof deadlineSource>>;
  let exported: string;
  const opened: PostgresStore[] = [];
  const open = async () => {
    const s = await t.open();
    opened.push(s);
    return s;
  };
  const counts = async (s: PostgresStore) => Object.fromEntries(await Promise.all(TABLES.map(async (tb) => [tb.name, (await t.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${s.schema}".${tb.name}`)).rows[0]!.n])));
  const onlySeeded = (c: Record<string, number>) => Object.entries(c).every(([table, n]) => n === (table === "tenants" ? 1 : 0));

  /** The export with one row of `table` (found by `match`) changed by `edit`. */
  function edited(table: string, match: (row: Record<string, unknown>) => boolean, edit: (row: Record<string, unknown>) => void): string {
    const lines = exported.split("\n");
    const columns = (JSON.parse(lines[0]!) as ExportHeader).tables.find((x) => x.name === table)!.columns;
    const i = lines.findIndex((l) => {
      if (!l.startsWith(`{"t":"${table}"`)) return false;
      const r = (JSON.parse(l) as { r: unknown[] }).r;
      return match(Object.fromEntries(columns.map((c, k) => [c, r[k]])));
    });
    expect(i, `a ${table} row to edit`).toBeGreaterThan(0);
    const line = JSON.parse(lines[i]!) as { t: string; r: unknown[] };
    const row = Object.fromEntries(columns.map((c, k) => [c, line.r[k]]));
    edit(row);
    lines[i] = JSON.stringify({ t: table, r: columns.map((c) => row[c]) });
    return lines.join("\n");
  }

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
    source = tmp.file();
    made = await deadlineSource(source);
    exported = await exportToString(source);
  });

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

  it("carries deadlines, expired jobs, queue defaults and audit details, per tenant; a job without a deadline as before", async () => {
    const header = JSON.parse(exported.split("\n")[0]!) as ExportHeader;
    const cols = (name: string) => header.tables.find((x) => x.name === name)!.columns;
    expect(cols("jobs").slice(-3)).toEqual(["expire_after_ms", "concurrency_key", "tags"]);
    expect(cols("queues").slice(-8)).toEqual(["default_expire_after_ms", "breaker_failure_rate", "breaker_min_calls", "breaker_window_ms", "breaker_cooldown_ms", "breaker_max_cooldown_ms", "breaker_probes", "hours"]);
    expect(cols("audit_log").at(-1)).toBe("details");
    const target = await open();
    expect((await importPostgres(target, fromString(exported))).ok).toBe(true);
    const src = new SqliteStore(source, { readOnly: true });
    try {
      for (const tenant of [DEFAULT_TENANT, ACME]) expect(await deadlines(target, tenant)).toEqual(await deadlines(src, tenant));
    } finally {
      await src.close();
    }
    const v = target.forTenant(DEFAULT_TENANT);
    const a = target.forTenant(ACME);
    expect(await v.getJob(made.expired.id)).toMatchObject({ state: "expired", expireAfterMs: 5, expiresAt: T + 5 });
    expect(await v.getJob(made.blocked.id)).toMatchObject({ state: "blocked", expireAfterMs: 1_000, expiresAt: null });
    expect(await a.getQueue("q")).toMatchObject({ defaultExpireAfterMs: 30_000 });
    expect((await a.listAudit({ limit: 10 })).items.map((e) => [e.action, e.changes ?? e.details]).reverse()).toEqual([
      ["queue.update", { defaultExpireAfterMs: { from: 0, to: 30_000 } }],
      ["job.deadline", { from: { expireAfterMs: null, expiresAt: T + 6 }, to: { expireAfterMs: null, expiresAt: T + 90_000 } }],
    ]);
    expect(await a.usage(T)).toMatchObject({ expiredJobs: 1, jobsWithDeadline: 2 });
    // A job without a deadline: the same row (its two deadline columns empty), the same job, the same view.
    const plain = (await v.getJob(made.plain.id))!;
    expect(plain).toEqual({ ...made.plain, updatedAt: plain.updatedAt });
    expect(Object.keys(jobView(plain))).not.toContain("expiresAt");
    const plainLine = exported.split("\n").find((l) => l.includes(`"${made.plain.id}"`) && l.startsWith('{"t":"jobs"'))!;
    expect((JSON.parse(plainLine) as { r: unknown[] }).r.slice(-3)).toEqual([null, null, "[]"]);
  });

  it("a waiting job whose deadline passed before the import is imported as it was: the claim refuses it, and the first sweep expires it", async () => {
    const target = await open();
    await importPostgres(target, fromString(exported));
    const v = target.forTenant(DEFAULT_TENANT);
    expect(await v.getJob(made.overdue.id)).toMatchObject({ state: "waiting", expiresAt: T + 10 });
    const now = T + 1_000;
    expect(await v.countOverdue(now)).toEqual({ late: 1 });
    expect(await v.claimNext({ queues: ["late"], workerId: "w", leaseToken: "l", leaseExpiresAt: now + 1_000, now })).toBeUndefined();
    expect((await target.expireOverdue(now, 100)).jobs.map((x) => x.job.id)).toEqual([made.overdue.id]);
    expect((await v.getJob(made.overdue.id))?.state).toBe("expired");
  });

  const job = (id: () => string) => (row: Record<string, unknown>) => row.id === id();
  it.each<[string, string, (row: Record<string, unknown>) => boolean, (row: Record<string, unknown>) => void, string]>([
    ["an expired job with no deadline", "jobs", job(() => made.expired.id), (r) => (r.expires_at = null), "it is expired but has no deadline"],
    ["an expired job with a worker", "jobs", job(() => made.expired.id), (r) => (r.worker_id = "w1"), "it is expired but has a worker or a lease"],
    ["a waiting job whose relative deadline is not after its run time", "jobs", job(() => made.relative.id), (r) => (r.expires_at = r.run_at), "it is waiting with a relative deadline that is not after its run time"],
    ["a waiting job with a relative deadline but none counted", "jobs", job(() => made.relative.id), (r) => (r.expires_at = null), "it is waiting with a relative deadline (expire_after_ms) but no expires_at"],
    ["a blocked job whose relative deadline is already counted", "jobs", job(() => made.blocked.id), (r) => (r.expires_at = T + 1), "it is blocked with a relative deadline already counted (expires_at is set only once it is released)"],
    ["a negative expire_after_ms", "jobs", job(() => made.relative.id), (r) => (r.expire_after_ms = -5), "expire_after_ms -5 is not a whole number of ms of at least 1"],
    ["a fractional expire_after_ms", "jobs", job(() => made.relative.id), (r) => (r.expire_after_ms = 1.5), "expire_after_ms 1.5 is not a whole number of ms of at least 1"],
    ["a queue default below 0", "queues", (r) => r.tenant_id === ACME && r.name === "q", (r) => (r.default_expire_after_ms = -1), "default_expire_after_ms -1 is not a whole number of ms of 0 or more"],
    ["audit details that aren't JSON", "audit_log", (r) => r.action === "job.deadline", (r) => (r.details = "{oops"), "its details are not JSON"],
  ])("refuses %s, importing nothing", async (_what, table, match, edit, problem) => {
    const target = await open();
    await expect(importPostgres(target, fromString(edited(table, match, edit)))).rejects.toThrow(new RegExp(`^the export has an inconsistent ${table} row \\(.+\\): ${problem.replace(/[()]/g, "\\$&")}; nothing was imported$`));
    expect(onlySeeded(await counts(target))).toBe(true);
  });

  it("refuses a file of another schema version and a damaged file, importing nothing", async () => {
    const target = await open();
    await expect(importPostgres(target, fromString(exported.replace(/"schemaVersion":\d+/, '"schemaVersion":12')))).rejects.toThrow("the export is of schema version 12");
    const lines = exported.split("\n");
    const i = lines.findIndex((l) => l.includes(made.expired.id) && l.startsWith('{"t":"jobs"'));
    lines[i] = lines[i]!.slice(0, -5);
    await expect(importPostgres(target, fromString(lines.join("\n")))).rejects.toThrow(`line ${i + 1} of the export is not JSON: the file is damaged`);
    expect(onlySeeded(await counts(target))).toBe(true);
  });

  it("refuses a target that already has jobs of the same tenant, changing nothing", async () => {
    const target = await open();
    await target.migrate();
    await target.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
    const conveyor = await new Conveyor({ store: target, clock: new ManualClock(T) }).forTenant(ACME);
    await conveyor.enqueue({ queue: "q", name: "mine", expireAfterMs: 1_000 });
    const before = await counts(target);
    const mine = await deadlines(target, ACME);
    await expect(importPostgres(target, fromString(exported))).rejects.toThrow(`the target is not empty: ${target.schema}.tenants has 1 rows. Import only into an empty schema`);
    expect(await counts(target)).toEqual(before);
    expect(await deadlines(target, ACME)).toEqual(mine);
  });
});
