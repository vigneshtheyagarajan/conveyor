// Export/import with everything tenant-related: a SQLite database with several tenants (quotas, a
// suspended one), tenant and system tokens, and an audit log, exported and imported into
// PostgreSQL (PGlite, and a real server with CONVEYOR_TEST_DATABASE_URL). The restored database
// holds the same state, goes on numbering after the highest ids, authenticates the same tokens,
// and enforces the same quotas. A file whose rows name a tenant it doesn't carry is refused.
import type { PGlite } from "@electric-sql/pglite";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { Authenticator, createSystemToken, createToken } from "../../src/api/auth.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { QuotaExceededError, TenantUnavailableError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { AuditActor, AuditInput } from "../../src/core/types.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { exportSqlite, importPostgres, TABLES } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { testSchema } from "../pg-schemas.js";
import { raw } from "../raw-sql.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");
const SYSTEM: AuditActor = { kind: "system", tokenId: "sys-token", requestId: "req-s" };
const entry = (actor: AuditActor, action: AuditInput["action"], targetId: string, at = T): AuditInput => ({ actor, action, targetId, at });

/** Two tenants besides default: acme with quotas (at its job limit), bravo suspended; tokens of every kind; an audit log. */
async function multiTenantSource(file: string) {
  const store = new SqliteStore(file);
  const clock = new ManualClock(T);
  const base = new Conveyor({ store, clock });
  await base.init();
  await store.insertTenant({ id: ACME, name: "Acme Inc.", status: "active", createdAt: T, updatedAt: T, quotas: { maxUnfinishedJobs: 3, maxEnqueuePerMinute: 50, maxWebhooks: 5, maxOpenBatches: 7, maxJobsPerBatch: 9, maxWorkers: 4, maxLabelsPerJob: 6 } }, entry(SYSTEM, "tenant.create", "acme"));
  await store.insertTenant({ id: BRAVO, name: "Bravo", status: "active", createdAt: T, updatedAt: T, quotas: { maxSchedules: 1 } }, entry(SYSTEM, "tenant.create", "bravo"));
  const system = await createSystemToken(store, "ops", T);
  const acmeAdmin = await createToken(store.forTenant(ACME), "admin", ["admin"], T, { actor: SYSTEM });
  const bravoAdmin = await createToken(store.forTenant(BRAVO), "admin", ["admin"], T, { actor: SYSTEM });
  const defaultAdmin = await createToken(store.forTenant(DEFAULT_TENANT), "admin", ["admin"], T);
  const byAcme: AuditActor = { kind: "tenant", tokenId: acmeAdmin.token.id, requestId: "req-a" };
  const a = base.sibling(ACME);
  const b = base.sibling(BRAVO);
  const jobs = [await a.enqueue({ queue: "emails", name: "send" }), await a.enqueue({ queue: "emails", name: "send", uniqueKey: "k" })];
  await a.enqueueFlow({ jobs: [{ key: "one", queue: "flows", name: "x" }] }); // the third unfinished job: acme is at its quota
  await a.pause("emails", byAcme);
  await new Scheduler(a).create({ name: "nightly", queue: "emails", jobName: "digest", cron: "0 3 * * *" }, byAcme);
  await new WebhookDispatcher(a).create({ url: "https://93.184.216.34/hook", events: ["*"] }, a, byAcme);
  await b.enqueue({ queue: "emails", name: "send" }); // the same queue name, another tenant
  // Concurrency groups: the same group limited differently in two tenants, and a job in it.
  await a.store.setGroupLimit("emails", "customer:1", 3, T);
  await b.store.setGroupLimit("emails", "customer:1", 1, T);
  await b.enqueue({ queue: "emails", name: "send", concurrencyKey: "customer:1" });
  await new Scheduler(b).create({ name: "nightly", queue: "emails", jobName: "digest", cron: "0 4 * * *" });
  await base.enqueue({ queue: "q", name: "x" });
  await store.setTenantStatus(BRAVO, "suspended", T + 5, entry(SYSTEM, "tenant.suspend", "bravo", T + 5));
  await store.close();
  return { system, acmeAdmin, bravoAdmin, defaultAdmin, jobs };
}

/** The tenant-related state, read through the stores (system level, so a suspended tenant's too). */
async function tenantState(store: Store) {
  const perTenant = async (id: typeof ACME) => {
    // Read bravo's rows with raw SQL: its views refuse it while it is suspended (as they should).
    const rows = async (table: string) => (await raw(store, `SELECT id FROM {${table}} WHERE tenant_id = '${id}' ORDER BY id`)).map((r) => String(r.id));
    return {
      usage: await store.tenantUsage(id, T),
      jobs: await rows("jobs"),
      schedules: await rows("schedules"),
      webhooks: await rows("webhooks"),
      tokens: await rows("api_tokens"),
      concurrencyKeys: (await raw(store, `SELECT id, concurrency_key FROM {jobs} WHERE tenant_id = '${id}' ORDER BY id`)).map((r) => [String(r.id), r.concurrency_key]),
      groupLimits: (await store.listGroupLimits(id, { queue: "emails" })).items,
      audit: (await store.listAudit({ tenantId: id, limit: 500 })).items,
    };
  };
  return {
    tenants: await store.listTenants(),
    systemTokens: await store.listSystemTokens(),
    audit: (await store.listAudit({ limit: 500 })).items,
    default: await perTenant(DEFAULT_TENANT),
    acme: await perTenant(ACME),
    bravo: await perTenant(BRAVO),
    acmeTokens: await store.forTenant(ACME).listTokens(),
  };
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

const targets: { name: string; setup(): Promise<{ open(): Promise<PostgresStore>; admin: Db; close(): Promise<void> }> }[] = [
  {
    name: "PGlite",
    async setup() {
      const pg: PGlite = await createPGlite();
      let n = 0;
      return { open: async () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `tt${++n}` }), admin: pgliteDb(pg, { shared: true }), close: () => pg.close() };
    },
  },
];
if (TEST_DATABASE_URL) {
  targets.push({
    name: "server",
    async setup() {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      return { open: () => connectPostgresStore(TEST_DATABASE_URL!, { schema: testSchema("tt") }), admin, close: () => admin.close() };
    },
  });
}

describe.each(targets)("export from SQLite with tenants, import into PostgreSQL ($name)", ({ setup }) => {
  let t: Awaited<ReturnType<(typeof targets)[number]["setup"]>>;
  let tmp: ReturnType<typeof tempDir>;
  let source: string;
  let made: Awaited<ReturnType<typeof multiTenantSource>>;
  let exported: string;
  const opened: PostgresStore[] = [];
  const open = async () => {
    const s = await t.open();
    opened.push(s);
    return s;
  };
  const counts = async (s: PostgresStore) =>
    Object.fromEntries(await Promise.all(TABLES.map(async (tb) => [tb.name, Number((await t.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${s.schema}".${tb.name}`)).rows[0]!.n)])));

  beforeAll(async () => {
    t = await setup();
    tmp = tempDir();
    source = tmp.file();
    made = await multiTenantSource(source);
    exported = await exportToString(source);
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

  it("the export carries tenants (status, quotas), system tokens, tokens with their tenant, and the audit log", () => {
    const header = JSON.parse(exported.split("\n")[0]!);
    const columns = Object.fromEntries(header.tables.map((tb: { name: string; columns: string[] }) => [tb.name, tb.columns]));
    expect(columns.tenants).toEqual(expect.arrayContaining(["id", "status", "max_unfinished_jobs", "max_schedules", "max_webhooks", "max_tokens", "max_enqueue_per_minute"]));
    expect(columns.system_tokens).toEqual(expect.arrayContaining(["id", "hash", "revoked_at", "expires_at"]));
    expect(columns.api_tokens).toContain("tenant_id");
    expect(columns.audit_log).toEqual(["id", "tenant_id", "actor_kind", "token_id", "action", "target_id", "at", "request_id", "changes", "details"]);
    const footer = JSON.parse(exported.trim().split("\n").at(-1)!);
    expect(footer.tables.tenants.rows).toBe(3);
    expect(footer.tables.system_tokens.rows).toBe(1);
    expect(footer.tables.api_tokens.rows).toBe(3);
    expect(footer.tables.audit_log.rows).toBeGreaterThanOrEqual(8);
    // Token hashes travel (they are the credential's record), never the secrets.
    for (const secret of [made.system.secret, made.acmeAdmin.secret, made.bravoAdmin.secret]) expect(exported).not.toContain(secret);
  });

  it("imports to the same state: tenants, quotas, status, tokens, usage and audit log, checked table by table", async () => {
    const target = await open();
    const report = await importPostgres(target, Readable.from([exported]));
    expect(report.ok).toBe(true);
    for (const tb of report.tables) expect(tb.target, tb.table).toEqual(tb.source);
    const src = new SqliteStore(source, { readOnly: true });
    try {
      expect(await tenantState(target)).toEqual(await tenantState(src));
    } finally {
      await src.close();
    }
    expect((await target.getTenant(BRAVO))!.status).toBe("suspended");
    // Every quota, the batch and worker quotas too.
    expect((await target.getTenant(ACME))!.quotas).toEqual({ maxUnfinishedJobs: 3, maxSchedules: null, maxWebhooks: 5, maxTokens: null, maxEnqueuePerMinute: 50, maxOpenBatches: 7, maxJobsPerBatch: 9, maxWorkers: 4, maxLabelsPerJob: 6 });
    // Each tenant's own limit of the same group, and the job's key, in its tenant.
    expect((await target.listGroupLimits(ACME, { queue: "emails" })).items).toMatchObject([{ tenantId: "acme", concurrencyKey: "customer:1", limit: 3 }]);
    expect((await target.listGroupLimits(BRAVO, { queue: "emails" })).items).toMatchObject([{ tenantId: "bravo", concurrencyKey: "customer:1", limit: 1 }]);
    expect((await raw(target, "SELECT tenant_id, concurrency_key FROM {jobs} WHERE concurrency_key IS NOT NULL")).map((r) => [r.tenant_id, r.concurrency_key])).toEqual([["bravo", "customer:1"]]);
  });

  it("goes on after the import: new ids after the highest, the same tokens authenticate, the same quotas hold", async () => {
    const target = await open();
    await importPostgres(target, Readable.from([exported]));
    // Identity sequences: the audit log and the history go on after the highest id imported.
    const lastAudit = Math.max(...(await target.listAudit({ limit: 500 })).items.map((e) => Number(e.id)));
    await target.updateTenant(ACME, { quotas: { maxTokens: 10 } }, T + 10, [entry(SYSTEM, "tenant.quota", "acme", T + 10)]);
    expect(Number((await target.listAudit({ limit: 1 })).items[0]!.id)).toBe(lastAudit + 1);
    const lastEvent = Number((await t.admin.query<{ m: string }>(`SELECT max(id) AS m FROM "${target.schema}".job_events`)).rows[0]!.m);
    await target.forTenant(ACME).appendJobEvent(made.jobs[0]!.id, "note", null, T + 10);
    expect((await target.forTenant(ACME).listJobEvents(made.jobs[0]!.id)).at(-1)!.id).toBe(lastEvent + 1);
    // Tokens: a tenant's authenticates as that tenant; a suspended tenant's is refused; the system token works.
    const auth = new Authenticator(target);
    expect(await auth.authenticate(`Bearer ${made.acmeAdmin.secret}`, "jobs:read", T)).toMatchObject({ kind: "tenant", tenantId: "acme", token: { id: made.acmeAdmin.token.id } });
    expect(await auth.authenticate(`Bearer ${made.defaultAdmin.secret}`, "admin", T)).toMatchObject({ kind: "tenant", tenantId: "default" });
    await expect(auth.authenticate(`Bearer ${made.bravoAdmin.secret}`, "jobs:read", T)).rejects.toThrow(TenantUnavailableError);
    expect(await auth.authenticate(`Bearer ${made.system.secret}`, "system", T)).toMatchObject({ kind: "system", token: { id: made.system.token.id } });
    // Quotas: acme is at its three unfinished jobs.
    const acme = new Conveyor({ store: target, clock: new ManualClock(T + 10) }).sibling(ACME);
    await expect(acme.enqueue({ queue: "emails", name: "send" })).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 3));
    // The unique key and the paused queue came along too.
    expect((await acme.store.getQueue("emails"))?.paused).toBe(true);
  });

  it("refuses a file with a row whose tenant isn't in it, importing nothing", async () => {
    // An export of an inconsistent database (a job of a tenant with no tenants row)...
    const broken = tmp.file("broken.db");
    await multiTenantSource(broken);
    const db = new DatabaseSync(broken);
    db.exec("INSERT INTO jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('orphan', 'q', 'x', 'waiting', 0, 0, 0, 'ghost')");
    db.close();
    const target = await open();
    await expect(importPostgres(target, Readable.from([await exportToString(broken)]))).rejects.toThrow(
      'the export has a jobs row of tenant "ghost", which is not among its tenants: the file is inconsistent; nothing was imported',
    );
    // ...and an edited file, without one of its tenants.
    const edited = exported
      .split("\n")
      .filter((line) => !line.startsWith('{"t":"tenants","r":["acme"'))
      .join("\n");
    expect(edited).not.toBe(exported);
    await expect(importPostgres(target, Readable.from([edited]))).rejects.toThrow(/row of tenant "acme", which is not among its tenants/);
    const after = await counts(target);
    expect(after).toEqual(Object.fromEntries(TABLES.map((tb) => [tb.name, tb.name === "tenants" ? 1 : 0])));
  });
});
