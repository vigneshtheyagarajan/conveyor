// The upgrade from the last released schema (version 9) to the current one, on SQLite, PGlite and
// (with CONVEYOR_TEST_DATABASE_URL) a real PostgreSQL server: a database written by the old
// release is migrated, and then every existing row is the default tenant's, unchanged; the old API
// tokens authenticate as default-tenant tokens; and a deployment that never creates a second
// tenant carries on as before (its jobs run, its queue stays paused, its schedule fires, its
// pending deliveries resume, no quota applies). `conveyor migrate --status` and `--dry-run` show
// the new steps first.
import { readFileSync } from "node:fs";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { checksumOf } from "../../src/storage/migrate.js";
import { Authenticator, hashToken } from "../../src/api/auth.js";
import { Broker } from "../../src/broker/broker.js";
import { main } from "../../src/cli/index.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ForbiddenError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, NO_JOB_LOG_CAPS, NO_QUOTAS } from "../../src/core/tenant.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import { PG_MIGRATIONS } from "../../src/storage/postgres/migrations.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION, type Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { testSchema } from "../pg-schemas.js";
import { raw } from "../raw-sql.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ADMIN_SECRET = "cvy_old-release-admin-secret";
const READER_SECRET = "cvy_old-release-reader-secret";

/** The tables version 9 had, each with its columns then and its key. */
const V9: Record<string, { columns: string; key: string }> = {
  jobs: {
    columns:
      "id, queue, name, payload, state, priority, attempts, max_attempts, backoff, timeout_ms, run_at, created_at, updated_at, started_at, finished_at, worker_id, lease_token, lease_expires_at, progress, result, last_error, unique_key, schedule_id, flow_id, flow_key, terminated_by",
    key: "id",
  },
  queues: { columns: "name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at", key: "name" },
  job_events: { columns: "id, job_id, type, data, at", key: "id" },
  schedules: { columns: "id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at", key: "id" },
  webhooks: { columns: "id, url, secret, events, queues, enabled, created_at", key: "id" },
  webhook_deliveries: { columns: "id, webhook_id, event, body, status, attempts, last_status_code, last_error, next_attempt_at, created_at, updated_at", key: "id" },
  api_tokens: { columns: "id, name, hash, scopes, created_at, last_used_at, revoked_at", key: "id" },
  job_dependencies: { columns: "child_id, parent_id, on_failure", key: "child_id, parent_id" },
  flow_events: { columns: "flow_id, event, reason, job_id, at, dispatched_at", key: "flow_id" },
};
/** The v9 tables that got a tenant_id. */
const GOT_TENANT = ["jobs", "queues", "schedules", "webhooks", "api_tokens", "job_dependencies", "flow_events"];

/** What the old release wrote: one of everything, in the version-9 schema. */
async function seedV9(store: Store): Promise<void> {
  const job = (id: string, rest: string) =>
    raw(store, `INSERT INTO {jobs} (id, queue, name, payload, state, run_at, created_at, updated_at${rest.split("|")[0]}) VALUES ('${id}', ${rest.split("|")[1]})`);
  await job("job-wait", `, unique_key|'q', 'send', '{"to":"a@example.com"}', 'waiting', ${T}, ${T}, ${T}, 'u1'`);
  await job("job-active", `, attempts, worker_id, lease_token, lease_expires_at, started_at|'q', 'send', 'null', 'active', ${T}, ${T}, ${T}, 1, 'w-old', 'lease-old', ${T + 3_600_000}, ${T}`);
  await job("job-dead", `, attempts, max_attempts, finished_at, last_error|'q', 'send', 'null', 'dead', ${T}, ${T}, ${T}, 3, 3, ${T}, 'boom'`);
  await job("job-child", `|'q', 'after', 'null', 'blocked', ${T}, ${T}, ${T}`);
  await job("job-f1", `, flow_id, flow_key, finished_at, result|'f', 'step', 'null', 'completed', ${T}, ${T}, ${T}, 'flow-1', 'a', ${T}, '"ok"'`);
  await raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure) VALUES ('job-child', 'job-wait', 'fail')");
  await raw(store, `INSERT INTO {job_events} (job_id, type, data, at) VALUES ('job-wait', 'enqueued', '{"state":"waiting"}', ${T})`);
  await raw(store, `INSERT INTO {flow_events} (flow_id, event, reason, job_id, at, dispatched_at) VALUES ('flow-1', 'flow.completed', NULL, NULL, ${T}, ${T})`);
  await raw(store, `INSERT INTO {queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at) VALUES ('emails', TRUE, 2, 0, 0, 3, ${T}, ${T})`);
  await raw(store, `INSERT INTO {schedules} (id, name, queue, job_name, cron, next_run_at, created_at, updated_at) VALUES ('sched-1', 'nightly', 'q', 'digest', '0 3 * * *', ${T + 60_000}, ${T}, ${T})`);
  await raw(store, `INSERT INTO {webhooks} (id, url, secret, events, created_at) VALUES ('hook-1', 'https://93.184.216.34/hook', 'whsec_old_release_secret_0123456789abcdef', '["*"]', ${T})`);
  await raw(
    store,
    `INSERT INTO {webhook_deliveries} (id, webhook_id, event, body, status, attempts, next_attempt_at, created_at, updated_at) VALUES ('del-1', 'hook-1', 'job.completed', '{}', 'pending', 1, ${T}, ${T}, ${T})`,
  );
  await raw(store, `INSERT INTO {api_tokens} (id, name, hash, scopes, created_at) VALUES ('tok-admin', 'ops', '${hashToken(ADMIN_SECRET)}', '["admin"]', ${T})`);
  await raw(store, `INSERT INTO {api_tokens} (id, name, hash, scopes, created_at) VALUES ('tok-reader', 'ci', '${hashToken(READER_SECRET)}', '["jobs:read"]', ${T})`);
}

/** Every v9 row, by its v9 columns, in key order. */
async function v9Rows(store: Store) {
  const out: Record<string, unknown[]> = {};
  for (const [table, { columns, key }] of Object.entries(V9)) out[table] = await raw(store, `SELECT ${columns} FROM {${table}} ORDER BY ${key}`);
  return out;
}

interface Backend {
  name: string;
  /** A store on a new database, migrated to version 9 only (as the old release left it). */
  createV9(): Promise<Store>;
  /** The environment and arguments that point the CLI at it (undefined: the CLI can't reach it). */
  cli?: { env: Record<string, string>; args: string[] };
  /** A new store on the same database. */
  reopen(): Promise<Store>;
  cleanup(): Promise<void>;
}

/** Run `migrate` with only the migrations up to version 9, as the old release would. */
async function atVersion9<T>(fn: () => Promise<T>): Promise<T> {
  const sqliteLater = MIGRATIONS.splice(9);
  const pgLater = PG_MIGRATIONS.splice(1);
  try {
    return await fn();
  } finally {
    MIGRATIONS.push(...sqliteLater);
    PG_MIGRATIONS.push(...pgLater);
  }
}

const backends: { name: string; make(): Promise<Backend> }[] = [
  {
    name: "SQLite",
    async make() {
      const tmp = tempDir();
      const file = tmp.file();
      return {
        name: "SQLite",
        createV9: async () => {
          const store = new SqliteStore(file);
          expect(await atVersion9(() => store.migrate())).toBe(9);
          return store;
        },
        cli: { env: { CONVEYOR_DATABASE_URL: "" }, args: ["--db", file] },
        reopen: async () => new SqliteStore(file),
        cleanup: async () => tmp.cleanup(),
      };
    },
  },
  {
    name: "PGlite",
    async make() {
      const pg = await createPGlite();
      const open = () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "upgrade" });
      return {
        name: "PGlite",
        createV9: async () => {
          const store = open();
          expect(await atVersion9(() => store.migrate())).toBe(9);
          return store;
        },
        reopen: async () => open(),
        cleanup: () => pg.close(),
      };
    },
  },
];
if (TEST_DATABASE_URL) {
  backends.push({
    name: "PostgreSQL server",
    async make() {
      const schema = testSchema("upg");
      const opened: PostgresStore[] = [];
      const open = async () => {
        const s = await connectPostgresStore(TEST_DATABASE_URL!, { schema });
        opened.push(s);
        return s;
      };
      return {
        name: "PostgreSQL server",
        createV9: async () => {
          const store = await open();
          expect(await atVersion9(() => store.migrate())).toBe(9);
          return store;
        },
        cli: { env: { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL!, CONVEYOR_DATABASE_SCHEMA: schema }, args: [] },
        reopen: open,
        cleanup: async () => {
          // The first store was closed by the test; the last one is open.
          await opened.at(-1)!.db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
          for (const s of opened) await s.close().catch(() => undefined);
        },
      };
    },
  });
}

/** Run the CLI in-process, capturing its output. */
async function cli(args: string[], env: Record<string, string>) {
  for (const [k, v] of Object.entries({ CONVEYOR_DB: "", CONVEYOR_LOG_LEVEL: "", CONVEYOR_AUTO_MIGRATE: "", ...env })) vi.stubEnv(k, v);
  const out: string[] = [];
  const err: string[] = [];
  const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
  const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
  try {
    const code = await main(args);
    return { code, stdout: out.join(""), stderr: err.join("") };
  } finally {
    o.mockRestore();
    e.mockRestore();
    vi.unstubAllEnvs();
  }
}

describe.each(backends)("upgrading from schema version 9 (the last release) on $name", ({ make }) => {
  let b: Backend;
  let before: Record<string, unknown[]>;
  let upgraded: Store;
  let statusOut = "";
  let dryRunOut = "";

  beforeAll(async () => {
    b = await make();
    const old = await b.createV9();
    await seedV9(old);
    before = await v9Rows(old);
    if (b.cli) {
      statusOut = (await cli(["migrate", "--status", ...b.cli.args], b.cli.env)).stdout;
      dryRunOut = (await cli(["migrate", "--dry-run", ...b.cli.args], b.cli.env)).stdout;
      expect((await cli(["migrate", ...b.cli.args], b.cli.env)).code).toBe(0);
    } else {
      const status = await old.migrationStatus();
      expect({ version: status.version, pending: status.pending.map((m) => m.version) }).toEqual({ version: 9, pending: [10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42] });
      expect(await old.migrate()).toBe(SCHEMA_VERSION);
    }
    if (b.name !== "PGlite") await old.close();
    upgraded = b.name === "PGlite" ? old : await b.reopen();
  }, 120_000);

  afterAll(async () => {
    await b?.cleanup();
  });

  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("migrate --status and --dry-run show the thirty-three new steps before anything is changed", () => {
    if (!b.cli) return; // PGlite has no CLI; its pending steps are checked in beforeAll
    expect(statusOut).toContain("schema version 9, this release: 42");
    expect(statusOut).toMatch(/pending:\n\s+10 {2}token expiry and rotation, webhook secret rotation\s+[0-9a-f]{64}\n\s+11 {2}tenants\s+[0-9a-f]{64}\n\s+12 {2}event log\s+[0-9a-f]{64}\n\s+13 {2}rate limit buckets\s+[0-9a-f]{64}\n\s+14 {2}job groups\s+[0-9a-f]{64}\n\s+15 {2}per-group limits\s+[0-9a-f]{64}\n\s+16 {2}priority aging\s+[0-9a-f]{64}\n\s+17 {2}audited queue changes\s+[0-9a-f]{64}\n\s+18 {2}per-queue retention\s+[0-9a-f]{64}\n\s+19 {2}job archive\s+[0-9a-f]{64}\n\s+20 {2}audit details\s+[0-9a-f]{64}\n\s+21 {2}batches\s+[0-9a-f]{64}\n\s+22 {2}worker registry and job labels\s+[0-9a-f]{64}\n\s+23 {2}stale worker indexes\s+[0-9a-f]{64}\n\s+24 {2}worker drain and unroutable jobs\s+[0-9a-f]{64}\n\s+25 {2}worker details\s+[0-9a-f]{64}\n\s+26 {2}worker quotas\s+[0-9a-f]{64}\n\s+27 {2}worker retention indexes\s+[0-9a-f]{64}\n\s+28 {2}worker list index\s+[0-9a-f]{64}\n\s+29 {2}job deadlines\s+[0-9a-f]{64}\n\s+30 {2}concurrency groups\s+[0-9a-f]{64}\n\s+31 {2}schedule keys and held jobs\s+[0-9a-f]{64}\n\s+32 {2}job tags\s+[0-9a-f]{64}\n\s+33 {2}job tag indexes\s+[0-9a-f]{64}\n\s+34 {2}schedule tags\s+[0-9a-f]{64}\n\s+35 {2}webhook tag filters\s+[0-9a-f]{64}\n\s+36 {2}archive tags\s+[0-9a-f]{64}\n\s+37 {2}job logs\s+[0-9a-f]{64}\n\s+38 {2}job log level counts\s+[0-9a-f]{64}\n\s+39 {2}job log retention\s+[0-9a-f]{64}\n\s+40 {2}per-tenant job log caps and job log metrics\s+[0-9a-f]{64}\n\s+41 {2}circuit breakers\s+[0-9a-f]{64}\n\s+42 {2}queue hours\s+[0-9a-f]{64}/);

    expect(dryRunOut).toMatch(/-- migration 10 \(token expiry and rotation, webhook secret rotation\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 11 \(tenants\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 12 \(event log\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 13 \(rate limit buckets\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 14 \(job groups\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 15 \(per-group limits\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 16 \(priority aging\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 17 \(audited queue changes\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 18 \(per-queue retention\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 19 \(job archive\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 20 \(audit details\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 21 \(batches\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 22 \(worker registry and job labels\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 23 \(stale worker indexes\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 24 \(worker drain and unroutable jobs\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 25 \(worker details\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 26 \(worker quotas\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 27 \(worker retention indexes\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 28 \(worker list index\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 29 \(job deadlines\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 30 \(concurrency groups\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 31 \(schedule keys and held jobs\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 32 \(job tags\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 33 \(job tag indexes\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 34 \(schedule tags\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 35 \(webhook tag filters\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 36 \(archive tags\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 37 \(job logs\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 38 \(job log level counts\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 39 \(job log retention\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 40 \(per-tenant job log caps and job log metrics\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 41 \(circuit breakers\), sha256 [0-9a-f]{64}/);
    expect(dryRunOut).toMatch(/-- migration 42 \(queue hours\), sha256 [0-9a-f]{64}/);
    for (const step of ["CREATE TABLE", "tenants", "system_tokens", "audit_log", "tenant_id", "max_unfinished_jobs", "group_limits", "concurrency_key", "idx_jobs_tag_0", "queue_breakers"]) expect(dryRunOut).toContain(step);
  });

  it("leaves every existing row as it was, in the default tenant", async () => {
    expect((await upgraded.migrationStatus()).version).toBe(SCHEMA_VERSION);
    expect(await v9Rows(upgraded)).toEqual(before);
    for (const table of GOT_TENANT) {
      const rows = await raw(upgraded, `SELECT tenant_id, count(*) AS n FROM {${table}} GROUP BY tenant_id`);
      expect(rows.map((r) => [r.tenant_id, Number(r.n)]), table).toEqual([["default", before[table]!.length]]);
    }
    expect(await upgraded.listTenants()).toEqual([{ id: "default", name: "Default", status: "active", createdAt: expect.any(Number), updatedAt: expect.any(Number), quotas: NO_QUOTAS, jobLogCaps: NO_JOB_LOG_CAPS }]);
    expect(await upgraded.listSystemTokens()).toEqual([]);
    expect((await upgraded.listAudit({})).items).toEqual([]);
    // Migration 13: no existing job is in a concurrency group, and no group has a limit.
    expect(Number((await raw(upgraded, "SELECT count(*) AS n FROM {jobs} WHERE concurrency_key IS NOT NULL"))[0]!.n)).toBe(0);
    expect(Number((await raw(upgraded, "SELECT count(*) AS n FROM {group_limits}"))[0]!.n)).toBe(0);
  });

  it("keeps the old tokens working, as default-tenant tokens with their scopes", async () => {
    const auth = new Authenticator(upgraded);
    expect(await auth.authenticate(`Bearer ${ADMIN_SECRET}`, "admin", T)).toMatchObject({ kind: "tenant", tenantId: "default", token: { id: "tok-admin", scopes: ["admin"] } });
    expect(await auth.authenticate(`Bearer ${READER_SECRET}`, "jobs:read", T)).toMatchObject({ kind: "tenant", tenantId: "default", token: { id: "tok-reader" } });
    await expect(auth.authenticate(`Bearer ${READER_SECRET}`, "jobs:write", T)).rejects.toThrow(ForbiddenError);
    // Tenant administration needs a system token, which an upgraded database doesn't have yet.
    await expect(auth.authenticate(`Bearer ${ADMIN_SECRET}`, "system", T)).rejects.toThrow(ForbiddenError);
  });

  it("carries on as before for a deployment that never creates a second tenant", async () => {
    const clock = new ManualClock(T + 1000);
    const conveyor = new Conveyor({ store: upgraded, clock });
    const broker = new Broker(conveyor, { random: () => 0.5 });
    expect(conveyor.tenant).toBe(DEFAULT_TENANT);
    // The unique key still holds, the paused queue is still paused.
    expect((await conveyor.enqueue({ queue: "q", name: "send", uniqueKey: "u1" })).id).toBe("job-wait");
    expect((await conveyor.queueSettings("emails")).paused).toBe(true);
    // The old worker's lease still completes its job; the waiting job runs and releases its dependent.
    expect((await broker.complete("job-active", "lease-old", { done: true })).state).toBe("completed");
    const lease = (await broker.claim(["q"], "w-new"))!;
    expect(lease.job.id).toBe("job-wait");
    await broker.complete(lease.job.id, lease.token, null);
    expect((await conveyor.getJob("job-child")).state).toBe("waiting");
    // The dead job retries; the flow's verdict is still there; the schedule fires its slot.
    expect((await conveyor.retry("job-dead")).state).toBe("waiting");
    expect((await conveyor.getFlow("flow-1")).outcome?.event).toBe("flow.completed");
    clock.advance(60_000);
    expect(await new Scheduler(conveyor).tick()).toHaveLength(1);
    // The old webhook has no tag filter: it is sent every event it was sent before.
    expect(await conveyor.store.getWebhook("hook-1")).toMatchObject({ events: ["*"], queues: [], tags: [], tagMatch: "all" });
    // The pending delivery resumes, as the default tenant's.
    expect((await upgraded.findPendingDeliveries(10)).map((d) => [d.id, d.tenantId])).toEqual([["del-1", "default"]]);
    // No quota applies: enqueueing in bulk is as before.
    expect(await conveyor.enqueueBulk(Array.from({ length: 50 }, () => ({ queue: "bulk", name: "x" })))).toHaveLength(50);
    expect(await upgraded.tenantUsage(DEFAULT_TENANT, clock.now())).toMatchObject({ tokens: 2, webhooks: 1, schedules: 1 });
    // Concurrency groups work on the upgraded schema: a job keeps its key, a limit is stored.
    const grouped = await conveyor.enqueue({ queue: "q", name: "send", concurrencyKey: "customer:1" });
    expect((await conveyor.getJob(grouped.id)).concurrencyKey).toBe("customer:1");
    expect(await conveyor.setGroupLimit("q", "customer:1", 2)).toMatchObject({ tenantId: DEFAULT_TENANT, limit: 2 });
  });
});

describe("docs/upgrading.md", () => {
  it("names this release's checksums of migrations 11 and 12 (which development databases must match)", () => {
    const doc = readFileSync(new URL("../../docs/upgrading.md", import.meta.url), "utf8");
    expect(doc).toContain(`| SQLite | \`${checksumOf(MIGRATIONS[10]!)}\` |`);
    expect(doc).toContain(`| PostgreSQL | \`${PG_MIGRATIONS.find((m) => m.version === 11)!.checksum}\` |`);
    expect(doc).toContain(`| SQLite | \`${checksumOf(MIGRATIONS[11]!)}\` |`);
    expect(doc).toContain(`| PostgreSQL | \`${PG_MIGRATIONS.find((m) => m.version === 12)!.checksum}\` |`);
  });

  it("names this release's checksums of migration 21 (batches), which databases of earlier builds of it don't match", () => {
    const doc = readFileSync(new URL("../../docs/upgrading.md", import.meta.url), "utf8");
    expect(doc).toContain(`| SQLite | \`${checksumOf(MIGRATIONS[20]!)}\` |`);
    expect(doc).toContain(`| PostgreSQL | \`${PG_MIGRATIONS.find((m) => m.version === 21)!.checksum}\` |`);
  });

  it("names this release's checksums of migration 29 (job deadlines), which a database migrated with an earlier build doesn't have", () => {
    const doc = readFileSync(new URL("../../docs/upgrading.md", import.meta.url), "utf8");
    expect(doc).toContain(`| SQLite | \`${checksumOf(MIGRATIONS[28]!)}\` |`);
    expect(doc).toContain(`| PostgreSQL | \`${PG_MIGRATIONS.find((m) => m.version === 29)!.checksum}\` |`);
  });
});
