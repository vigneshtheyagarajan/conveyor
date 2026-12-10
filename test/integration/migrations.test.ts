import { DatabaseSync } from "node:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import { checksumOf } from "../../src/storage/migrate.js";
import { MIGRATIONS, sqliteMigrations } from "../../src/storage/migrations.js";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { MAX_TAGS } from "../../src/core/types.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const LATEST = MIGRATIONS.length;

/** Create a database file at schema version `version`, the way an older release left it. */
function createAtVersion(file: string, version: number): DatabaseSync {
  const db = new DatabaseSync(file);
  db.exec("PRAGMA journal_mode = WAL");
  for (let i = 0; i < version; i++) db.exec(MIGRATIONS[i]!);
  db.exec(`PRAGMA user_version = ${version}`);
  return db;
}

const userVersion = (db: DatabaseSync) => Number((db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version);

/** Schema objects (tables, indexes) and their SQL, for comparing databases. */
function schemaOf(db: DatabaseSync) {
  return db.prepare("SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name").all();
}

// Rows written with only the columns each schema version had.
const OLD_JOB = {
  id: "job-old",
  queue: "emails",
  name: "send",
  payload: '{"to":"a@example.test","n":[1,2]}',
  state: "delayed",
  priority: 7,
  attempts: 2,
  max_attempts: 5,
  backoff: '{"type":"fixed","delayMs":250}',
  timeout_ms: 3000,
  run_at: T + 1000,
  created_at: T - 5000,
  updated_at: T - 10,
  started_at: T - 100,
  finished_at: null,
  worker_id: null,
  lease_token: null,
  lease_expires_at: null,
  progress: 0.5,
  result: null,
  last_error: "first try failed",
};

const EXPECTED_OLD_JOB: Job = {
  // Every row written before tenants existed is the default tenant's (migration 11).
  tenantId: DEFAULT_TENANT,
  id: "job-old",
  queue: "emails",
  name: "send",
  payload: { to: "a@example.test", n: [1, 2] },
  state: "delayed",
  priority: 7,
  attempts: 2,
  maxAttempts: 5,
  backoff: { type: "fixed", delayMs: 250 },
  timeoutMs: 3000,
  runAt: T + 1000,
  expiresAt: null,
  expireAfterMs: null,
  createdAt: T - 5000,
  updatedAt: T - 10,
  startedAt: T - 100,
  finishedAt: null,
  workerId: null,
  leaseToken: null,
  leaseExpiresAt: null,
  progress: 0.5,
  result: null,
  lastError: "first try failed",
  uniqueKey: null,
  concurrencyKey: null,
  scheduleId: null,
  flowId: null,
  flowKey: null,
  terminatedBy: null,
  traceparent: null,
  batchId: null,
  // Migration 13: jobs from before it have no tags.
  tags: [],
};

function insertRawRow(db: DatabaseSync, table: string, row: Record<string, string | number | null>) {
  const cols = Object.keys(row);
  db.prepare(`INSERT INTO ${table} (${cols.join(", ")}) VALUES (${cols.map(() => "?").join(", ")})`).run(...Object.values(row));
}

/** The tables migration 11 gave a tenant_id. */
const TENANT_TABLES = ["jobs", "job_dependencies", "queues", "schedules", "webhooks", "flow_events", "api_tokens"];

/** Seed one of everything that exists at `version`. */
function seed(db: DatabaseSync, version: number) {
  // From version 11 on, a row must name its tenant (the triggers refuse it otherwise).
  const insertRow = (d: DatabaseSync, table: string, row: Record<string, string | number | null>) =>
    insertRawRow(d, table, version >= 11 && TENANT_TABLES.includes(table) ? { ...row, tenant_id: "default" } : row);
  if (version >= 1) {
    insertRow(db, "jobs", OLD_JOB);
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-done", state: "completed", result: '{"ok":true}', finished_at: T, last_error: null });
  }
  if (version >= 2) {
    insertRow(db, "queues", {
      name: "emails",
      paused: 1,
      concurrency: 4,
      rate_limit_max: 10,
      rate_limit_interval_ms: 1000,
      default_max_attempts: 6,
      created_at: T - 9000,
      updated_at: T - 8000,
    });
  }
  if (version >= 3) {
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-unique", state: "waiting", unique_key: "user:1" });
    insertRow(db, "job_events", { job_id: "job-old", type: "enqueued", data: '{"state":"delayed"}', at: T - 5000 });
    insertRow(db, "job_events", { job_id: "job-old", type: "claimed", data: null, at: T - 100 });
  }
  if (version >= 4) {
    insertRow(db, "schedules", {
      id: "sched-1",
      name: "nightly",
      queue: "emails",
      job_name: "digest",
      payload: '{"kind":"daily"}',
      cron: "0 3 * * *",
      timezone: "Europe/London",
      enabled: 1,
      overlap: "skip",
      next_run_at: T + 3_600_000,
      last_run_at: T - 82_800_000,
      last_job_id: "job-old",
      created_at: T - 9000,
      updated_at: T - 1,
    });
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-scheduled", state: "waiting", schedule_id: "sched-1" });
  }
  if (version >= 5) {
    insertRow(db, "webhooks", {
      id: "hook-1",
      url: "https://example.test/hook",
      secret: "whsec_x",
      events: '["job.completed","job.dead"]',
      queues: '["emails"]',
      enabled: 1,
      created_at: T - 9000,
    });
    insertRow(db, "webhook_deliveries", {
      id: "del-1",
      webhook_id: "hook-1",
      event: "job.completed",
      body: '{"event":"job.completed"}',
      status: "failed",
      attempts: 5,
      last_status_code: 503,
      last_error: "HTTP 503",
      next_attempt_at: null,
      created_at: T - 5000,
      updated_at: T - 4000,
    });
  }
  if (version >= 6) {
    insertRow(db, "api_tokens", {
      id: "tok-1",
      name: "ops",
      hash: "abc123",
      scopes: '["admin"]',
      created_at: T - 9000,
      last_used_at: T - 10,
      revoked_at: null,
    });
  }
  if (version >= 9) {
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-child", state: "blocked", flow_id: "flow-1", flow_key: "child" });
    insertRow(db, "job_dependencies", { child_id: "job-child", parent_id: "job-old", on_failure: "continue" });
  }
  if (version >= 10) {
    insertRow(db, "api_tokens", {
      id: "tok-2",
      name: "ci",
      hash: "def456",
      scopes: '["jobs:read"]',
      created_at: T - 8000,
      last_used_at: null,
      revoked_at: null,
      expires_at: T + 60_000,
      replaced_by: "tok-1",
    });
    db.prepare("UPDATE webhooks SET previous_secret = 'whsec_old', previous_secret_expires_at = ? WHERE id = 'hook-1'").run(T + 1000);
  }
  if (version >= 30) {
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-grouped", state: "waiting", concurrency_key: "customer:1" });
    insertRawRow(db, "group_limits", { queue: "emails", concurrency_key: "customer:1", max_active: 2, created_at: T - 7000, updated_at: T - 6000, tenant_id: "default" });
  }
  if (version >= 32) {
    insertRow(db, "jobs", { ...OLD_JOB, id: "job-tagged", state: "waiting", tags: '["customer:42","spring-sale"]' });
  }
  if (version >= 34) db.prepare("UPDATE schedules SET tags = ? WHERE id = 'sched-1'").run('["nightly","report"]');
  if (version >= 35) db.prepare("UPDATE webhooks SET tags = ?, tag_match = 'any' WHERE id = 'hook-1'").run('["customer:42","vip"]');
  if (version >= 41) {
    insertRow(db, "queues", {
      tenant_id: "default",
      name: "guarded",
      created_at: T - 7000,
      updated_at: T - 7000,
      breaker_failure_rate: 0.25,
      breaker_min_calls: 10,
      breaker_window_ms: 30_000,
      breaker_cooldown_ms: 5_000,
      breaker_max_cooldown_ms: 60_000,
      breaker_probes: 2,
    });
    insertRow(db, "queue_breakers", {
      tenant_id: "default",
      queue: "guarded",
      state: "open",
      since: T - 100,
      open_until: T + 4_900,
      cooldown_ms: 5_000,
      window_start: T - 100,
      calls: 0,
      failures: 0,
      prev_calls: 0,
      prev_failures: 0,
      probe_successes: 0,
      updated_at: T - 100,
    });
  }
}

/** Check that everything seed(version) wrote reads back correctly through the Store. */
async function expectSeededData(store: SqliteStore, version: number) {
  if (version >= 1) {
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-old")).toEqual(EXPECTED_OLD_JOB);
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-done")).toMatchObject({ state: "completed", result: { ok: true }, finishedAt: T });
  }
  if (version >= 2) {
    expect(await store.forTenant(DEFAULT_TENANT).getQueue("emails")).toEqual({
      name: "emails",
      paused: true,
      concurrency: 4,
      rateLimitMax: 10,
      rateLimitIntervalMs: 1000,
      defaultMaxAttempts: 6,
      // Migration 41: every queue that existed has no circuit breaker.
      breaker: null,
      // Migration 42: queues from before have no hours.
      hours: null,
      createdAt: T - 9000,
      updatedAt: T - 8000,
    });
    expect(await store.forTenant(DEFAULT_TENANT).getBreaker("emails")).toBeUndefined();
  }
  if (version >= 41) {
    expect((await store.forTenant(DEFAULT_TENANT).getQueue("guarded"))?.breaker).toEqual({ failureRate: 0.25, minCalls: 10, windowMs: 30_000, cooldownMs: 5_000, maxCooldownMs: 60_000, probes: 2 });
    expect(await store.forTenant(DEFAULT_TENANT).getBreaker("guarded")).toMatchObject({ state: "open", openUntil: T + 4_900, cooldownMs: 5_000 });
  }
  if (version >= 3) {
    // The migrated job still holds its unique key: enqueueing the key again gives it back.
    const probe: Job = { ...EXPECTED_OLD_JOB, id: "probe", state: "waiting", uniqueKey: "user:1" };
    expect((await store.forTenant(DEFAULT_TENANT).insertJobs([probe], [])).jobs[0]?.id).toBe("job-unique");
    expect((await store.forTenant(DEFAULT_TENANT).listJobEvents("job-old")).map(({ type, data, at }) => ({ type, data, at }))).toEqual([
      { type: "enqueued", data: { state: "delayed" }, at: T - 5000 },
      { type: "claimed", data: null, at: T - 100 },
    ]);
  }
  if (version >= 4) {
    expect(await store.forTenant(DEFAULT_TENANT).getSchedule("sched-1")).toEqual({
      tenantId: DEFAULT_TENANT,
      id: "sched-1",
      name: "nightly",
      queue: "emails",
      jobName: "digest",
      payload: { kind: "daily" },
      cron: "0 3 * * *",
      timezone: "Europe/London",
      enabled: true,
      overlap: "skip",
      // Migration 15: no schedule made before it gives its jobs a key.
      concurrencyKey: null,
      nextRunAt: T + 3_600_000,
      lastRunAt: T - 82_800_000,
      lastJobId: "job-old",
      createdAt: T - 9000,
      updatedAt: T - 1,
      // Migration 34: schedules from before it give their jobs no tags.
      tags: version >= 34 ? ["nightly", "report"] : [],
    });
    expect((await store.forTenant(DEFAULT_TENANT).listJobs({ scheduleId: "sched-1" })).items.some((j) => ["delayed", "waiting", "active"].includes(j.state))).toBe(true);
  }
  if (version >= 5) {
    expect(await store.forTenant(DEFAULT_TENANT).getWebhook("hook-1")).toEqual({
      tenantId: DEFAULT_TENANT,
      id: "hook-1",
      url: "https://example.test/hook",
      secret: "whsec_x",
      events: ["job.completed", "job.dead"],
      queues: ["emails"],
      // Migration 35: webhooks from before it have no tag filter.
      tags: version >= 35 ? ["customer:42", "vip"] : [],
      tagMatch: version >= 35 ? "any" : "all",
      enabled: true,
      createdAt: T - 9000,
      // Migration 10: no rotation yet for a webhook made before it.
      previousSecret: version >= 10 ? "whsec_old" : null,
      previousSecretExpiresAt: version >= 10 ? T + 1000 : null,
    });
    expect(await store.forTenant(DEFAULT_TENANT).listDeliveries("hook-1", 10)).toEqual([
      {
        id: "del-1",
        webhookId: "hook-1",
        event: "job.completed",
        body: '{"event":"job.completed"}',
        status: "failed",
        attempts: 5,
        lastStatusCode: 503,
        lastError: "HTTP 503",
        nextAttemptAt: null,
        // Columns of the event log (migration 10): empty for deliveries made before it.
        eventUid: null,
        orderKey: null,
        seq: null,
        traceparent: null,
        createdAt: T - 5000,
        updatedAt: T - 4000,
      },
    ]);
  }
  if (version >= 6) {
    expect(await store.findTokenByHash("abc123")).toEqual({
      tenantId: DEFAULT_TENANT,
      id: "tok-1",
      name: "ops",
      hash: "abc123",
      scopes: ["admin"],
      createdAt: T - 9000,
      lastUsedAt: T - 10,
      revokedAt: null,
      // Migration 10: tokens made before it never expire and were never rotated.
      expiresAt: null,
      replacedBy: null,
    });
  }
  if (version >= 10) {
    expect(await store.findTokenByHash("def456")).toMatchObject({ id: "tok-2", expiresAt: T + 60_000, replacedBy: "tok-1" });
  }
  if (version >= 9) {
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-child")).toMatchObject({ state: "blocked", flowId: "flow-1", flowKey: "child", terminatedBy: null });
    expect(await store.forTenant(DEFAULT_TENANT).listDependencies("job-child")).toEqual([{ jobId: "job-old", onFailure: "continue" }]);
  }
  if (version >= 30) {
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-grouped")).toMatchObject({ state: "waiting", concurrencyKey: "customer:1" });
    expect(await store.forTenant(DEFAULT_TENANT).getGroupLimit("emails", "customer:1")).toEqual({
      tenantId: DEFAULT_TENANT,
      queue: "emails",
      concurrencyKey: "customer:1",
      limit: 2,
      createdAt: T - 7000,
      updatedAt: T - 6000,
    });
  }
  if (version >= 32) {
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-tagged")).toEqual({ ...EXPECTED_OLD_JOB, id: "job-tagged", state: "waiting", tags: ["customer:42", "spring-sale"] });
  }
}

describe("migrations", () => {
  let tmp: ReturnType<typeof tempDir>;
  let store: SqliteStore | undefined;

  beforeEach(() => {
    tmp = tempDir();
  });

  afterEach(async () => {
    if (store?.db.isOpen) await store.close();
    store = undefined;
    tmp.cleanup();
  });

  it("has one entry per schema version, ending at the version every backend shares", () => {
    expect(LATEST).toBe(42);
    expect(LATEST).toBe(SCHEMA_VERSION);
    for (const m of MIGRATIONS) expect(m.trim().length).toBeGreaterThan(0);
  });

  for (let version = 0; version <= LATEST; version++) {
    describe(`from schema version ${version}`, () => {
      it(`upgrades to version ${LATEST} and keeps all existing data`, async () => {
        const file = tmp.file();
        const old = createAtVersion(file, version);
        seed(old, version);
        old.close();

        store = new SqliteStore(file);
        expect(await store.migrate()).toBe(LATEST);
        expect(userVersion(store.db)).toBe(LATEST);
        await expectSeededData(store, version);
      });

      it("ends up with exactly the same schema as a fresh database", async () => {
        const file = tmp.file();
        const old = createAtVersion(file, version);
        seed(old, version);
        old.close();
        store = new SqliteStore(file);
        await store.migrate();

        const fresh = new SqliteStore(tmp.file("fresh.db"));
        await fresh.migrate();
        try {
          expect(schemaOf(store.db)).toEqual(schemaOf(fresh.db));
        } finally {
          await fresh.close();
        }
      });

      it("leaves a database that works for new writes and is safe to migrate again", async () => {
        const file = tmp.file();
        const old = createAtVersion(file, version);
        seed(old, version);
        old.close();
        store = new SqliteStore(file);
        await store.migrate();

        const job: Job = { ...EXPECTED_OLD_JOB, id: "job-new", uniqueKey: "k", concurrencyKey: "g", scheduleId: "s" };
        await store.forTenant(DEFAULT_TENANT).insertJob(job);
        await store.forTenant(DEFAULT_TENANT).appendJobEvent("job-new", "enqueued", null, T);
        expect(await store.migrate()).toBe(LATEST);
        expect(await store.forTenant(DEFAULT_TENANT).getJob("job-new")).toEqual(job);
        await expectSeededData(store, version);
      });
    });
  }

  it("keeps existing jobs' new columns empty after upgrading from before they existed", async () => {
    const file = tmp.file();
    const old = createAtVersion(file, 2);
    seed(old, 2);
    old.close();
    store = new SqliteStore(file);
    await store.migrate();
    expect(await store.forTenant(DEFAULT_TENANT).getJob("job-old")).toMatchObject({ uniqueKey: null, scheduleId: null });
  });

  describe("8 -> 9 (job dependencies)", () => {
    async function upgradedFromV8() {
      const file = tmp.file();
      const old = createAtVersion(file, 8);
      seed(old, 8);
      // A job mid-run and a dead one, as a live v8 database would have.
      insertRawRow(old, "jobs", { ...OLD_JOB, id: "job-running", state: "active", worker_id: "w1", lease_token: "tok", lease_expires_at: T + 60_000, attempts: 1 });
      insertRawRow(old, "jobs", { ...OLD_JOB, id: "job-dead", state: "dead", finished_at: T - 1, last_error: "gave up" });
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      return store;
    }

    it("keeps every existing job as it was, with empty flow and dependency fields and no edges", async () => {
      const s = await upgradedFromV8();
      const rows = s.db.prepare("SELECT id, state, flow_id, flow_key, terminated_by FROM jobs ORDER BY id").all();
      expect(rows).toEqual([
        { id: "job-dead", state: "dead", flow_id: null, flow_key: null, terminated_by: null },
        { id: "job-done", state: "completed", flow_id: null, flow_key: null, terminated_by: null },
        { id: "job-old", state: "delayed", flow_id: null, flow_key: null, terminated_by: null },
        { id: "job-running", state: "active", flow_id: null, flow_key: null, terminated_by: null },
        { id: "job-scheduled", state: "waiting", flow_id: null, flow_key: null, terminated_by: null },
        { id: "job-unique", state: "waiting", flow_id: null, flow_key: null, terminated_by: null },
      ]);
      expect(s.db.prepare("SELECT COUNT(*) AS n FROM job_dependencies").get()).toEqual({ n: 0 });
      expect(await s.reconcileBlocked(T, 100)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
      await expectSeededData(s, 8);
    });

    // Migration 9 recreates the unique index from migration 8 so that a blocked job holds its key.
    it("makes blocked jobs hold their unique key, like the other unfinished states", async () => {
      const s = await upgradedFromV8();
      const sql = (s.db.prepare("SELECT sql FROM sqlite_master WHERE name = 'idx_jobs_unique_unfinished'").get() as { sql: string }).sql;
      expect(sql).toContain("'blocked'");
      const [a, b] = ["job-unique", "job-unique-2"];
      const base = { ...EXPECTED_OLD_JOB, state: "blocked" as const, uniqueKey: "user:1" };
      expect((await s.forTenant(DEFAULT_TENANT).insertJobs([{ ...base, id: b }], [])).jobs[0]!.id).toBe(a);
    });

    it("lets new jobs depend on jobs written by the old version, and settles them as those finish", async () => {
      const s = await upgradedFromV8();
      const clock = new ManualClock(T);
      const conveyor = new Conveyor({ store: s, clock });
      const broker = new Broker(conveyor);
      const onRunning = await conveyor.enqueue({ queue: "emails", name: "after", dependsOn: ["job-running"] });
      const onDone = await conveyor.enqueue({ queue: "emails", name: "after", dependsOn: ["job-done"] });
      expect(onRunning.state).toBe("blocked");
      expect(onDone.state).toBe("waiting");
      await expect(conveyor.enqueue({ queue: "emails", name: "after", dependsOn: ["job-dead"] })).rejects.toThrow("dependency job-dead is already dead");

      clock.advance(10);
      await broker.complete("job-running", "tok", { ok: true });
      expect(await conveyor.getJob(onRunning.id)).toMatchObject({ state: "waiting", runAt: T + 10 });
      const retried = await conveyor.retry("job-dead");
      expect(retried.state).toBe("waiting");
    });
  });

  describe("31 -> 32 (job tags)", () => {
    it("gives every existing job no tags without changing anything else, and stores tags from then on", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 31);
      seed(old, 31);
      const rowsBefore = old.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      const rowsAfter = store.db.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      expect(rowsAfter).toEqual(rowsBefore.map((r) => ({ ...r, tags: "[]" })));
      for (const r of rowsAfter) expect((await store.forTenant(DEFAULT_TENANT).getJob(String(r.id)))?.tags).toEqual([]);
      const tagged: Job = { ...EXPECTED_OLD_JOB, id: "job-new", tags: ["customer:42"] };
      await store.forTenant(DEFAULT_TENANT).insertJob(tagged);
      expect(await store.forTenant(DEFAULT_TENANT).getJob("job-new")).toEqual(tagged);
    });

    it("adds jobs.tags as NOT NULL with the default '[]' (a job without tags)", async () => {
      store = new SqliteStore(tmp.file());
      await store.migrate();
      const column = (store.db.prepare("PRAGMA table_info(jobs)").all() as { name: string; notnull: number; dflt_value: string | null }[]).find((c) => c.name === "tags");
      expect(column).toMatchObject({ notnull: 1, dflt_value: "'[]'" });
    });
  });

  describe("32 -> 33 (job tag indexes)", () => {
    it("indexes the tags of existing jobs, one index per slot, so a tag filter finds them", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 32);
      seed(old, 32);
      const tags = Array.from({ length: MAX_TAGS }, (_, i) => `t${i}`);
      insertRawRow(old, "jobs", { ...OLD_JOB, id: "job-ten-tags", state: "waiting", tags: JSON.stringify(tags), tenant_id: "default" });
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      const indexes = (store.db.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_jobs_tag_%' ORDER BY name").all() as { name: string }[]).map((r) => r.name);
      expect(indexes).toEqual(Array.from({ length: MAX_TAGS }, (_, k) => `idx_jobs_tag_${k}`));
      // One entry per tag: the untagged jobs are in none of them.
      const entries = indexes.map((name) => Number((store!.db.prepare(`SELECT count(*) AS n FROM jobs INDEXED BY ${name} WHERE json_extract(tags, '$[${name.slice(-1)}]') IS NOT NULL`).get() as { n: number }).n));
      expect(entries).toEqual([2, 2, ...Array(MAX_TAGS - 2).fill(1)]);
      const view = store.forTenant(DEFAULT_TENANT);
      expect((await view.listJobs({ tags: ["spring-sale"] })).items.map((j) => j.id)).toEqual(["job-tagged"]);
      expect((await view.listJobs({ tags: ["t9", "customer:42"], tagMatch: "any" })).items.map((j) => j.id)).toEqual(["job-ten-tags", "job-tagged"]);
    });
  });

  describe("33 -> 34 (schedule tags)", () => {
    it("gives every existing schedule no tags, changing nothing else; a schedule given tags then fires jobs with them", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 33);
      seed(old, 33);
      const before = old.prepare("SELECT * FROM schedules ORDER BY id").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      expect(store.db.prepare("SELECT * FROM schedules ORDER BY id").all()).toEqual(before.map((r) => ({ ...r, tags: "[]" })));
      const view = store.forTenant(DEFAULT_TENANT);
      // (The seeded schedule skips runs while its last job is unfinished; this run must fire.)
      expect(await view.updateSchedule("sched-1", { tags: ["nightly"], overlap: "allow", updatedAt: T })).toBe(true);
      const schedule = (await view.getSchedule("sched-1"))!;
      expect(schedule.tags).toEqual(["nightly"]);
      const job: Job = { ...EXPECTED_OLD_JOB, id: "job-fired", state: "waiting", scheduleId: "sched-1", tags: schedule.tags };
      const fired = await view.fireSchedule({ scheduleId: "sched-1", slot: schedule.nextRunAt, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: schedule.nextRunAt + 86_400_000, now: T, job });
      expect(fired.outcome).toBe("fired");
      expect((await view.listJobs({ tags: ["nightly"] })).items.map((j) => j.id)).toEqual(["job-fired"]);
    });
  });

  describe("bulk actions' audit entries (details: migration 20)", () => {
    it("a bulk action's entry has its details, in an audit log that stays append-only", async () => {
      store = new SqliteStore(tmp.file());
      await store.migrate();
      const view = store.forTenant(DEFAULT_TENANT);
      const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
      const res = await conveyor.bulk("cancel", { queue: "emails" });
      const [entry] = (await view.listAudit({})).items;
      expect(entry).toMatchObject({ action: "jobs.bulk_cancel", targetId: res.id, details: { filter: { queue: "emails" }, changed: res.changed } });
      expect(() => store!.db.prepare("UPDATE audit_log SET details = '{}'").run()).toThrow("audit_log is append-only");
    });
  });

  describe("34 -> 35 (webhook tag filters)", () => {
    it("gives every existing webhook no tag filter (all its events, as before), changing nothing else; a tag_match other than all or any is refused", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 34);
      seed(old, 34);
      const before = old.prepare("SELECT * FROM webhooks ORDER BY id").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      expect(store.db.prepare("SELECT * FROM webhooks ORDER BY id").all()).toEqual(before.map((r) => ({ ...r, tags: "[]", tag_match: "all" })));
      expect(await store.forTenant(DEFAULT_TENANT).getWebhook("hook-1")).toMatchObject({ tags: [], tagMatch: "all" });
      expect(() => store!.db.prepare("UPDATE webhooks SET tag_match = 'most'").run()).toThrow(/CHECK constraint failed/);
    });
  });

  describe("35 -> 36 (archive tags)", () => {
    it("adds job_archive.tags as NOT NULL with the default '[]', changing no archived row", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 35);
      seed(old, 35);
      const before = old.prepare("SELECT * FROM job_archive ORDER BY id").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      expect(store.db.prepare("SELECT * FROM job_archive ORDER BY id").all()).toEqual(before.map((r) => ({ ...r, tags: "[]" })));
      const column = (store.db.prepare("PRAGMA table_info(job_archive)").all() as { name: string; notnull: number; dflt_value: string | null }[]).find((c) => c.name === "tags");
      expect(column).toMatchObject({ notnull: 1, dflt_value: "'[]'" });
    });
  });

  it("rolls back a migration that fails part-way and leaves the version unchanged", async () => {
    const file = tmp.file();
    store = new SqliteStore(file);
    await store.migrate();
    await store.forTenant(DEFAULT_TENANT).insertJob({ ...EXPECTED_OLD_JOB, id: "survivor" });

    MIGRATIONS.push("CREATE TABLE half_done (x INTEGER); ALTER TABLE jobs ADD COLUMN extra TEXT; SELECT * FROM no_such_table;");
    try {
      await expect(store.migrate()).rejects.toThrow(/no_such_table/);
    } finally {
      MIGRATIONS.pop();
    }
    expect(userVersion(store.db)).toBe(LATEST);
    const tables = store.db.prepare("SELECT name FROM sqlite_master WHERE name = 'half_done'").all();
    expect(tables).toEqual([]);
    const columns = (store.db.prepare("PRAGMA table_info(jobs)").all() as { name: string }[]).map((c) => c.name);
    expect(columns).not.toContain("extra");
    expect((await store.forTenant(DEFAULT_TENANT).getJob("survivor"))?.id).toBe("survivor");
  });

  it("applies a new migration on top of existing data", async () => {
    const file = tmp.file();
    store = new SqliteStore(file);
    await store.migrate();
    await store.forTenant(DEFAULT_TENANT).insertJob({ ...EXPECTED_OLD_JOB, id: "before" });
    MIGRATIONS.push("ALTER TABLE jobs ADD COLUMN note TEXT NOT NULL DEFAULT 'n/a';");
    try {
      expect(await store.migrate()).toBe(LATEST + 1);
      expect(userVersion(store.db)).toBe(LATEST + 1);
      expect(store.db.prepare("SELECT note FROM jobs WHERE id = 'before'").get()).toEqual({ note: "n/a" });
    } finally {
      MIGRATIONS.pop();
    }
  });

  // Regression (was KB-14): migration 8 enforces one unfinished job per (queue, unique key).
  // A database from before can hold several (the race this fixes created them). Creating the
  // index would fail on those, so the migration first keeps one job per key: an active one if
  // there is one (it is running; cancelling it would not undo that), otherwise the oldest. The
  // other waiting or delayed duplicates are cancelled (they have not run, and not running them
  // is what the key is for). Other active duplicates keep running but lose their key. Each
  // change is recorded as a job event naming the job that kept the key.
  it("resolves unfinished jobs that share a unique key before enforcing it", async () => {
    const file = tmp.file();
    const old = createAtVersion(file, 7);
    const job = (id: string, over: Record<string, string | number | null>) =>
      insertRawRow(old, "jobs", { ...OLD_JOB, id, queue: "q", state: "waiting", last_error: null, ...over });
    // queue q, key k1: three unfinished, none active -> keep the oldest
    job("j1a", { unique_key: "k1" });
    job("j1b", { unique_key: "k1" });
    job("j1c", { unique_key: "k1", state: "delayed" });
    // queue q, key k2: one waiting, two active -> keep the first active one
    job("j2a", { unique_key: "k2" });
    job("j2b", { unique_key: "k2", state: "active", worker_id: "w1", lease_token: "t1", lease_expires_at: T + 1000 });
    job("j2c", { unique_key: "k2", state: "active", worker_id: "w2", lease_token: "t2", lease_expires_at: T + 1000 });
    // left alone: the same key in another queue, finished jobs with the key, a key held once
    job("j3", { unique_key: "k1", queue: "other" });
    job("j4", { unique_key: "k1", state: "completed", finished_at: T });
    job("j5", { unique_key: "k2", state: "dead", finished_at: T });
    job("j6", { unique_key: "k3" });
    old.close();

    store = new SqliteStore(file);
    const before = Date.now();
    expect(await store.migrate()).toBe(LATEST);
    const after = Date.now();

    const get = async (id: string) => (await store!.forTenant(DEFAULT_TENANT).getJob(id))!;
    for (const id of ["j1a", "j2b", "j3", "j4", "j5", "j6"]) {
      const j = await get(id);
      expect({ id, changed: j.updatedAt !== OLD_JOB.updated_at }).toEqual({ id, changed: false });
    }
    for (const [id, kept, previous] of [
      ["j1b", "j1a", "waiting"],
      ["j1c", "j1a", "delayed"],
      ["j2a", "j2b", "waiting"],
    ] as const) {
      const j = await get(id);
      expect(j).toMatchObject({ state: "cancelled", leaseToken: null, leaseExpiresAt: null });
      expect(j.finishedAt).toBeGreaterThanOrEqual(before);
      expect(j.finishedAt).toBeLessThanOrEqual(after);
      const [event] = await store.forTenant(DEFAULT_TENANT).listJobEvents(id);
      expect(event).toMatchObject({ type: "cancelled", data: { previousState: previous, reason: "duplicate unique key", keptJobId: kept } });
    }
    expect(await get("j2c")).toMatchObject({ state: "active", uniqueKey: null, leaseToken: "t2" });
    expect((await store.forTenant(DEFAULT_TENANT).listJobEvents("j2c"))[0]).toMatchObject({ type: "unique_key_released", data: { uniqueKey: "k2", keptJobId: "j2b" } });

    // From now on the database itself refuses a second unfinished job with a key.
    await expect(store.forTenant(DEFAULT_TENANT).insertJob({ ...EXPECTED_OLD_JOB, id: "j7", state: "waiting", uniqueKey: "k1", queue: "q" })).rejects.toThrow(/UNIQUE/);
    await store.forTenant(DEFAULT_TENANT).insertJob({ ...EXPECTED_OLD_JOB, id: "j8", state: "completed", uniqueKey: "k1", queue: "q" });
  });

  describe("history (schema_migrations)", () => {
    const historyOf = (db: DatabaseSync) =>
      db.prepare("SELECT version, name, checksum, applied_at FROM schema_migrations ORDER BY version").all() as {
        version: number;
        name: string;
        checksum: string;
        applied_at: number | null;
      }[];

    it("records every migration with its name, the checksum of its SQL and when it was applied", async () => {
      store = new SqliteStore(tmp.file());
      const before = Date.now();
      await store.migrate();
      const rows = historyOf(store.db);
      expect(rows.map((r) => [r.version, r.name, r.checksum])).toEqual(sqliteMigrations().map((m) => [m.version, m.name, checksumOf(MIGRATIONS[m.version - 1]!)]));
      for (const r of rows) expect(r.applied_at).toBeGreaterThanOrEqual(before);
      expect(userVersion(store.db)).toBe(LATEST);
    });

    // Databases migrated before this table existed only have PRAGMA user_version. Their history
    // is recorded as it is (with no applied time) and the rest is applied as always.
    it.each([3, LATEST])("records the history of a database left at version %i by an older release, then upgrades it", async (version) => {
      const file = tmp.file();
      const old = createAtVersion(file, version);
      seed(old, version);
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      const rows = historyOf(store.db);
      expect(rows.map((r) => r.version)).toEqual(Array.from({ length: LATEST }, (_, i) => i + 1));
      expect(rows.filter((r) => r.applied_at === null).map((r) => r.version)).toEqual(Array.from({ length: version }, (_, i) => i + 1));
      await expectSeededData(store, version);
      expect(await store.migrate()).toBe(LATEST);
      expect(historyOf(store.db)).toEqual(rows);
    });

    // SQLite users see nothing change but the new table: a database an older release left at the
    // latest version has exactly the same schema objects afterwards, plus schema_migrations, and
    // the same user_version and data.
    it("changes nothing in a database an older release left at the latest version but adding schema_migrations", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, LATEST);
      seed(old, LATEST);
      const before = schemaOf(old);
      const rowsBefore = old.prepare("SELECT * FROM jobs ORDER BY id").all();
      old.close();
      store = new SqliteStore(file);
      await store.migrate();
      const after = schemaOf(store.db);
      expect(after.filter((o) => !before.some((b) => JSON.stringify(b) === JSON.stringify(o)))).toEqual([
        { type: "table", name: "schema_migrations", sql: expect.stringContaining("CREATE TABLE schema_migrations") },
      ]);
      expect(before.filter((b) => !after.some((o) => JSON.stringify(b) === JSON.stringify(o)))).toEqual([]);
      expect(userVersion(store.db)).toBe(LATEST);
      expect(store.db.prepare("SELECT * FROM jobs ORDER BY id").all()).toEqual(rowsBefore);
    });

    // A database an older release left at version 9 (the last release without schema_migrations;
    // MIGRATIONS 1-9 are byte-identical to that release's) gets schema_migrations, tenants, the
    // audit log (migrations 10, 11), the event log (12) job tags (32) and job logs (37): its jobs keep every
    // value they had (gaining an empty traceparent and no tags), and the events log starts empty.
    it("upgrades a version-9 database: the event log and metric samples are added, the pending-verdicts index goes, the jobs keep their values", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 9);
      seed(old, 9);
      const before = schemaOf(old);
      const rowsBefore = old.prepare("SELECT * FROM jobs ORDER BY id").all();
      old.close();
      store = new SqliteStore(file);
      await store.migrate();
      const after = schemaOf(store.db);
      const added = after.filter((o) => !before.some((b) => JSON.stringify(b) === JSON.stringify(o))).map((o) => `${String(o.type)} ${String(o.name)}`);
      for (const name of [
        "index idx_deliveries_order",
        "table event_consumers",
        "table event_sequence",
        "table events",
        "table metric_samples",
        "table schema_migrations",
        "trigger events_high_water",
        "trigger events_tenant_immutable",
        // Migration 13: job logs.
        "index idx_job_logs_attempt",
        "table job_log_attempts",
        "table job_log_usage",
        "table job_logs",
        "trigger job_log_attempts_released",
        "trigger job_log_attempts_tenant_immutable",
        "trigger job_logs_append_only",
        "trigger job_logs_counted",
        // Migration 15: job log retention.
        "index idx_jobs_ended",
        "trigger job_log_attempts_pruned",
        // Migration 16: per-tenant caps and metrics.
        "trigger job_log_attempts_dropped",
      ]) {
        expect(added).toContain(name);
      }
      // Gone: the index only the old way of delivering flow verdicts used (the other changed
      // objects are tables with new columns).
      const gone = before.filter((b) => !after.some((o) => o.name === b.name)).map((b) => String(b.name));
      expect(gone).toEqual(["idx_flow_events_pending"]);
      expect(userVersion(store.db)).toBe(LATEST);
      const rowsAfter = store.db.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      expect(rowsAfter).toHaveLength(rowsBefore.length);
      for (const [i, r] of (rowsBefore as Record<string, unknown>[]).entries()) {
        expect(rowsAfter[i]).toMatchObject({ ...r, traceparent: null, tags: "[]" });
      }
      expect(store.db.prepare("SELECT COUNT(*) AS n FROM events").get()).toEqual({ n: 0 });
    });

    // Migration 29 (job deadlines) adds a nullable column and partial indexes (and widens two that exist): every job an older
    // version wrote keeps all its values, has no deadline, and is not in the index.
    it("upgrades a version-28 database: jobs gain an empty deadline, queues no default one, everything else is kept, and the deadline index starts empty", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 28);
      seed(old, 28);
      const before = schemaOf(old);
      const rowsBefore = old.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      const queuesBefore = old.prepare("SELECT * FROM queues ORDER BY tenant_id, name").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      const after = schemaOf(store.db);
      const added = after.filter((o) => !before.some((b) => b.name === o.name)).map((o) => `${String(o.type)} ${String(o.name)}`);
      // (schema_migrations: a database made by createAtVersion has only PRAGMA user_version, like one an older release left.)
      expect(added).toEqual([
        "index idx_job_logs_attempt", // migration 37
        "index idx_jobs_concurrency_active", // migration 30
        "index idx_jobs_concurrency_waiting", // migration 31
        "index idx_jobs_ended", // migration 39
        "index idx_jobs_expired",
        "index idx_jobs_expiring",
        ...Array.from({ length: 10 }, (_, i) => `index idx_jobs_tag_${i}`), // migration 33
        "table group_limits", // migration 30
        "table job_log_attempts", // migration 37
        "table job_log_usage",
        "table job_logs",
        "table queue_breakers", // migration 41
        "table schema_migrations",
        "trigger group_limits_tenant_immutable",
        "trigger group_limits_tenant_required",
        "trigger job_log_attempts_dropped", // migrations 37 to 40
        "trigger job_log_attempts_pruned",
        "trigger job_log_attempts_released",
        "trigger job_log_attempts_tenant_immutable",
        "trigger job_logs_append_only",
        "trigger job_logs_counted",
        "trigger queue_breakers_tenant_immutable", // migration 41
      ]);
      expect(before.filter((b) => !after.some((o) => o.name === b.name))).toEqual([]);
      const rowsAfter = store.db.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      expect(rowsAfter).toEqual(rowsBefore.map((r) => ({ ...r, expires_at: null, expire_after_ms: null, concurrency_key: null, tags: "[]" })));
      expect(queuesBefore.length).toBeGreaterThan(0);
      expect(store.db.prepare("SELECT * FROM queues ORDER BY tenant_id, name").all()).toEqual(queuesBefore.map((q) => ({ ...q, default_expire_after_ms: 0, breaker_failure_rate: null, breaker_min_calls: null, breaker_window_ms: null, breaker_cooldown_ms: null, breaker_max_cooldown_ms: null, breaker_probes: null, hours: null })));
      expect(store.db.prepare("SELECT COUNT(*) AS n FROM jobs INDEXED BY idx_jobs_expiring WHERE state IN ('waiting', 'delayed') AND expires_at IS NOT NULL").get()).toEqual({ n: 0 });
      // The upgraded database takes deadlines like a new one.
      const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
      const job = await conveyor.enqueue({ queue: "emails", name: "send", expireAfterMs: 10 });
      expect((await store.expireOverdue(T + 10, 10)).jobs.map((t) => t.job.id)).toEqual([job.id]);
    });

    // Migrations 30 and 31 (concurrency groups) only add: a column every existing job has empty (no
    // group), the index of active grouped jobs, the empty group_limits table with its guards, a
    // schedule column (no existing schedule gives a key) and the index of waiting grouped jobs.
    it("upgrades a version-29 database: jobs and schedules gain an empty concurrency key, group_limits is added empty, nothing else changes", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 29);
      seed(old, 29);
      const before = schemaOf(old);
      const rowsBefore = old.prepare("SELECT * FROM jobs ORDER BY id").all() as Record<string, unknown>[];
      const schedulesBefore = old.prepare("SELECT * FROM schedules ORDER BY id").all() as Record<string, unknown>[];
      old.close();
      store = new SqliteStore(file);
      await store.migrate();
      const after = schemaOf(store.db);
      const notIn = (a: Record<string, unknown>[], b: Record<string, unknown>[]) =>
        a.filter((o) => !b.some((x) => JSON.stringify(x) === JSON.stringify(o))).map((o) => `${String(o.type)} ${String(o.name)}`);
      expect(notIn(after as Record<string, unknown>[], before as Record<string, unknown>[])).toEqual([
        "index idx_job_logs_attempt",
        "index idx_jobs_concurrency_active",
        "index idx_jobs_concurrency_waiting",
        "index idx_jobs_ended",
        ...Array.from({ length: 10 }, (_, i) => `index idx_jobs_tag_${i}`),
        "table group_limits",
        "table job_archive", // with its new column (36)
        "table job_log_attempts", // job logs (37 to 40)
        "table job_log_usage",
        "table job_logs",
        "table jobs", // with its new columns
        "table queue_breakers", // migration 41
        "table queues", // with its breaker settings (41)
        "table schedules", // with its new columns
        "table schema_migrations", // the runner's own (the version-29 file was written without it)
        "table tenants", // with the job log caps (40)
        "table webhooks", // with its tag filter (35)
        "trigger group_limits_tenant_immutable",
        "trigger group_limits_tenant_required",
        "trigger job_log_attempts_dropped",
        "trigger job_log_attempts_pruned",
        "trigger job_log_attempts_released",
        "trigger job_log_attempts_tenant_immutable",
        "trigger job_logs_append_only",
        "trigger job_logs_counted",
        "trigger queue_breakers_tenant_immutable", // migration 41
      ]);
      expect(notIn(before as Record<string, unknown>[], after as Record<string, unknown>[])).toEqual(["table job_archive", "table jobs", "table queues", "table schedules", "table tenants", "table webhooks"]);
      expect(userVersion(store.db)).toBe(LATEST);
      expect(store.db.prepare("SELECT * FROM jobs ORDER BY id").all()).toEqual(rowsBefore.map((r) => ({ ...r, concurrency_key: null, tags: "[]" })));
      expect(store.db.prepare("SELECT * FROM schedules ORDER BY id").all()).toEqual(schedulesBefore.map((r) => ({ ...r, concurrency_key: null, tags: "[]" })));
      expect(store.db.prepare("SELECT COUNT(*) AS n FROM group_limits").get()).toEqual({ n: 0 });
      expect((await store.forTenant(DEFAULT_TENANT).getSchedule("sched-1"))?.concurrencyKey).toBeNull();
      await expectSeededData(store, 29);
    });

    // Migration 38 counts the lines each attempt already has, per level, once; from then on the
    // trigger counts them as they are stored.
    it("upgrades a version-37 database with job logs: each attempt's lines are counted per level", async () => {
      const file = tmp.file();
      const old = createAtVersion(file, 37);
      old.exec(`INSERT INTO jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('j1', 'q', 'x', 'active', 0, 0, 0, 'default');
        INSERT INTO job_log_usage (tenant_id, bytes) VALUES ('default', 0);
        INSERT INTO job_log_attempts (job_id, attempt, job_attempt, lease_key, tenant_id) VALUES ('j1', 1, 1, 'k1', 'default'), ('j1', 2, 2, 'k2', 'default');
        INSERT INTO job_logs (job_id, seq, attempt, at, level, message, bytes) VALUES
          ('j1', 1, 1, 0, 'info', 'a', 65), ('j1', 2, 1, 0, 'error', 'b', 65), ('j1', 3, 1, 0, 'info', 'c', 65), ('j1', 4, 2, 0, 'debug', 'd', 65);`);
      old.close();
      store = new SqliteStore(file);
      expect(await store.migrate()).toBe(LATEST);
      const view = store.forTenant(DEFAULT_TENANT);
      expect((await view.listJobLogAttempts("j1"))!.map((a) => [a.attempt, a.lines, a.levels])).toEqual([
        [1, 3, { debug: 0, info: 2, warn: 0, error: 1 }],
        [2, 1, { debug: 1, info: 0, warn: 0, error: 0 }],
      ]);
      // The new trigger counts levels from here on.
      store.db.exec("INSERT INTO job_logs (job_id, seq, attempt, at, level, message, bytes) VALUES ('j1', 5, 2, 0, 'warn', 'e', 65)");
      expect((await view.listJobLogAttempts("j1"))![1]).toMatchObject({ lines: 2, bytes: 130, levels: { debug: 1, info: 0, warn: 1, error: 0 } });
    });

    it("refuses a database whose applied migration was edited since, changing nothing", async () => {
      const file = tmp.file();
      store = new SqliteStore(file);
      await store.migrate();
      store.db.prepare("UPDATE schema_migrations SET checksum = 'edited' WHERE version = 3").run();
      const before = schemaOf(store.db);
      const again = new SqliteStore(file);
      try {
        await expect(again.migrate()).rejects.toThrow(
          `migration 3 (unique keys and job history) was changed after it was applied: its checksum is ${checksumOf(MIGRATIONS[2]!)}, the database recorded edited`,
        );
        expect(schemaOf(again.db)).toEqual(before);
      } finally {
        await again.close();
      }
    });

    it("refuses a history that doesn't match the version", async () => {
      const file = tmp.file();
      store = new SqliteStore(file);
      await store.migrate();
      store.db.exec(`PRAGMA user_version = ${LATEST - 1}`);
      await expect(store.migrate()).rejects.toThrow(`schema_migrations records migration ${LATEST}, but the database is at version ${LATEST - 1}`);
    });
  });

  // Regression (was KB-15): a database migrated by a newer release was opened without
  // complaint, so older code (e.g. after a rollback) ran against a schema it didn't know.
  it("refuses a database from a newer schema version, naming both versions, and changes nothing", async () => {
    const file = tmp.file();
    const newer = createAtVersion(file, LATEST);
    seed(newer, LATEST);
    newer.exec(`PRAGMA user_version = ${LATEST + 2}`);
    const before = schemaOf(newer);
    newer.close();
    store = new SqliteStore(file);
    await expect(store.migrate()).rejects.toThrow(
      `database schema version ${LATEST + 2} is newer than this version of Conveyor supports (${LATEST})`,
    );
    expect(userVersion(store.db)).toBe(LATEST + 2);
    expect(schemaOf(store.db)).toEqual(before);
  });
});
