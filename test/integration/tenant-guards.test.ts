// No write lands without a tenant, on any backend. The database refuses it: SQLite's triggers
// refuse an insert that leaves tenant_id empty (its default, since SQLite can't add a NOT NULL
// column without one), PostgreSQL's NOT NULL without a default refuses an insert that leaves it
// out; both refuse moving a row to another tenant. And every path Conveyor writes through stamps
// the tenant: the same work done for two tenants leaves the same rows in each, and none in no
// tenant.
import { afterAll, beforeAll, beforeEach, afterEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { createSystemToken, createToken, hashToken, rotateToken } from "../../src/api/auth.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import { QuotaExceededError } from "../../src/core/errors.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { raw, TENANT_TABLES } from "../raw-sql.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ACME = tenantId("acme");

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

/**
 * The error a database gives for a write without a tenant: on SQLite the trigger's (tables that
 * got the column with ALTER TABLE, default '') or NOT NULL's (queues and schedules, rebuilt
 * without a default); on PostgreSQL NOT NULL's.
 */
const missingTenant = (backend: StoreSpec["backend"], table: string) =>
  backend === "sqlite"
    ? new RegExp(`^(${table}\\.tenant_id is required|NOT NULL constraint failed: ${table}\\.tenant_id)$`)
    : /null value in column "tenant_id" .* violates not-null constraint/;

describe.each(specs)("tenant guards: $name", (spec) => {
  let h: StoreHarness;
  let store: Store;

  beforeAll(async () => {
    await spec.prepare?.();
  }, 120_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  beforeEach(async () => {
    h = await spec.create();
    store = h.store;
    await store.migrate();
    // A parent job for the job_dependencies rows below (an edge needs an existing child).
    await raw(store, `INSERT INTO {jobs} (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('guard-child', 'q', 'x', 'blocked', 0, 0, 0, 'default')`);
  });
  afterEach(async () => {
    await h.cleanup();
  });

  describe.each(TENANT_TABLES)("$table", ({ table, columns }) => {
    it("refuses an insert that doesn't name the tenant", async () => {
      await expect(raw(store, `INSERT INTO {${table}} ${columns}`)).rejects.toThrow(missingTenant(spec.backend, table));
      const rows = await raw(store, `SELECT count(*) AS n FROM {${table}} WHERE tenant_id IS NULL OR tenant_id = ''`);
      expect(Number(rows[0]!.n)).toBe(0);
    });

    it("accepts the same insert with a tenant, and refuses moving the row to another tenant", async () => {
      const named = columns.replace(/\) VALUES \(/, ", tenant_id) VALUES (").replace(/\)$/, ", 'default')");
      await raw(store, `INSERT INTO {${table}} ${named}`);
      await expect(raw(store, `UPDATE {${table}} SET tenant_id = 'acme' WHERE tenant_id = 'default'`)).rejects.toThrow(new RegExp(`${table}\\.tenant_id can not change`));
      const rows = await raw(store, `SELECT tenant_id FROM {${table}} WHERE tenant_id = 'acme'`);
      expect(rows).toEqual([]);
    });

    // '' is SQLite's stand-in for "not given" (its trigger refuses it); PostgreSQL refuses it with
    // a check constraint, so both backends treat an empty tenant as no tenant.
    it("refuses an empty tenant", async () => {
      const empty = columns.replace(/\) VALUES \(/, ", tenant_id) VALUES (").replace(/\)$/, ", '')");
      await expect(raw(store, `INSERT INTO {${table}} ${empty}`)).rejects.toThrow(
        spec.backend === "sqlite" ? `${table}.tenant_id is required` : `violates check constraint "${table}_tenant_id_not_empty"`,
      );
    });
  });

  it("findCredential: a tenant's token with its tenant's status, or a system token, in one lookup", async () => {
    await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
    const mine = await createToken(store.forTenant(ACME), "a", ["admin"], T);
    const sys = await createSystemToken(store, "ops", T);
    expect(await store.findCredential(hashToken(mine.secret))).toEqual({ kind: "tenant", token: mine.token, tenantStatus: "active" });
    expect(await store.findCredential(hashToken(sys.secret))).toEqual({ kind: "system", token: sys.token });
    expect(await store.findCredential(hashToken("cvy_nope"))).toBeUndefined();
    await store.setTenantStatus(ACME, "suspended", T + 1);
    expect(await store.findCredential(hashToken(mine.secret))).toMatchObject({ kind: "tenant", tenantStatus: "suspended" });
    // A token whose tenant row is gone (no foreign key: tenants are never deleted by Conveyor).
    await raw(store, "DELETE FROM {tenants} WHERE id = 'acme'");
    expect(await store.findCredential(hashToken(mine.secret))).toMatchObject({ kind: "tenant", tenantStatus: null });
  });

  it("system tokens: listed, touched and revoked in their own table, outside every tenant", async () => {
    const { token } = await createSystemToken(store, "ops", T, { expiresAt: T + 1000 });
    expect(await store.listSystemTokens()).toEqual([token]);
    await store.touchSystemToken(token.id, T + 5);
    expect(await store.revokeSystemToken(token.id, T + 6)).toBe(true);
    expect(await store.revokeSystemToken(token.id, T + 7)).toBe(false);
    expect(await store.revokeSystemToken("nope", T)).toBe(false);
    expect(await store.listSystemTokens()).toEqual([{ ...token, lastUsedAt: T + 5, revokedAt: T + 6 }]);
    expect(await store.forTenant(DEFAULT_TENANT).listTokens()).toEqual([]);
  });

  it("quotas: each limited write is refused past its limit (nothing stored), null is unlimited, and usage counts", async () => {
    await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T, quotas: { maxUnfinishedJobs: 1, maxSchedules: 1, maxWebhooks: 1, maxTokens: 1 } });
    const v = store.forTenant(ACME);
    const job = (id: string) => ({ tenantId: ACME, id, queue: "q", name: "x", payload: null, state: "waiting" as const, priority: 0, attempts: 0, maxAttempts: 1, backoff: null, timeoutMs: 0, runAt: T, expiresAt: null, expireAfterMs: null, createdAt: T, updatedAt: T, startedAt: null, finishedAt: null, workerId: null, leaseToken: null, leaseExpiresAt: null, progress: 0, result: null, lastError: null, uniqueKey: null, scheduleId: null, flowId: null, flowKey: null, terminatedBy: null, traceparent: null, batchId: null, concurrencyKey: null, tags: [] });
    await v.insertJob(job("j1"));
    await expect(v.insertJob(job("j2"))).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 1));
    await expect(v.insertJobs([job("j3")], [])).rejects.toThrow(QuotaExceededError);
    expect(await v.getJob("j2")).toBeUndefined();
    const s = { tenantId: ACME, id: "s1", name: "s1", queue: "q", jobName: "x", payload: null, cron: "* * * * *", timezone: "UTC", enabled: true, overlap: "allow" as const, concurrencyKey: null, nextRunAt: T, lastRunAt: null, lastJobId: null, createdAt: T, updatedAt: T, tags: [] };
    await v.insertSchedule(s);
    await expect(v.insertSchedule({ ...s, id: "s2", name: "s2" })).rejects.toThrow(new QuotaExceededError("maxSchedules", 1));
    await createToken(v, "a", ["admin"], T);
    await expect(createToken(v, "b", ["admin"], T)).rejects.toThrow(new QuotaExceededError("maxTokens", 1));
    expect(await v.usage(T)).toEqual({ unfinishedJobs: 1, schedules: 1, webhooks: 0, tokens: 1, enqueuesLastMinute: 1, openBatches: 0, largestOpenBatch: 0, workers: 0 });
    const updated = await store.updateTenant(ACME, { quotas: { maxUnfinishedJobs: null } }, T + 1);
    expect(updated?.quotas).toEqual({ maxUnfinishedJobs: null, maxSchedules: 1, maxWebhooks: 1, maxTokens: 1, maxEnqueuePerMinute: null, maxOpenBatches: null, maxJobsPerBatch: null, maxWorkers: null, maxLabelsPerJob: null });
    await v.insertJob(job("j2"));
    expect(await store.tenantUsage(ACME, T)).toMatchObject({ unfinishedJobs: 2 });
    expect(await store.updateTenant(tenantId("nobody"), { status: "suspended" }, T)).toBeUndefined();
  });

  it("audit_log: append-only, never without a tenant; listed per tenant and across tenants; deleted by age", async () => {
    await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T }, { actor: { kind: "cli", tokenId: null, requestId: null }, action: "tenant.create", targetId: "acme", at: T });
    await store.forTenant(ACME).updateQueue("q", { paused: true }, T + 5, { actor: { kind: "tenant", tokenId: "tok", requestId: "r1" }, action: "queue.pause", targetId: "q", at: T + 5 });
    const all = await store.listAudit({});
    expect(all.items.map((e) => [e.tenantId, e.action, e.actor, e.requestId])).toEqual([
      ["acme", "queue.pause", { kind: "tenant", tokenId: "tok" }, "r1"],
      ["acme", "tenant.create", { kind: "cli", tokenId: null }, null],
    ]);
    expect((await store.forTenant(ACME).listAudit({})).items).toEqual(all.items);
    expect((await store.forTenant(DEFAULT_TENANT).listAudit({})).items).toEqual([]);
    expect((await store.listAudit({ tenantId: DEFAULT_TENANT })).items).toEqual([]);
    await expect(raw(store, "UPDATE {audit_log} SET action = 'x'")).rejects.toThrow("audit_log is append-only");
    await expect(raw(store, "INSERT INTO {audit_log} (tenant_id, actor_kind, action, target_id, at) VALUES ('', 'cli', 'x', 'y', 0)")).rejects.toThrow(/check constraint|CHECK constraint failed/i);
    expect(await store.deleteAuditBefore(T + 1, 10)).toBe(1);
    expect((await store.listAudit({})).items.map((e) => e.action)).toEqual(["queue.pause"]);
  });

  it("audit_log: the database refuses updates, and deletes other than retention's of entries older than its cutoff", async () => {
    const v = store.forTenant(DEFAULT_TENANT);
    const pause = (name: string, at: number) =>
      v.updateQueue(name, { paused: true }, at, { actor: { kind: "cli", tokenId: null, requestId: null }, action: "queue.pause", targetId: name, at });
    await pause("old", T);
    await pause("new", T + 100);
    const guard = /audit_log entries are deleted only by retention/;
    await expect(raw(store, "UPDATE {audit_log} SET target_id = 'x'")).rejects.toThrow("audit_log is append-only");
    await expect(raw(store, "DELETE FROM {audit_log}")).rejects.toThrow(guard);
    await expect(raw(store, `DELETE FROM {audit_log} WHERE target_id = 'old'`)).rejects.toThrow(guard);
    // The sweep moves the cutoff, then deletes what is older.
    expect(await store.deleteAuditBefore(T + 50, 10)).toBe(1);
    expect((await store.listAudit({})).items.map((e) => e.targetId)).toEqual(["new"]);
    // Still no deleting the entry after the cutoff; the cutoff doesn't move back, and stays.
    await expect(raw(store, "DELETE FROM {audit_log}")).rejects.toThrow(guard);
    await expect(raw(store, "UPDATE {audit_retention} SET cutoff = 0")).rejects.toThrow("the audit retention cutoff only moves forward");
    await expect(raw(store, "DELETE FROM {audit_retention}")).rejects.toThrow("the audit retention cutoff can not be deleted");
    await expect(raw(store, "INSERT INTO {audit_retention} (id, cutoff) VALUES (2, 0)")).rejects.toThrow();
    // A sweep with an older cutoff (retention made longer) doesn't move it back, and deletes nothing newer.
    expect(await store.deleteAuditBefore(T, 10)).toBe(0);
    expect(Number((await raw(store, "SELECT cutoff FROM {audit_retention}"))[0]!.cutoff)).toBe(T + 50);
  });

  it("job_dependencies: the database refuses an edge between jobs of different tenants, inserted directly in SQL", async () => {
    await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
    await raw(store, `INSERT INTO {jobs} (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('acme-job', 'q', 'x', 'waiting', 0, 0, 0, 'acme')`);
    await raw(store, `INSERT INTO {jobs} (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('default-job', 'q', 'x', 'waiting', 0, 0, 0, 'default')`);
    const crossing = /job_dependencies: a dependency edge can not cross tenants/;
    // The child in another tenant than the edge, the parent in another tenant than the edge.
    await expect(raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('guard-child', 'acme-job', 'fail', 'default')")).rejects.toThrow(crossing);
    await expect(raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('acme-job', 'default-job', 'fail', 'acme')")).rejects.toThrow(crossing);
    await expect(raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('acme-job', 'default-job', 'fail', 'default')")).rejects.toThrow(crossing);
    // Within one tenant it is fine, and so is a parent that no longer exists (edges outlive parents).
    await raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('guard-child', 'default-job', 'fail', 'default')");
    await raw(store, "INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('guard-child', 'gone', 'fail', 'default')");
    // Nor can an existing edge be moved across.
    await expect(raw(store, "UPDATE {job_dependencies} SET parent_id = 'acme-job' WHERE parent_id = 'gone'")).rejects.toThrow(crossing);
    expect((await raw(store, "SELECT child_id, parent_id FROM {job_dependencies} ORDER BY parent_id")).map((r) => `${r.child_id}->${r.parent_id}`)).toEqual(["guard-child->default-job", "guard-child->gone"]);
  });

  it("has the 'default' tenant, and refuses a tenant id that breaks the pattern", async () => {
    expect(await raw(store, "SELECT id, name, status FROM {tenants}")).toEqual([{ id: "default", name: "Default", status: "active" }]);
    for (const id of ["", "Acme", "-x", "a b", "a.b", "x".repeat(64)]) {
      await expect(raw(store, `INSERT INTO {tenants} (id, name, created_at, updated_at) VALUES ('${id}', 'n', 0, 0)`), id).rejects.toThrow();
    }
    await expect(raw(store, "INSERT INTO {tenants} (id, name, status, created_at, updated_at) VALUES ('ok', 'n', 'frozen', 0, 0)")).rejects.toThrow();
  });

  it("every write path stamps the tenant: the same work for two tenants leaves the same rows in each, and none without one", async () => {
    await raw(store, "DELETE FROM {jobs}"); // the guard row above
    const clock = new ManualClock(T);
    await store.insertTenant({ id: ACME, name: "Acme", status: "active", createdAt: T, updatedAt: T });
    for (const tenant of [DEFAULT_TENANT, ACME]) await workload(store, tenant, clock);

    for (const { table } of [...TENANT_TABLES, { table: "job_events" }, { table: "webhook_deliveries" }]) {
      // job_events and webhook_deliveries have no tenant column: counted through their parent.
      const sql =
        table === "job_events"
          ? "SELECT j.tenant_id, count(*) AS n FROM {job_events} e JOIN {jobs} j ON j.id = e.job_id GROUP BY j.tenant_id ORDER BY j.tenant_id"
          : table === "webhook_deliveries"
            ? "SELECT w.tenant_id, count(*) AS n FROM {webhook_deliveries} d JOIN {webhooks} w ON w.id = d.webhook_id GROUP BY w.tenant_id ORDER BY w.tenant_id"
            : `SELECT tenant_id, count(*) AS n FROM {${table}} GROUP BY tenant_id ORDER BY tenant_id`;
      const counts = (await raw(store, sql)).map((r) => [r.tenant_id, Number(r.n)]);
      expect(counts.length, `${table} has rows`).toBe(2);
      const [first, a] = counts[0] as [string, number];
      const [second, b] = counts[1] as [string, number];
      expect({ table, tenants: [first, second], same: a === b }).toEqual({ table, tenants: ["acme", "default"], same: true });
    }
    // Nothing reachable from a job or webhook of another tenant.
    for (const end of ["child_id", "parent_id"]) {
      const cross = await raw(store, `SELECT count(*) AS n FROM {job_dependencies} d JOIN {jobs} j ON j.id = d.${end} WHERE j.tenant_id <> d.tenant_id`);
      expect(Number(cross[0]!.n), end).toBe(0);
    }
  });
});

/**
 * A bit of everything, for one tenant, through the public APIs: queue settings, unique keys, a
 * flow with a verdict, dependencies, completion, failure, cancel and retry, a reaped lease,
 * schedules fired by the (cross-tenant) scheduler tick, webhooks with deliveries, tokens.
 */
async function workload(store: Store, tenant: TenantId, clock: ManualClock): Promise<void> {
  const conveyor = new Conveyor({ store, tenant, clock, config: { leaseMs: 1000, heartbeatMs: 100, webhookAllowPrivate: true } });
  const broker = new Broker(conveyor, { random: () => 0.5 });
  const maintenance = new Maintenance(conveyor, { random: () => 0.5 });
  const dispatcher = new WebhookDispatcher(conveyor, async () => new Response("ok"));
  await conveyor.updateQueue("emails", { concurrency: 2 });
  const hook = await dispatcher.create({ url: "https://hooks.example.test/h", events: ["*"] });

  const keyed = await conveyor.enqueue({ queue: "emails", name: "send", uniqueKey: "k" });
  expect((await conveyor.enqueue({ queue: "emails", name: "send", uniqueKey: "k" })).id).toBe(keyed.id);
  const done = (await broker.claim(["emails"], "w"))!;
  const completed = await broker.complete(done.job.id, done.token, { ok: true });
  await store.sequenceEvents(1000);
  await dispatcher.fanOut();
  while ((await dispatcher.deliverDue()) > 0);

  const dependent = await conveyor.enqueue({ queue: "emails", name: "after", dependsOn: [keyed.id] });
  const flow = await conveyor.enqueueFlow({
    jobs: [
      { key: "a", queue: "flows", name: "step" },
      { key: "b", queue: "flows", name: "step", dependsOn: ["a"] },
    ],
  });
  const a = (await broker.claim(["flows"], "w"))!;
  await broker.complete(a.job.id, a.token, "a");
  const b = (await broker.claim(["flows"], "w"))!;
  await broker.fail(b.job.id, b.token, "boom", { unrecoverable: true });
  expect((await conveyor.getFlow(flow.id)).status).toBe("failed");
  await store.sequenceEvents(1000);
  await dispatcher.fanOut();
  while ((await dispatcher.deliverDue()) > 0);

  const cancelled = await conveyor.enqueue({ queue: "other", name: "x" });
  await conveyor.cancel(cancelled.id);
  await conveyor.retry(cancelled.id);

  // A lease that expires and is reaped (a retry), then runs again and completes.
  const lost = (await broker.claim(["other"], "w"))!;
  clock.advance(5_000);
  expect(await maintenance.reap()).toBe(1);
  clock.advance(60_000);
  await maintenance.promote();
  const again = (await broker.claim(["other"], "w"))!;
  expect(again.job.id).toBe(lost.job.id);
  await broker.complete(again.job.id, again.token, null);

  // The tick fires every tenant's due schedules; this one is then turned off, so that the next
  // tenant's tick doesn't fire it again.
  const scheduler = new Scheduler(conveyor);
  const schedule = await scheduler.create({ name: "nightly", queue: "reports", jobName: "run", cron: "* * * * *" });
  clock.advance(61_000);
  await scheduler.tick();
  await scheduler.update(schedule.id, { enabled: false });
  await maintenance.reconcile();
  // Concurrency groups: a job with a key, and its group's limit set, changed, and another set and
  // removed. (Before the last delivery pass: the enqueue records an event.)
  await conveyor.enqueue({ queue: "grouped", name: "x", concurrencyKey: "customer:1" });
  await conveyor.setGroupLimit("grouped", "customer:1", 2);
  await conveyor.setGroupLimit("grouped", "customer:1", 3);
  await conveyor.setGroupLimit("grouped", "customer:2", 1);
  expect(await conveyor.deleteGroupLimit("grouped", "customer:2")).toBeDefined();
  // Every event of this tenant delivered before the next tenant's turn (a pass delivers every tenant's events, so what is left over would be delivered, and counted, in the next one).
  await store.sequenceEvents(1000);
  await dispatcher.fanOut();
  while ((await dispatcher.deliverDue()) > 0);

  const { token } = await createToken(conveyor.store, "ops", ["admin"], clock.now());
  await rotateToken(conveyor.store, token.id, clock.now(), { graceSeconds: 60 });
  await dispatcher.rotateSecret(hook.id, { graceSeconds: 60 });
  expect((await conveyor.getJob(dependent.id)).state).toBe("waiting");
  await dispatcher.stop();
}
