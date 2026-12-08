// The tenant contract: what one tenant can do to another's data through every layer (the store's
// views, Conveyor, Broker, Worker, Scheduler, Maintenance, webhooks), on every backend. Run by
// sqlite-store.test.ts and postgres-store.test.ts next to the store contract, with the same test
// names on each backend.
//
// Every test works in two non-default tenants, A ("acme") and B ("bravo"), and ends by checking
// that nothing was written to the default tenant (the "default tenant trap": a write that forgot
// its tenant would land there if anything defaulted to it).
//
// "Every TenantStore method" runs each method twice, in two fresh stores seeded the same way:
// once where tenant A's ids don't exist at all, once where they are A's. B calls the method with
// A's ids. The result, and B's rows afterwards, must be the same both times (a foreign id is
// indistinguishable from a missing one), and A's rows must not change.
import { readFileSync } from "node:fs";
import ts from "typescript";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import { LocalRateLimiter } from "../../src/ratelimit/limiter.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { dependencyNotFound } from "../../src/storage/shared.js";
import { webhookConsumer, type Store, type TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import type { AuditAction, AuditInput } from "../../src/core/types.js";
import { makeDelivery, makeJob, makeQueue, makeSchedule, makeToken, makeWebhook, T } from "./store-contract.js";

export const A = tenantId("acme");
export const B = tenantId("bravo");
const TENANT_TABLES = ["jobs", "job_dependencies", "queues", "schedules", "webhooks", "flow_events", "api_tokens", "events", "event_consumers", "metric_samples"];

type MethodName = Exclude<keyof TenantStore, "tenantId">;

/** The methods of the TenantStore interface, read from its source (so a new one can't be missed). */
export function tenantStoreMethods(): string[] {
  const file = "src/storage/store.ts";
  const sf = ts.createSourceFile(file, readFileSync(file, "utf8"), ts.ScriptTarget.Latest, true);
  const names: string[] = [];
  sf.forEachChild((n) => {
    if (ts.isInterfaceDeclaration(n) && n.name.text === "TenantStore") {
      for (const m of n.members) if (ts.isMethodSignature(m)) names.push(m.name.getText(sf));
    }
  });
  return names;
}

/** Create the tenants a test uses. */
async function createTenants(store: Store, ...ids: TenantId[]): Promise<void> {
  for (const id of ids) await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
}

/**
 * The same rows, by the same names, for `tenant`, with ids prefixed by `p` ("a-parent", ...).
 * A's are older and of higher priority than B's: what a leaking claim would pick first.
 */
async function seed(store: Store, tenant: TenantId, p: "a" | "b"): Promise<void> {
  const v = store.forTenant(tenant);
  const older = p === "a" ? -60_000 : 0;
  const job = (over: Parameters<typeof makeJob>[0]) => makeJob({ tenantId: tenant, ...over });
  await v.updateQueue("emails", { concurrency: 5 }, T);
  await v.updateQueue("audited", { paused: true }, T, audit("queue.pause", "audited"));
  // The same tags in both tenants: a tag filter must find only the tenant's own.
  const parent = job({ id: `${p}-parent`, queue: "emails", uniqueKey: "k", priority: p === "a" ? 100 : 0, runAt: T + older, createdAt: T + older, tags: ["customer:1", "campaign:spring"] });
  await v.insertJobs([parent], [{ jobId: parent.id, type: "enqueued", data: null, at: T }]);
  await v.insertJobs([job({ id: `${p}-child`, queue: "emails", state: "blocked" })], [], [{ childId: `${p}-child`, parentId: parent.id, onFailure: "fail" }]);
  await v.insertJob(job({ id: `${p}-only`, queue: "emails", uniqueKey: `only-${p}`, priority: p === "a" ? 100 : 0, runAt: T + older, tags: ["customer:1"] }));
  await v.insertJob(job({ id: `${p}-active`, queue: "work", state: "active", leaseToken: `${p}-lease`, leaseExpiresAt: T + 1000, attempts: 1, workerId: "w", startedAt: T }));
  await v.insertJob(job({ id: `${p}-dead`, queue: "work", state: "dead", attempts: 3, maxAttempts: 3, finishedAt: T, lastError: "boom", tags: ["campaign:spring"] }));
  await v.insertJob(job({ id: `${p}-delayed`, queue: "work", state: "delayed", runAt: T + 60_000 }));
  await v.insertFlow({
    id: `${p}-flow`,
    jobs: [job({ id: `${p}-f1`, queue: "flows", flowId: `${p}-flow`, flowKey: "one" }), job({ id: `${p}-f2`, queue: "flows", state: "blocked", flowId: `${p}-flow`, flowKey: "two" })],
    dependencies: [{ childId: `${p}-f2`, parentId: `${p}-f1`, onFailure: "fail" }],
    events: [],
  });
  await v.insertJob(job({ id: `${p}-v1`, queue: "work", state: "active", leaseToken: `${p}-vlease`, flowId: `${p}-vflow`, flowKey: "only" }));
  await v.completeJob(`${p}-v1`, `${p}-vlease`, null, T); // records the flow's verdict
  await v.insertSchedule(makeSchedule({ tenantId: tenant, id: `${p}-schedule`, name: "nightly", nextRunAt: T - 1 }));
  await v.insertSchedule(makeSchedule({ tenantId: tenant, id: `${p}-schedule2`, name: `only-${p}` }));
  await v.insertWebhook(makeWebhook({ tenantId: tenant, id: `${p}-hook` }));
  await v.insertDelivery(makeDelivery(`${p}-hook`, { id: `${p}-delivery` }));
  await v.insertToken(makeToken({ tenantId: tenant, id: `${p}-token`, name: "ops", hash: `${p}-hash` }));
}

/** An audit entry as the API would write it (a tenant admin's token). */
const audit = (action: AuditAction, targetId: string): AuditInput => ({ actor: { kind: "tenant", tokenId: "some-token", requestId: "req-1" }, action, targetId, at: T + 1 });

/**
 * What B does with A's ids (or with names A also uses), one case per TenantStore method. Writes
 * that would create something use B's own new ids.
 */
const CASES: Record<MethodName, (b: TenantStore) => Promise<unknown>> = {
  // jobs
  insertJob: (b) => b.insertJob(makeJob({ tenantId: B, id: "b-new", queue: "emails", uniqueKey: "only-a" })),
  insertJobs: (b) => b.insertJobs([makeJob({ tenantId: B, id: "b-new", state: "blocked" })], [], [{ childId: "b-new", parentId: "a-parent", onFailure: "fail" }]),
  insertFlow: (b) =>
    b.insertFlow({
      id: "b-flow2",
      jobs: [makeJob({ tenantId: B, id: "b-fj", state: "blocked", flowId: "b-flow2", flowKey: "one" })],
      dependencies: [{ childId: "b-fj", parentId: "a-parent", onFailure: "fail" }],
      events: [],
    }),
  cancelFlow: (b) => b.cancelFlow("a-flow", T + 5),
  listFlowJobs: (b) => b.listFlowJobs("a-flow"),
  listFlowDependencies: (b) => b.listFlowDependencies("a-flow"),
  getJob: (b) => b.getJob("a-parent"),
  listDependencies: (b) => b.listDependencies("a-child"),
  listDependencyJobs: (b) => b.listDependencyJobs("a-child"),
  listDependentJobs: (b) => b.listDependentJobs("a-parent", {}),
  // Every filter, with tags both tenants use, and A's ids as cursors.
  listJobs: async (b) => [
    await b.listJobs({ limit: 500 }),
    await b.listJobs({ tags: ["customer:1"], limit: 500 }),
    await b.listJobs({ tags: ["customer:1", "campaign:spring"], limit: 500 }),
    await b.listJobs({ tags: ["campaign:spring", "customer:1"], tagMatch: "any", limit: 500 }),
    await b.listJobs({ tags: ["customer:1"], tagMatch: "any", cursor: "a-parent", limit: 1 }),
    await b.listJobs({ tags: ["campaign:spring"], state: "dead", createdFrom: 0, cursor: "c", limit: 500 }),
  ],
  countJobs: (b) => b.countJobs("emails"),
  countActive: (b) => b.countActive("work"),
  oldestWaiting: (b) => b.oldestWaiting("emails"),
  claimNext: (b) => b.claimNext({ queues: ["emails"], workerId: "wb", leaseToken: "tb", leaseExpiresAt: T + 1000, now: T + 5 }),
  // leases and transitions on A's active job, with A's lease token
  extendLease: (b) => b.extendLease("a-active", "a-lease", T + 99_000, T + 5),
  updateProgress: (b) => b.updateProgress("a-active", "a-lease", 0.5, T + 5),
  completeJob: (b) => b.completeJob("a-active", "a-lease", "stolen", T + 5),
  scheduleRetry: (b) => b.scheduleRetry("a-active", "a-lease", "x", T + 10, T + 5),
  markDead: (b) => b.markDead("a-active", "a-lease", "x", T + 5),
  expireLease: (b) => b.expireLease({ id: "a-active", leaseToken: "a-lease", leaseExpiresAt: T + 1000, now: T + 5000, error: "x", retryAt: null, event: null }),
  cancelJob: (b) => b.cancelJob("a-parent", T + 5),
  retryJob: (b) => b.retryJob("a-dead", T + 5),
  releaseLease: (b) => b.releaseLease("a-active", "a-lease", T + 5),
  // bulk actions: A's tags in the filter, A's jobs as candidates (B reads and changes nothing of A's)
  previewBulk: (b) => b.previewBulk("cancel", { tags: ["customer:1"] }, { cap: 100, sample: 10 }),
  bulkCandidates: async (b) => (await b.bulkCandidates("cancel", { tags: ["customer:1", "campaign:spring"], tagMatch: "any" }, undefined, 100)).jobs.map((j) => j.id),
  applyBulk: async (b) => {
    const aJob = makeJob({ tenantId: B, id: "a-parent", queue: "emails", uniqueKey: "k", tags: ["customer:1", "campaign:spring"] });
    const { events: _events, ...res } = await b.applyBulk({
      action: "cancel",
      filter: { tags: ["customer:1"] },
      candidates: [aJob, makeJob({ tenantId: B, id: "a-dead", state: "dead" })],
      moreMatched: false,
      cap: 100,
      now: T + 5,
      audit: audit("jobs.bulk_cancel", "bulk-1"),
    });
    return res;
  },
  // tags of A's job (A's tags, and a new one)
  addJobTags: (b) => b.addJobTags("a-parent", ["stolen"], T + 5, audit("job.tag", "a-parent")),
  removeJobTags: (b) => b.removeJobTags("a-parent", ["customer:1"], T + 5, audit("job.untag", "a-parent")),
  // flow verdicts
  getFlowOutcome: (b) => b.getFlowOutcome("a-vflow"),
  // history
  appendJobEvent: (b) => b.appendJobEvent("a-parent", "note", null, T + 5),
  listJobEvents: (b) => b.listJobEvents("a-parent"),
  // queues (A has "emails" too)
  getQueue: (b) => b.getQueue("emails"),
  updateQueue: async (b) => (await b.updateQueue("emails", { paused: true }, T + 5)).after,
  listQueues: (b) => b.listQueues(),
  // schedules
  insertSchedule: (b) => b.insertSchedule(makeSchedule({ tenantId: B, id: "b-s3", name: "only-a" })),
  updateSchedule: (b) => b.updateSchedule("a-schedule", { enabled: false, updatedAt: T + 5 }, audit("schedule.update", "a-schedule")),
  fireSchedule: (b) =>
    b.fireSchedule({ scheduleId: "a-schedule", slot: T - 1, cron: "* * * * *", timezone: "UTC", nextRunAt: T + 60_000, now: T + 5, job: makeJob({ tenantId: B, id: "b-fired", queue: "reports" }) }),
  getSchedule: (b) => b.getSchedule("a-schedule"),
  getScheduleByName: (b) => b.getScheduleByName("only-a"),
  listSchedules: (b) => b.listSchedules(),
  deleteSchedule: (b) => b.deleteSchedule("a-schedule", audit("schedule.delete", "a-schedule")),
  // webhooks and deliveries
  insertWebhook: (b) => b.insertWebhook(makeWebhook({ tenantId: B, id: "b-hook2" })),
  listWebhooks: (b) => b.listWebhooks(),
  getWebhook: (b) => b.getWebhook("a-hook"),
  deleteWebhook: (b) => b.deleteWebhook("a-hook", audit("webhook.delete", "a-hook")),
  rotateWebhookSecret: (b) => b.rotateWebhookSecret("a-hook", "whsec_stolen_secret_0123456789abcdef", T + 1000, audit("webhook.rotate_secret", "a-hook")),
  insertDelivery: (b) => b.insertDelivery(makeDelivery("a-hook", { id: "b-d3" })),
  getDelivery: (b) => b.getDelivery("a-hook", "a-delivery"),
  finishDelivery: (b) => b.finishDelivery({ ...makeDelivery("a-hook", { id: "a-delivery" }), status: "succeeded", attempts: 1 }, "a-lease-token"),
  countDeliveries: (b) => b.countDeliveries(),
  updateDelivery: (b) => b.updateDelivery({ ...makeDelivery("a-hook", { id: "a-delivery" }), status: "failed", attempts: 99 }),
  listDeliveries: (b) => b.listDeliveries("a-hook", 10),
  // tokens
  insertToken: (b) => b.insertToken(makeToken({ tenantId: B, id: "b-token2", name: "ops", hash: "b-hash2" })),
  listTokens: (b) => b.listTokens(),
  revokeToken: (b) => b.revokeToken("a-token", T + 5, audit("token.revoke", "a-token")),
  touchToken: (b) => b.touchToken("a-token", T + 9),
  rotateToken: (b) => b.rotateToken("a-token", makeToken({ tenantId: B, id: "b-token3", hash: "b-hash3" }), T + 10, T + 5, audit("token.rotate", "a-token")),
  // the event log: B sees its own events (uids and positions are drawn, so they are left out), never A's
  listEvents: async (b) => (await b.listEvents()).map(({ id: _id, uid: _uid, position: _position, ...e }) => e),
  // (a position in the log's one global order: not tenant data, but it moves with the other tenants' events)
  lastEventPosition: async (b) => (await b.lastEventPosition()) >= 0,
  registerConsumer: async (b) => {
    const { name, tenantId: tenant } = await b.registerConsumer("mine", "start", T + 5);
    return { name, tenant };
  },
  listConsumers: async (b) => (await b.listConsumers()).map(({ position: _position, ...c }) => c),
  deleteConsumer: (b) => b.deleteConsumer(webhookConsumer("a-hook")),
  consumeEvents: (b) => b.consumeEvents(webhookConsumer("a-hook"), 10, () => ({}), T + 5),
  listMetricSamples: (b) => b.listMetricSamples(),
  // usage and audit (ids left out: they count every tenant's entries)
  usage: (b) => b.usage(T),
  listAudit: async (b) => (await b.listAudit({ limit: 100 })).items.map(({ id: _id, ...e }) => e),
};

/** Every row of `tenant`, as stored; history and deliveries through their job and webhook. */
async function snapshot(store: Store, tenant: TenantId) {
  const out: Record<string, unknown> = {};
  for (const table of TENANT_TABLES.filter((t) => t !== "events")) {
    // A bulk call's apply time differs from run to run: of its histogram, only the count is compared.
    const timed = table === "metric_samples" ? " AND NOT (name = 'conveyor_bulk_apply_seconds' AND le <> 'count')" : "";
    out[table] = await raw(store, `SELECT * FROM {${table}} WHERE tenant_id = '${tenant}'${timed} ORDER BY 1, 2`);
  }
  // The log's ids, uids and positions depend on what else was written: compared by content, in order.
  out.events = await raw(store, `SELECT type, job_id, queue, flow_id, order_key, data, at, traceparent, tenant_id FROM {events} WHERE tenant_id = '${tenant}' ORDER BY id`);
  // Audit ids, like history ids, depend on what else was written.
  out.audit_log = await raw(store, `SELECT tenant_id, actor_kind, token_id, action, target_id, at, request_id FROM {audit_log} WHERE tenant_id = '${tenant}' ORDER BY id`);
  // History ids depend on what else was written: compared by order, not value.
  out.job_events = await raw(store, `SELECT e.job_id, e.type, e.data, e.at FROM {job_events} e JOIN {jobs} j ON j.id = e.job_id WHERE j.tenant_id = '${tenant}' ORDER BY e.id`);
  out.webhook_deliveries = await raw(store, `SELECT d.* FROM {webhook_deliveries} d JOIN {webhooks} w ON w.id = d.webhook_id WHERE w.tenant_id = '${tenant}' ORDER BY d.id`);
  return normalize(out);
}

/** Results and rows in a comparable form: numbers for bigints, errors by message, history ids as "#". */
function normalize(value: unknown): unknown {
  return JSON.parse(
    JSON.stringify(value, function (key, v) {
      if (typeof v === "bigint") return Number(v);
      if (key === "id" && typeof v === "number") return "#";
      if (key === "uid" && typeof v === "string") return "#"; // a recorded event's uid is drawn
      if (key === "position" && typeof v === "number") return "#"; // and on SQLite its position is its row id
      return v;
    }) ?? "null",
  );
}

async function outcome(fn: () => Promise<unknown>): Promise<unknown> {
  try {
    return normalize({ value: (await fn()) ?? null });
  } catch (err) {
    return { error: (err as Error).message, type: (err as Error).constructor.name };
  }
}

/** The default tenant trap: nothing of any test lands in 'default'. */
async function expectNothingInDefault(store: Store): Promise<void> {
  for (const table of TENANT_TABLES) {
    const rows = await raw(store, `SELECT count(*) AS n FROM {${table}} WHERE tenant_id = 'default'`);
    expect(Number(rows[0]!.n), `default tenant rows in ${table}`).toBe(0);
  }
  const events = await raw(store, "SELECT count(*) AS n FROM {job_events} e JOIN {jobs} j ON j.id = e.job_id WHERE j.tenant_id = 'default'");
  expect(Number(events[0]!.n), "default tenant history").toBe(0);
}

export function describeTenantContract(spec: StoreSpec): void {
  describe(`Tenant contract: ${spec.name}`, () => {
    let opened: StoreHarness[] = [];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    afterEach(async () => {
      for (const h of opened) await expectNothingInDefault(h.store);
      for (const h of opened.splice(0)) await h.cleanup();
    });

    async function open(): Promise<Store> {
      const h = await spec.create();
      opened.push(h);
      await h.store.migrate();
      return h.store;
    }

    /** A store with tenants A and B, and a Conveyor (with a Broker) for each. */
    async function twoTenants(config: Record<string, unknown> = {}) {
      const store = await open();
      await createTenants(store, A, B);
      const clock = new ManualClock(T);
      const base = new Conveyor({ store, clock, config: { leaseMs: 1000, heartbeatMs: 100, webhookAllowPrivate: true, ...config } });
      const a = await base.forTenant(A);
      const b = await base.forTenant(B);
      const limiter = new LocalRateLimiter(clock); // shared by both brokers: its keys must keep them apart
      return { store, clock, a, b, brokerA: new Broker(a, { rateLimiter: limiter, random: () => 0.5 }), brokerB: new Broker(b, { rateLimiter: limiter, random: () => 0.5 }) };
    }

    describe("every TenantStore method", () => {
      it("has an isolation case (a method added without one fails here)", () => {
        expect(Object.keys(CASES).sort()).toEqual(tenantStoreMethods().sort());
      });

      for (const method of Object.keys(CASES) as MethodName[]) {
        it(`${method}: B with A's ids gets what it gets for missing ids, and A is unchanged`, async () => {
          const run = async (withA: boolean) => {
            const store = await open();
            await createTenants(store, A, B);
            await seed(store, B, "b");
            if (withA) await seed(store, A, "a");
            const aBefore = withA ? await snapshot(store, A) : undefined;
            const result = await outcome(() => CASES[method](store.forTenant(B)));
            if (withA) expect(await snapshot(store, A), "A's rows").toEqual(aBefore);
            return { result, b: await snapshot(store, B) };
          };
          const missing = await run(false);
          const foreign = await run(true);
          expect(foreign.result).toEqual(missing.result);
          expect(foreign.b).toEqual(missing.b);
        });
      }
    });

    it("tag filters find only the tenant's own jobs, in every mode and on every page, with the same tags in both", async () => {
      const { a, b } = await twoTenants();
      const mine = new Map<TenantId, string[]>([[A, []], [B, []]]);
      // Interleaved, so the two tenants' ids alternate.
      for (let i = 0; i < 6; i++) {
        for (const c of [a, b]) {
          const job = await c.enqueue({ queue: "q", name: "x", tags: ["customer:1", i % 2 ? "vip" : "std"] });
          mine.get(c.tenant)!.push(job.id);
        }
      }
      const filters = [{ tags: ["customer:1"] }, { tags: ["customer:1", "vip"] }, { tags: ["vip", "std"], tagMatch: "any" as const }];
      for (const c of [a, b]) {
        for (const filter of filters) {
          const seen: string[] = [];
          let cursor: string | undefined;
          do {
            const page = await c.listJobs({ ...filter, cursor, limit: 2 });
            expect(page.items.every((j) => j.tenantId === c.tenant)).toBe(true);
            seen.push(...page.items.map((j) => j.id));
            cursor = page.nextCursor ?? undefined;
          } while (cursor);
          const expected = filter.tags.length === 2 && filter.tagMatch !== "any" ? mine.get(c.tenant)!.filter((_, i) => i % 2) : mine.get(c.tenant)!;
          expect(seen).toEqual([...expected].reverse());
        }
      }
      // A's cursor is only a position: B gets its own jobs below it.
      const aPage = await a.listJobs({ tags: ["customer:1"], limit: 2 });
      const below = await b.listJobs({ tags: ["customer:1"], cursor: aPage.nextCursor! });
      expect(below.items.map((j) => j.id)).toEqual(mine.get(B)!.filter((id) => id < aPage.nextCursor!).reverse());
    });

    it("a tenant can't change another's job's tags (not found, as for a missing job), and each tenant's schedules tag only its own jobs", async () => {
      const { a, b, clock } = await twoTenants();
      const ja = await a.enqueue({ queue: "q", name: "x", tags: ["customer:1"] });
      const jb = await b.enqueue({ queue: "q", name: "x", tags: ["customer:1"] });
      const missing = await b.addTags("no-such-job", ["x"]).then(() => "ok", (e: Error) => `${e.constructor.name}: ${e.message.replace("no-such-job", "<id>")}`);
      for (const change of [() => b.addTags(ja.id, ["stolen"]), () => b.removeTags(ja.id, ["customer:1"])]) {
        expect(await change().then(() => "ok", (e: Error) => `${e.constructor.name}: ${e.message.replace(ja.id, "<id>")}`)).toBe(missing);
      }
      expect((await a.getJob(ja.id)).tags).toEqual(["customer:1"]);
      expect((await a.jobEvents(ja.id)).map((e) => e.type)).toEqual(["enqueued"]);
      expect((await a.store.listAudit({})).items).toEqual([]);
      // A's own change: A's audit log and listing; B's untouched.
      await a.addTags(ja.id, ["vip"]);
      expect((await a.store.listAudit({})).items.map((e) => [e.tenantId, e.action, e.targetId])).toEqual([[A, "job.tag", ja.id]]);
      expect((await b.store.listAudit({})).items).toEqual([]);
      expect((await b.listJobs({ tags: ["vip"] })).items).toEqual([]);
      expect((await b.listJobs({ tags: ["customer:1"] })).items.map((j) => j.id)).toEqual([jb.id]);
      // The same schedule, with the same tags, in each tenant.
      for (const c of [a, b]) await new Scheduler(c).create({ name: "nightly", queue: "q", jobName: "r", cron: "* * * * *", tags: ["nightly"] });
      clock.advance(60_000);
      expect(await new Scheduler(a).tick()).toHaveLength(2);
      for (const c of [a, b]) {
        const nightly = (await c.listJobs({ tags: ["nightly"] })).items;
        expect(nightly.map((j) => [j.tenantId, j.tags])).toEqual([[c.tenant, ["nightly"]]]);
      }
    });

    it("bulk actions see and change only their own tenant's jobs: previews, every action, candidates from another tenant, audit entries", async () => {
      const { a, b } = await twoTenants();
      const mine = async (c: typeof a) => {
        const jobs = [];
        for (let i = 0; i < 3; i++) jobs.push(await c.enqueue({ queue: "q", name: "x", tags: ["campaign:1"] }));
        return jobs;
      };
      const [aJobs, bJobs] = [await mine(a), await mine(b)];
      const aBefore = (await a.listJobs({ limit: 500 })).items;
      expect(await b.previewBulk({ tags: ["campaign:1"] }, { action: "cancel" })).toMatchObject({ count: 3, more: false });
      expect((await b.previewBulk({ tags: ["campaign:1"] })).sample.every((j) => j.tenantId === B)).toBe(true);
      expect(await b.bulk("cancel", { tags: ["campaign:1"] })).toMatchObject({ changed: 3, more: false });
      expect(await b.bulk("retry", { tags: ["campaign:1"] })).toMatchObject({ changed: 3 });
      expect(await b.bulk("cancel", {}, { all: true })).toMatchObject({ changed: 3 });
      expect(await b.bulk("delete", { queue: "q" })).toMatchObject({ changed: 3 });
      expect((await b.listJobs({})).items).toEqual([]);
      expect((await a.listJobs({ limit: 500 })).items).toEqual(aBefore);
      // A's jobs handed to B's store as candidates: not found there, so skipped; A's untouched.
      const found = await a.store.bulkCandidates("cancel", { tags: ["campaign:1"] }, undefined, 10);
      const res = await b.store.applyBulk({ action: "cancel", filter: { tags: ["campaign:1"] }, candidates: found.jobs, moreMatched: false, cap: 10, now: T, audit: audit("jobs.bulk_cancel", "sneaky") });
      expect(res).toMatchObject({ changed: 0, skipped: { changed: 3 } });
      expect((await a.listJobs({ limit: 500 })).items).toEqual(aBefore);
      expect(aJobs.every((j) => !bJobs.some((k) => k.id === j.id))).toBe(true);
      expect((await a.store.listAudit({})).items).toEqual([]);
      expect((await b.store.listAudit({})).items.map((e) => [e.tenantId, e.action])).toEqual([
        [B, "jobs.bulk_cancel"],
        [B, "jobs.bulk_delete"],
        [B, "jobs.bulk_cancel"],
        [B, "jobs.bulk_retry"],
        [B, "jobs.bulk_cancel"],
      ]);
    });

    it("the same queue name, unique key, schedule name and flow key work independently in two tenants", async () => {
      const { a, b } = await twoTenants();
      const ja = await a.enqueue({ queue: "emails", name: "send", uniqueKey: "k" });
      const jb = await b.enqueue({ queue: "emails", name: "send", uniqueKey: "k" });
      expect(ja.id).not.toBe(jb.id);
      expect((await a.enqueue({ queue: "emails", name: "send", uniqueKey: "k" })).id).toBe(ja.id);
      expect((await b.enqueue({ queue: "emails", name: "send", uniqueKey: "k" })).id).toBe(jb.id);
      const sa = await new Scheduler(a).create({ name: "nightly", queue: "emails", jobName: "report", cron: "0 3 * * *" });
      const sb = await new Scheduler(b).create({ name: "nightly", queue: "emails", jobName: "report", cron: "0 4 * * *" });
      expect(await a.store.getScheduleByName("nightly")).toMatchObject({ id: sa.id, cron: "0 3 * * *" });
      expect(await b.store.getScheduleByName("nightly")).toMatchObject({ id: sb.id, cron: "0 4 * * *" });
      const fa = await a.enqueueFlow({ jobs: [{ key: "x", queue: "emails", name: "s" }, { key: "y", queue: "emails", name: "s", dependsOn: ["x"] }] });
      const fb = await b.enqueueFlow({ jobs: [{ key: "x", queue: "emails", name: "s" }] });
      await a.cancelFlow(fa.id);
      expect((await b.getFlow(fb.id)).status).toBe("running");
      await a.updateQueue("emails", { concurrency: 7 });
      expect((await b.queueSettings("emails")).concurrency).toBe(0);
      expect((await a.listJobs({})).items.every((j) => j.tenantId === A)).toBe(true);
      expect((await b.listJobs({})).items.every((j) => j.tenantId === B)).toBe(true);
    });

    it("a claim never returns the other tenant's job, even when theirs is older or of higher priority", async () => {
      const { clock, a, b, brokerB } = await twoTenants();
      for (let i = 0; i < 20; i++) await a.enqueue({ queue: "emails", name: "x", priority: 1000, runAt: T - 60_000 + i });
      clock.advance(1);
      const mine = await b.enqueue({ queue: "emails", name: "x", priority: -1000 });
      expect((await brokerB.claim(["emails"], "wb"))?.job).toMatchObject({ id: mine.id, tenantId: B });
      expect(await brokerB.claim(["emails"], "wb")).toBeUndefined();
      expect((await a.store.countJobs("emails")).waiting).toBe(20);
    });

    it("one tenant's pause, concurrency limit and rate limit never touch the other's", async () => {
      const { a, b, brokerA, brokerB } = await twoTenants();
      // Pause: A's queue is paused, B's of the same name is not.
      await a.pause("emails");
      await a.enqueue({ queue: "emails", name: "x" });
      await b.enqueue({ queue: "emails", name: "x" });
      expect(await brokerA.claim(["emails"], "wa")).toBeUndefined();
      expect(await brokerB.claim(["emails"], "wb")).toBeDefined();
      await a.resume("emails");
      // Concurrency: A's limit of 1 is used up, B's own limit of 1 still has room.
      await a.updateQueue("limited", { concurrency: 1 });
      await b.updateQueue("limited", { concurrency: 1 });
      for (const c of [a, a, b]) await c.enqueue({ queue: "limited", name: "x" });
      expect(await brokerA.claim(["limited"], "wa")).toBeDefined();
      expect(await brokerA.claim(["limited"], "wa")).toBeUndefined();
      expect(await brokerB.claim(["limited"], "wb")).toBeDefined();
      // Rate limit: one job a minute each, from one limiter shared by both brokers.
      await a.updateQueue("metered", { rateLimitMax: 1, rateLimitIntervalMs: 60_000 });
      await b.updateQueue("metered", { rateLimitMax: 1, rateLimitIntervalMs: 60_000 });
      for (const c of [a, a, b]) await c.enqueue({ queue: "metered", name: "x" });
      expect(await brokerA.claim(["metered"], "wa")).toBeDefined();
      expect(await brokerA.claim(["metered"], "wa")).toBeUndefined();
      expect(await brokerB.claim(["metered"], "wb")).toBeDefined();
    });

    it("cross-tenant dependsOn and flow references fail exactly like missing jobs", async () => {
      const { a, b } = await twoTenants();
      const theirs = await a.enqueue({ queue: "q", name: "x" });
      const refusal = (fn: () => Promise<unknown>) => fn().then(() => undefined, (err: Error) => err);
      for (const [label, id] of [["A's job", theirs.id], ["a missing job", "01zzzzzzzzzzzzzzzzzz"]] as const) {
        const dep = await refusal(() => b.enqueue({ queue: "q", name: "x", dependsOn: [id] }));
        expect(dep, label).toBeInstanceOf(ValidationError);
        expect(dep!.message, label).toBe(dependencyNotFound(id));
        const flow = await refusal(() => b.enqueueFlow({ jobs: [{ key: "k", queue: "q", name: "x", dependsOn: [{ jobId: id }] }] }));
        expect(flow, label).toBeInstanceOf(ValidationError);
        expect(flow!.message, label).toBe(dependencyNotFound(id));
      }
      expect((await b.listJobs({})).items).toEqual([]);
      expect((await a.dependents(theirs.id)).items).toEqual([]);
    });

    it("a scheduled job lands in its schedule's tenant", async () => {
      const { clock, a, b } = await twoTenants();
      const sa = await new Scheduler(a).create({ name: "tick", queue: "reports", jobName: "a-report", cron: "* * * * *" });
      const sb = await new Scheduler(b).create({ name: "tick", queue: "reports", jobName: "b-report", cron: "* * * * *" });
      clock.advance(61_000);
      // One scheduler's tick fires every tenant's due schedules, each in its own tenant.
      expect(await new Scheduler(a).tick()).toHaveLength(2);
      expect((await a.listJobs({})).items).toEqual([expect.objectContaining({ tenantId: A, name: "a-report", scheduleId: sa.id })]);
      expect((await b.listJobs({})).items).toEqual([expect.objectContaining({ tenantId: B, name: "b-report", scheduleId: sb.id })]);
    });

    it("flow verdicts and webhook deliveries stay in their tenant: a webhook with queues [] sees none of another tenant's events", async () => {
      const { a, b, brokerB } = await twoTenants();
      const sent: { url: string; event: string }[] = [];
      const fetchImpl = async (url: string, init: RequestInit) => {
        sent.push({ url, event: (init.headers as Record<string, string>)["conveyor-event"]! });
        return new Response("ok");
      };
      const engine = new WebhookDispatcher(a, fetchImpl);
      const hookA = await engine.create({ url: "https://a.example.test/hook", events: ["*"], queues: [] });
      const hookB = await new WebhookDispatcher(b, fetchImpl).create({ url: "https://b.example.test/hook", events: ["*"], queues: [] });
      const flow = await b.enqueueFlow({ jobs: [{ key: "only", queue: "emails", name: "x" }] });
      const lease = (await brokerB.claim(["emails"], "wb"))!;
      await brokerB.complete(lease.job.id, lease.token, "done");
      // One dispatcher serves every tenant: it fans out and sends for both webhooks.
      await a.system.sequenceEvents(1000);
      await engine.fanOut();
      while ((await engine.deliverDue()) > 0);
      expect(sent.length).toBeGreaterThan(0);
      expect(sent.every((s) => s.url === "https://b.example.test/hook")).toBe(true);
      expect(sent.map((s) => s.event)).toEqual(expect.arrayContaining(["job.enqueued", "job.completed", "flow.completed"]));
      expect(await a.store.listDeliveries(hookA.id, 100)).toEqual([]);
      expect((await b.store.listDeliveries(hookB.id, 100)).length).toBe(sent.length);
      expect(await b.store.getFlowOutcome(flow.id)).toMatchObject({ tenantId: B, event: "flow.completed" });
      expect(await a.store.getFlowOutcome(flow.id)).toBeUndefined();
      // The events and cursors too: A's log has none of B's, and A's webhook cursor sits at the end of the log.
      expect(await a.store.listEvents()).toEqual([]);
      expect((await b.store.listEvents()).map((e) => e.tenantId)).toEqual(expect.arrayContaining([B]));
      expect((await b.store.listEvents()).every((e) => e.tenantId === B)).toBe(true);
    });

    it("a tenant that doesn't exist or is suspended is refused, and the sweeps leave a suspended tenant's rows alone", async () => {
      const { store, clock, a, b, brokerA } = await twoTenants();
      const ghost = tenantId("ghost");
      await expect(store.forTenant(ghost).getJob("x")).rejects.toThrow(new TenantUnavailableError(ghost, "not_found"));
      await expect(a.forTenant(ghost)).rejects.toThrow(TenantUnavailableError);
      // Work in A: a running job whose lease will expire, a due delayed job, a due schedule.
      await a.enqueue({ queue: "q", name: "x" });
      const running = (await brokerA.claim(["q"], "wa"))!;
      const delayed = await a.enqueue({ queue: "q", name: "later", delayMs: 10 });
      await new Scheduler(a).create({ name: "tick", queue: "q", jobName: "x", cron: "* * * * *" });
      await store.setTenantStatus(A, "suspended", T);
      await expect(a.getJob(running.job.id)).rejects.toThrow(new TenantUnavailableError(A, "suspended"));
      await expect(b.forTenant(A)).rejects.toThrow(TenantUnavailableError);
      await expect(brokerA.claim(["q"], "wa")).rejects.toThrow(TenantUnavailableError);
      clock.advance(120_000);
      expect(await store.findExpiredLeases(clock.now(), 10)).toEqual([]);
      expect((await store.promoteDelayed(clock.now(), 10)).jobs).toEqual([]);
      expect(await store.findDueSchedules(clock.now(), 10)).toEqual([]);
      expect(await new Maintenance(b).reap()).toBe(0);
      // B is untouched by A's suspension.
      await b.enqueue({ queue: "q", name: "x" });
      expect((await b.listJobs({})).items).toHaveLength(1);
      await store.setTenantStatus(A, "active", T);
      expect((await a.getJob(delayed.id)).state).toBe("delayed");
      expect((await store.promoteDelayed(clock.now(), 10)).jobs).toHaveLength(1);
      expect((await store.findExpiredLeases(clock.now(), 10)).map((j) => j.id)).toEqual([running.job.id]);
    });

    it("promotion and retention are fair: one tenant's backlog doesn't hold back another's due or expired jobs", async () => {
      const store = await open();
      await createTenants(store, A, B);
      const va = store.forTenant(A);
      const vb = store.forTenant(B);
      // A: 300 delayed jobs due long ago; B: one, due later than all of them.
      await va.insertJobs(Array.from({ length: 300 }, (_, i) => makeJob({ tenantId: A, id: `a-${String(i).padStart(4, "0")}`, state: "delayed", runAt: T - 100_000 + i })), []);
      await vb.insertJob(makeJob({ tenantId: B, id: "b-late", state: "delayed", runAt: T - 1 }));
      expect((await store.promoteDelayed(T, 100)).jobs).toHaveLength(51); // 50 each (A 50, B its only 1)
      expect((await vb.getJob("b-late"))?.state).toBe("waiting");
      expect((await va.countJobs()).waiting).toBe(50);
      // Retention the same way: A's 300 finished jobs don't keep B's one from being deleted.
      await va.insertJobs(Array.from({ length: 300 }, (_, i) => makeJob({ tenantId: A, id: `a-done-${String(i).padStart(4, "0")}`, state: "completed", finishedAt: T - 100_000 + i })), []);
      await vb.insertJob(makeJob({ tenantId: B, id: "b-done", state: "completed", finishedAt: T - 1 }));
      expect(await store.deleteFinishedBefore(T, 100)).toBe(51);
      expect(await vb.getJob("b-done")).toBeUndefined();
      expect((await va.countJobs()).completed).toBe(250);
    });
  });
}
