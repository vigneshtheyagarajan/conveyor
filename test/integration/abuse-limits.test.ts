// What a careless or hostile caller can make Conveyor do with tags and bulk actions, and the
// limits on it (docs/tags.md, "Abuse and limits"): the rate of bulk calls, the number of times
// one job's tags can change, the job quotas on bulk retries and tagged enqueues (the same as for
// single calls), a suspended tenant (refused on every path), and the statement timeout's answer.
// Store-level parts run on SQLite and PGlite; the event stream's limits are in event-stream.test.ts,
// and the same hostile tags fed to every path are in hostile-tags.test.ts.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { LimitExceededError, QuotaExceededError, TenantUnavailableError } from "../../src/core/errors.js";
import { tenantId } from "../../src/core/tenant.js";
import { MAX_TAG_CHANGES_PER_JOB } from "../../src/core/types.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ACME = tenantId("acme");
const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

describe.each(specs)("abuse limits: $name", (spec) => {
  let h: StoreHarness;
  let store: Store;
  let clock: ManualClock;
  /** The acme tenant's Conveyor (default config unless given). */
  let acme: (config?: Record<string, unknown>) => Promise<Conveyor>;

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
    clock = new ManualClock(T);
    await store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
    acme = async (config = {}) => new Conveyor({ store, tenant: ACME, clock, config });
  });
  afterEach(async () => {
    await h.cleanup();
  });

  describe("bulk calls in a row: bulkMaxCallsPerMinute", () => {
    it("lets the configured number through (previews and batches together), then refuses with the wait; refills over the minute", async () => {
      const c = await acme({ bulkMaxCallsPerMinute: 3 });
      await c.enqueue({ queue: "q", name: "x", tags: ["t"] });
      await c.previewBulk({ tags: ["t"] });
      await c.bulk("cancel", { tags: ["t"] });
      await c.previewBulk({ tags: ["t"] });
      const err = await c.bulk("retry", { tags: ["t"] }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(LimitExceededError);
      expect(err).toMatchObject({ code: "limit_exceeded", limit: "bulkMaxCallsPerMinute", max: 3, retryAfterMs: 20_000 });
      expect((err as Error).message).toBe("too many bulk action calls for tenant acme: at most 3 a minute (CONVEYOR_BULK_MAX_CALLS_PER_MINUTE); try again in 20 s");
      await expect(c.previewBulk({ tags: ["t"] })).rejects.toThrow(LimitExceededError);
      // Refused: nothing done, no audit entry.
      expect((await c.listJobs({ tags: ["t"] })).items.map((j) => j.state)).toEqual(["cancelled"]);
      expect((await c.store.listAudit({})).items.map((e) => e.action)).toEqual(["jobs.bulk_cancel"]);
      clock.advance(20_000);
      expect((await c.bulk("retry", { tags: ["t"] })).changed).toBe(1);
      await expect(c.previewBulk({ tags: ["t"] })).rejects.toThrow(LimitExceededError);
    });

    it("refused input costs nothing; each tenant has its own; 0 is no limit", async () => {
      const c = await acme({ bulkMaxCallsPerMinute: 1 });
      await expect(c.bulk("cancel", {})).rejects.toThrow(/needs a filter/);
      await expect(c.previewBulk({ tags: ["bad tag"] })).rejects.toThrow(/invalid tag/);
      await c.previewBulk({ queue: "q" });
      await expect(c.previewBulk({ queue: "q" })).rejects.toThrow(LimitExceededError);
      // The default tenant's Conveyor (a sibling, the same configuration) has a bucket of its own.
      await c.sibling(tenantId("default")).previewBulk({ queue: "q" });
      const free = await acme({ bulkMaxCallsPerMinute: 0 });
      for (let i = 0; i < 200; i++) await free.previewBulk({ queue: "q" });
    });
  });

  describe("one job's tags changed again and again: MAX_TAG_CHANGES_PER_JOB", () => {
    it(`allows ${MAX_TAG_CHANGES_PER_JOB} changes of a job's tags, then refuses the next, writing nothing; a change that changes nothing is still fine`, async () => {
      const c = await acme();
      const job = await c.enqueue({ queue: "q", name: "x" });
      for (let i = 0; i < MAX_TAG_CHANGES_PER_JOB; i++) await (i % 2 ? c.removeTags(job.id, ["flip"]) : c.addTags(job.id, ["flip"]));
      const history = async () => (await c.jobEvents(job.id)).filter((e) => e.type === "tags_changed").length;
      expect(await history()).toBe(MAX_TAG_CHANGES_PER_JOB);
      const err = await c.addTags(job.id, ["flip"]).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(LimitExceededError);
      expect((err as Error).message).toBe(`job ${job.id}: its tags have been changed ${MAX_TAG_CHANGES_PER_JOB} times, the most a job's can be (each change keeps a history row); enqueue a new job instead`);
      expect(err).toMatchObject({ limit: "MAX_TAG_CHANGES_PER_JOB", max: MAX_TAG_CHANGES_PER_JOB });
      expect((await c.getJob(job.id)).tags).toEqual([]);
      expect(await history()).toBe(MAX_TAG_CHANGES_PER_JOB);
      // Nothing to change: nothing recorded, nothing refused.
      expect((await c.removeTags(job.id, ["flip"])).tags).toEqual([]);
      // Other jobs are unaffected.
      const other = await c.enqueue({ queue: "q", name: "x" });
      expect((await c.addTags(other.id, ["flip"])).tags).toEqual(["flip"]);
    }, 60_000);
  });

  describe("quotas: bulk calls and tags count exactly as the single calls do", () => {
    it("maxUnfinishedJobs: a bulk retry brings back as many jobs as single retries could, and stops there", async () => {
      await store.updateTenant(ACME, { quotas: { maxUnfinishedJobs: 3 } }, T);
      const c = await acme();
      const broker = new Broker(c, { random: () => 0.5 });
      const dead = [];
      for (let i = 0; i < 5; i++) {
        const j = await c.enqueue({ queue: "q", name: "x", maxAttempts: 1, tags: ["t"] });
        const lease = (await broker.claim(["q"], "w"))!;
        await broker.fail(lease.job.id, lease.token, "boom");
        dead.push(j);
      }
      await c.enqueue({ queue: "other", name: "x" }); // one slot taken
      const res = await c.bulk("retry", { tags: ["t"] });
      expect({ changed: res.changed, stoppedBy: res.stoppedBy, more: res.more }).toEqual({ changed: 2, stoppedBy: "quota", more: true });
      // Single retries of the rest: refused by the same quota.
      const left = (await c.listJobs({ tags: ["t"], state: "dead" })).items;
      expect(left).toHaveLength(3);
      await expect(c.retry(left[0]!.id)).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 3));
    });

    it("maxEnqueuePerMinute and maxUnfinishedJobs apply to tagged jobs as to any (tags change nothing); a tag change is not an enqueue", async () => {
      await store.updateTenant(ACME, { quotas: { maxEnqueuePerMinute: 2 } }, T);
      const c = await acme();
      const a = await c.enqueue({ queue: "q", name: "x", tags: ["t"] });
      await c.enqueue({ queue: "q", name: "x" });
      await expect(c.enqueue({ queue: "q", name: "x", tags: ["t", "u"] })).rejects.toThrow(new QuotaExceededError("maxEnqueuePerMinute", 2));
      await expect(c.enqueue({ queue: "q", name: "x" })).rejects.toThrow(new QuotaExceededError("maxEnqueuePerMinute", 2));
      // Changing an existing job's tags creates no job, so no quota applies (as for a cancel).
      expect((await c.addTags(a.id, ["u"])).tags).toEqual(["t", "u"]);
      // A bulk delete keeps what was made within the quota's window (deleting it would make room).
      await c.bulk("cancel", { queue: "q" });
      const del = await c.bulk("delete", { queue: "q" });
      expect({ changed: del.changed, window: del.skipped.rate_window }).toEqual({ changed: 0, window: 2 });
    });
  });

  describe("a suspended tenant", () => {
    it("can't preview or run bulk actions, change tags, list by tag or make tag-filtered webhooks; nothing changes; resumed, it can", async () => {
      const c = await acme({ webhookAllowPrivate: true });
      const job = await c.enqueue({ queue: "q", name: "x", tags: ["t"] });
      const webhooks = new WebhookDispatcher(c, async () => new Response("ok"));
      await store.setTenantStatus(ACME, "suspended", T);
      const refused = new TenantUnavailableError(ACME, "suspended");
      await expect(c.previewBulk({ tags: ["t"] })).rejects.toThrow(refused);
      for (const action of ["cancel", "retry", "delete"] as const) await expect(c.bulk(action, { tags: ["t"] })).rejects.toThrow(refused);
      await expect(c.addTags(job.id, ["u"])).rejects.toThrow(refused);
      await expect(c.removeTags(job.id, ["t"])).rejects.toThrow(refused);
      await expect(c.listJobs({ tags: ["t"] })).rejects.toThrow(refused);
      await expect(webhooks.create({ url: "https://example.test/h", events: ["*"], tags: ["t"] })).rejects.toThrow(refused);
      await expect(c.forTenant(ACME)).rejects.toThrow(refused);
      await store.setTenantStatus(ACME, "active", T);
      expect(await c.getJob(job.id)).toMatchObject({ state: "waiting", tags: ["t"] });
      expect((await c.store.listAudit({})).items).toEqual([]);
      expect((await c.bulk("cancel", { tags: ["t"] })).changed).toBe(1);
      // Found in the walkthrough (docs/tags.md): with its bulk calls used up, a suspended tenant
      // was told "too many bulk action calls" rather than that it is suspended. The tenant is
      // checked first, and a refused call takes nothing from the limit.
      const limited = await acme({ bulkMaxCallsPerMinute: 1 });
      await store.setTenantStatus(ACME, "suspended", T);
      for (let i = 0; i < 3; i++) await expect(limited.previewBulk({ tags: ["t"] })).rejects.toThrow(refused);
      await store.setTenantStatus(ACME, "active", T);
      await limited.previewBulk({ tags: ["t"] });
      await expect(limited.previewBulk({ tags: ["t"] })).rejects.toThrow(LimitExceededError);
      await store.setTenantStatus(ACME, "suspended", T);
      await expect(limited.bulk("cancel", { tags: ["t"] })).rejects.toThrow(refused);
    });
  });
});

describe("over HTTP", () => {
  let api: Api;
  afterEach(async () => {
    await api?.close();
  });

  it("a bulk call over the limit: 429 limit_exceeded, with the limit and a Retry-After", async () => {
    api = await startApi({ config: { bulkMaxCallsPerMinute: 2 } });
    expect((await api.req("POST", "/v1/bulk/preview", { body: { queue: "q" } })).status).toBe(200);
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { queue: "q" } })).status).toBe(200);
    const res = await api.req("POST", "/v1/bulk/retry", { body: { queue: "q" } });
    expect(res.status).toBe(429);
    expect(res.headers.get("retry-after")).toBe("30");
    expect(res.body).toEqual({
      error: {
        code: "limit_exceeded",
        message: "too many bulk action calls for tenant default: at most 2 a minute (CONVEYOR_BULK_MAX_CALLS_PER_MINUTE); try again in 30 s",
        limit: "bulkMaxCallsPerMinute",
        max: 2,
        retryAfterMs: 30_000,
      },
    });
    // Other routes are not limited by it.
    expect((await api.req("GET", "/v1/jobs?tags=a")).status).toBe(200);
    api.clock.advance(30_000);
    expect((await api.req("POST", "/v1/bulk/preview", { body: { queue: "q" } })).status).toBe(200);
  });

  it("a statement stopped by PostgreSQL's statement_timeout: 503 query_timeout, saying what to do", async () => {
    api = await startApi();
    const timeout = Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014", severity: "ERROR" });
    vi.spyOn(api.store, "listJobs").mockRejectedValueOnce(timeout);
    const res = await api.req("GET", "/v1/jobs?tags=common,rare");
    expect(res.status).toBe(503);
    expect(res.body).toEqual(errorBody("query_timeout", "the database stopped the query after 30000 ms (CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS); narrow the filter (a queue, a state, or the rarest tag first)"));
    // Any other error is still a 500 that says nothing.
    vi.spyOn(api.store, "listJobs").mockRejectedValueOnce(Object.assign(new Error("canceling statement due to user request"), { code: "57014" }));
    expect((await api.req("GET", "/v1/jobs")).body).toEqual(errorBody("internal", "internal server error"));
  });
});
