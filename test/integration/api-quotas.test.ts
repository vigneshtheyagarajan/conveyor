// Per-tenant quotas (set by system tokens only; 429 naming the quota), usage against them, and the
// audit log (who did what, written with the change; listed per tenant or, for system tokens,
// across tenants; kept for auditRetentionMs).
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { INVALID_CURSOR } from "../../src/api/cursor.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Scope } from "../../src/core/types.js";
import { raw } from "../raw-sql.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");

let api: Api;
const secret: Record<string, string> = {};
const tokenId: Record<string, string> = {};

async function tenantWithTokens(id: TenantId, scopes: Record<string, Scope[]>) {
  await api.system.insertTenant({ id, name: id, status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
  for (const [name, s] of Object.entries(scopes)) {
    const made = await createToken(api.system.forTenant(id), name, s, api.clock.now());
    secret[`${id}-${name}`] = made.secret;
    tokenId[`${id}-${name}`] = made.token.id;
  }
}

beforeEach(async () => {
  api = await startApi({ tokens: { admin: ["admin"] }, systemTokens: ["ops"], config: { auditRetentionMs: 10_000 } });
  secret.ops = api.secrets.ops!;
  secret["default-admin"] = api.secrets.admin!;
  for (const t of [ACME, BRAVO]) await tenantWithTokens(t, { admin: ["admin"], worker: ["workers"], reader: ["jobs:read"] });
});
afterEach(async () => {
  await api.close();
});

const as = (name: string) => ({ token: secret[name]! });
const setQuotas = (t: string, quotas: Record<string, number | null>) => api.req("PATCH", `/v1/tenants/${t}`, { ...as("ops"), body: { quotas } });
const enqueue = (t = "acme", body: Record<string, unknown> = {}) => api.req("POST", "/v1/jobs", { ...as(`${t}-admin`), body: { queue: "q", name: "x", ...body } });
/** Audit entries, leaving out the setup's (tokens created through the library, actor "library"). */
type Entry = { actor: { kind: string; tokenId: string | null }; action: string; targetId: string; tenantId: string; requestId: string | null };
const notSetup = (items: Entry[]) => items.filter((e) => e.actor.kind !== "library");
const quotaBody = (quota: string, limit: number) => ({ error: { code: "quota_exceeded", message: `quota ${quota} (${limit}) reached`, quota, limit } });

describe("quotas", () => {
  it("are set by system tokens only, shown on the tenant, checked, and cleared with null", async () => {
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("acme-admin"), body: { quotas: { maxUnfinishedJobs: 1 } } })).status).toBe(403);
    const set = await setQuotas("acme", { maxUnfinishedJobs: 5, maxEnqueuePerMinute: 100 });
    expect(set.status).toBe(200);
    expect(set.body.quotas).toEqual({ maxUnfinishedJobs: 5, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: 100, maxOpenBatches: null, maxJobsPerBatch: null, maxWorkers: null, maxLabelsPerJob: null });
    for (const bad of [{ maxUnfinishedJobs: -1 }, { maxUnfinishedJobs: 1.5 }, { maxUnfinishedJobs: "5" }, { maxJobs: 5 }]) {
      expect((await setQuotas("acme", bad as never)).status).toBe(400);
    }
    expect((await setQuotas("acme", { maxUnfinishedJobs: null })).body.quotas).toMatchObject({ maxUnfinishedJobs: null, maxEnqueuePerMinute: 100 });
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: {} })).status).toBe(400);
  });

  it("a bad value is a 400 that says what null means: the default for a batch quota, unlimited for the others", async () => {
    const before = (await api.req("GET", "/v1/tenants/acme", as("ops"))).body.quotas;
    for (const [quotas, message] of [
      [{ maxOpenBatches: -1 }, "quotas.maxOpenBatches must be a whole number from 0, or null (the default)"],
      [{ maxJobsPerBatch: 2.5 }, "quotas.maxJobsPerBatch must be a whole number from 0, or null (the default)"],
      [{ maxUnfinishedJobs: -1 }, "quotas.maxUnfinishedJobs must be a whole number from 0, or null (unlimited)"],
    ] as const) {
      const res = await setQuotas("acme", quotas as never);
      expect(res.status).toBe(400);
      expect(res.body.error.message).toBe(message);
    }
    expect((await api.req("GET", "/v1/tenants/acme", as("ops"))).body.quotas).toEqual(before);
  });

  it("max unfinished jobs: 429 naming the quota, nothing stored, and a finished job frees its slot", async () => {
    await setQuotas("acme", { maxUnfinishedJobs: 2 });
    expect((await enqueue()).status).toBe(201);
    expect((await enqueue()).status).toBe(201);
    const refused = await enqueue();
    expect(refused.status).toBe(429);
    expect(refused.body).toEqual(quotaBody("maxUnfinishedJobs", 2));
    expect((await api.req("POST", "/v1/jobs/bulk", { ...as("acme-admin"), body: { jobs: [{ queue: "q", name: "x" }] } })).status).toBe(429);
    expect((await api.req("POST", "/v1/flows", { ...as("acme-admin"), body: { jobs: [{ key: "a", queue: "q", name: "x" }] } })).status).toBe(429);
    expect((await api.req("GET", "/v1/usage", as("acme-admin"))).body.usage.unfinishedJobs).toBe(2);
    // Another tenant isn't held to acme's quota.
    expect((await enqueue("bravo")).status).toBe(201);
    // A job finishes: room for one more.
    const lease = await api.req("POST", "/v1/leases", { ...as("acme-worker"), body: { queues: ["q"], workerId: "w" } });
    await api.req("POST", `/v1/jobs/${lease.body.job.id}/complete`, { ...as("acme-worker"), body: { leaseToken: lease.body.leaseToken } });
    expect((await enqueue()).status).toBe(201);
    expect((await enqueue()).status).toBe(429);
  });

  it("retried and scheduled jobs count against max unfinished jobs", async () => {
    const first = await enqueue();
    await api.req("POST", `/v1/jobs/${first.body.id}/cancel`, as("acme-admin"));
    await enqueue();
    await setQuotas("acme", { maxUnfinishedJobs: 1 });
    // A retry would make a second unfinished job.
    const retry = await api.req("POST", `/v1/jobs/${first.body.id}/retry`, as("acme-admin"));
    expect(retry.body).toEqual(quotaBody("maxUnfinishedJobs", 1));
    expect((await api.req("GET", `/v1/jobs/${first.body.id}`, as("acme-admin"))).body.state).toBe("cancelled");
    // A schedule's run is passed over (the schedule moves on to its next slot).
    await setQuotas("acme", { maxUnfinishedJobs: null });
    const schedule = await api.req("POST", "/v1/schedules", { ...as("acme-admin"), body: { name: "s", queue: "q", jobName: "x", cron: "* * * * *" } });
    await setQuotas("acme", { maxUnfinishedJobs: 1 });
    api.clock.advance(61_000);
    expect(await api.scheduler.tick()).toEqual([]);
    const after = await api.req("GET", `/v1/schedules/${schedule.body.id}`, as("acme-admin"));
    expect(Date.parse(after.body.nextRunAt)).toBeGreaterThan(api.clock.now());
    expect((await api.req("GET", `/v1/jobs?scheduleId=${schedule.body.id}`, as("acme-admin"))).body.items).toEqual([]);
    // With room, the next slot fires.
    await setQuotas("acme", { maxUnfinishedJobs: 2 });
    api.clock.advance(61_000);
    expect(await api.scheduler.tick()).toHaveLength(1);
    // And a manual trigger is refused like an enqueue.
    expect((await api.req("POST", `/v1/schedules/${schedule.body.id}/trigger`, as("acme-admin"))).body).toEqual(quotaBody("maxUnfinishedJobs", 2));
  });

  it("max enqueue rate: jobs created in the last 60 seconds", async () => {
    await setQuotas("acme", { maxEnqueuePerMinute: 2 });
    expect((await enqueue()).status).toBe(201);
    api.clock.advance(30_000);
    expect((await enqueue()).status).toBe(201);
    expect((await enqueue()).body).toEqual(quotaBody("maxEnqueuePerMinute", 2));
    api.clock.advance(30_001); // the first one is now more than a minute old
    expect((await enqueue()).status).toBe(201);
    expect((await api.req("GET", "/v1/usage", as("acme-admin"))).body.usage.enqueuesLastMinute).toBe(2);
  });

  it("max schedules, webhooks and tokens (a rotation replaces a token, and isn't a new one)", async () => {
    await setQuotas("acme", { maxSchedules: 1, maxWebhooks: 1, maxTokens: 4 });
    const A = as("acme-admin");
    expect((await api.req("POST", "/v1/schedules", { ...A, body: { name: "a", queue: "q", jobName: "x", cron: "* * * * *" } })).status).toBe(201);
    expect((await api.req("POST", "/v1/schedules", { ...A, body: { name: "b", queue: "q", jobName: "x", cron: "* * * * *" } })).body).toEqual(quotaBody("maxSchedules", 1));
    expect((await api.req("POST", "/v1/webhooks", { ...A, body: { url: "http://127.0.0.1:9/a", events: ["*"] } })).status).toBe(201);
    expect((await api.req("POST", "/v1/webhooks", { ...A, body: { url: "http://127.0.0.1:9/b", events: ["*"] } })).body).toEqual(quotaBody("maxWebhooks", 1));
    // acme has 3 tokens: one more fits.
    const fourth = await api.req("POST", "/v1/tokens", { ...A, body: { name: "t4", scopes: ["jobs:read"] } });
    expect(fourth.status).toBe(201);
    expect((await api.req("POST", "/v1/tokens", { ...A, body: { name: "t5", scopes: ["jobs:read"] } })).body).toEqual(quotaBody("maxTokens", 4));
    // The system's route is held to the same quota.
    expect((await api.req("POST", "/v1/tenants/acme/tokens", { ...as("ops"), body: { name: "t5", scopes: ["jobs:read"] } })).status).toBe(429);
    expect((await api.req("POST", `/v1/tokens/${fourth.body.id}/rotate`, { ...A, body: { graceSeconds: 60 } })).status).toBe(201);
    await api.req("DELETE", `/v1/tokens/${fourth.body.id}`, A);
    expect((await api.req("GET", "/v1/usage", A)).body.usage.tokens).toBe(4); // the rotated one's replacement still counts
  });

  it("no quota set is unlimited, and the default tenant is unlimited unless set", async () => {
    for (let i = 0; i < 30; i++) expect((await enqueue("default")).status).toBe(201);
    const usage = await api.req("GET", "/v1/usage", as("default-admin"));
    expect(usage.body).toEqual({
      tenantId: "default",
      quotas: { maxUnfinishedJobs: null, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: null, maxOpenBatches: null, maxJobsPerBatch: null, maxWorkers: null, maxLabelsPerJob: null },
      // The defaulted quotas have a deployment default (not set by the tenant: the default applies).
      limits: { maxUnfinishedJobs: null, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: null, maxOpenBatches: 1000, maxJobsPerBatch: 100000, maxWorkers: null, maxLabelsPerJob: 32 },
      usage: { unfinishedJobs: 30, schedules: 0, webhooks: 0, tokens: 1, enqueuesLastMinute: 30, openBatches: 0, largestOpenBatch: 0, workers: 0 },
      retention: { workerRetentionMs: 604_800_000 },
    });
    await setQuotas("default", { maxUnfinishedJobs: 30 });
    expect((await enqueue("default")).status).toBe(429);
  });
});

describe("usage", () => {
  it("a tenant sees its own; a system token sees any tenant's (suspended included); a tenant can't ask for another's", async () => {
    await setQuotas("acme", { maxUnfinishedJobs: 10 });
    await enqueue();
    await enqueue("bravo");
    const own = await api.req("GET", "/v1/usage", as("acme-reader"));
    expect(own.body).toEqual({
      tenantId: "acme",
      quotas: { maxUnfinishedJobs: 10, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: null, maxOpenBatches: null, maxJobsPerBatch: null, maxWorkers: null, maxLabelsPerJob: null },
      limits: { maxUnfinishedJobs: 10, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: null, maxOpenBatches: 1000, maxJobsPerBatch: 100000, maxWorkers: null, maxLabelsPerJob: 32 },
      usage: { unfinishedJobs: 1, schedules: 0, webhooks: 0, tokens: 3, enqueuesLastMinute: 1, openBatches: 0, largestOpenBatch: 0, workers: 0 },
      retention: { workerRetentionMs: 604_800_000 },
    });
    expect((await api.req("GET", "/v1/tenants/acme/usage", as("ops"))).body).toEqual(own.body);
    expect((await api.req("GET", "/v1/tenants/bravo/usage", as("acme-admin"))).status).toBe(403);
    await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { status: "suspended" } });
    expect((await api.req("GET", "/v1/tenants/acme/usage", as("ops"))).body.usage.unfinishedJobs).toBe(1);
    expect((await api.req("GET", "/v1/tenants/nobody/usage", as("ops"))).status).toBe(404);
  });
});

describe("the audit log", () => {
  it("records who did what (token id, tenant, action, target, request id), with no secrets", async () => {
    const A = { ...as("acme-admin"), headers: { "x-request-id": "req-42" } };
    const t = (await api.req("POST", "/v1/tokens", { ...A, body: { name: "ci", scopes: ["jobs:read"] } })).body;
    const rotated = (await api.req("POST", `/v1/tokens/${t.id}/rotate`, { ...A, body: {} })).body;
    await api.req("DELETE", `/v1/tokens/${rotated.id}`, A);
    const hook = (await api.req("POST", "/v1/webhooks", { ...A, body: { url: "http://127.0.0.1:9/h", events: ["*"] } })).body;
    const newSecret = (await api.req("POST", `/v1/webhooks/${hook.id}/rotate-secret`, { ...A, body: {} })).body.secret;
    await api.req("DELETE", `/v1/webhooks/${hook.id}`, A);
    const s = (await api.req("POST", "/v1/schedules", { ...A, body: { name: "s", queue: "q", jobName: "x", cron: "* * * * *", payload: { secret: "payload-body" } } })).body;
    await api.req("PATCH", `/v1/schedules/${s.id}`, { ...A, body: { cron: "5 * * * *" } });
    await api.req("DELETE", `/v1/schedules/${s.id}`, A);
    await api.req("POST", "/v1/queues/q/pause", A);
    await api.req("POST", "/v1/queues/q/resume", A);
    await api.req("PUT", "/v1/queues/q", { ...A, body: { concurrency: 3 } });
    const O = { ...as("ops"), headers: { "x-request-id": "ops-1" } };
    await api.req("POST", "/v1/tenants", { ...O, body: { id: "charlie" } });
    await api.req("PATCH", "/v1/tenants/acme", { ...O, body: { quotas: { maxWebhooks: 9 } } });
    await api.req("PATCH", "/v1/tenants/bravo", { ...O, body: { status: "suspended" } });
    await api.req("PATCH", "/v1/tenants/bravo", { ...O, body: { status: "active" } });
    const minted = (await api.req("POST", "/v1/tenants/acme/tokens", { ...O, body: { name: "m", scopes: ["admin"] } })).body;

    const list = await api.req("GET", "/v1/audit?limit=100", as("acme-admin"));
    expect(list.status).toBe(200);
    const mine = { kind: "tenant", tokenId: tokenId["acme-admin"] };
    const ops = { kind: "system", tokenId: expect.any(String) };
    const rows = notSetup(list.body.items).map((e) => [e.actor, e.action, e.targetId, e.tenantId, e.requestId]);
    expect(rows.reverse()).toEqual([
      [mine, "token.create", t.id, "acme", "req-42"],
      [mine, "token.rotate", t.id, "acme", "req-42"],
      [mine, "token.revoke", rotated.id, "acme", "req-42"],
      [mine, "webhook.create", hook.id, "acme", "req-42"],
      [mine, "webhook.rotate_secret", hook.id, "acme", "req-42"],
      [mine, "webhook.delete", hook.id, "acme", "req-42"],
      [mine, "schedule.create", s.id, "acme", "req-42"],
      [mine, "schedule.update", s.id, "acme", "req-42"],
      [mine, "schedule.delete", s.id, "acme", "req-42"],
      [mine, "queue.pause", "q", "acme", "req-42"],
      [mine, "queue.resume", "q", "acme", "req-42"],
      [mine, "queue.update", "q", "acme", "req-42"],
      [ops, "tenant.quota", "acme", "acme", "ops-1"],
      [ops, "token.create", minted.id, "acme", "ops-1"],
    ]);
    const everything = JSON.stringify((await api.req("GET", "/v1/audit?limit=500", as("ops"))).body) + JSON.stringify(await raw(api.system, "SELECT * FROM {audit_log}"));
    for (const leaked of [t.secret, rotated.secret, minted.secret, hook.secret, newSecret, "payload-body", secret["acme-admin"]]) expect(everything).not.toContain(leaked);
    // The system's view: every tenant's, or one's.
    const system = await api.req("GET", "/v1/audit?limit=500", as("ops"));
    expect(new Set(system.body.items.map((e: { tenantId: string }) => e.tenantId))).toEqual(new Set(["acme", "bravo", "charlie", "default"]));
    const bravo = await api.req("GET", "/v1/audit?tenant=bravo", as("ops"));
    expect(notSetup(bravo.body.items).map((e) => e.action)).toEqual(["tenant.resume", "tenant.suspend"]);
    expect((await api.req("GET", "/v1/audit?tenant=Not-An-Id", as("ops"))).status).toBe(400);
    // A tenant sees only its own, whatever it asks for.
    expect((await api.req("GET", "/v1/audit?tenant=bravo&limit=500", as("acme-admin"))).body.items.every((e: { tenantId: string }) => e.tenantId === "acme")).toBe(true);
    expect(notSetup((await api.req("GET", "/v1/audit", as("bravo-admin"))).body.items).map((e) => e.action)).toEqual(["tenant.resume", "tenant.suspend"]);
  });

  it("a change that doesn't happen, or is refused, leaves no entry", async () => {
    await api.req("DELETE", "/v1/tokens/nope", as("acme-admin"));
    await api.req("DELETE", "/v1/webhooks/nope", as("acme-admin"));
    await api.req("DELETE", "/v1/schedules/nope", as("acme-admin"));
    await setQuotas("acme", { maxSchedules: 0 });
    expect((await api.req("POST", "/v1/schedules", { ...as("acme-admin"), body: { name: "s", queue: "q", jobName: "x", cron: "* * * * *" } })).status).toBe(429);
    expect(notSetup((await api.req("GET", "/v1/audit", as("acme-admin"))).body.items).map((e) => e.action)).toEqual(["tenant.quota"]);
  });

  it("pages with opaque cursors bound to the caller and the filter", async () => {
    for (const q of ["a", "b", "c", "d", "e"]) await api.req("POST", `/v1/queues/${q}/pause`, as("acme-admin"));
    const seen: string[] = [];
    let page = await api.req("GET", "/v1/audit?limit=2", as("acme-admin"));
    for (;;) {
      seen.push(...page.body.items.map((e: { targetId: string }) => e.targetId));
      if (!page.body.nextCursor) break;
      expect(page.body.nextCursor).toMatch(/^c1\./);
      page = await api.req("GET", `/v1/audit?limit=2&cursor=${page.body.nextCursor}`, as("acme-admin"));
    }
    expect(seen.slice(0, 5)).toEqual(["e", "d", "c", "b", "a"]);
    expect(seen).toHaveLength(5 + 3); // and the setup's three tokens
    const cursor = (await api.req("GET", "/v1/audit?limit=2", as("acme-admin"))).body.nextCursor;
    const sys = (await api.req("GET", "/v1/audit?limit=2&tenant=acme", as("ops"))).body.nextCursor;
    for (const [who, path] of [
      ["bravo-admin", `/v1/audit?cursor=${cursor}`],
      ["ops", `/v1/audit?tenant=acme&cursor=${cursor}`],
      ["ops", `/v1/audit?cursor=${sys}`],
      ["acme-admin", `/v1/audit?cursor=${sys}`],
      ["acme-admin", "/v1/audit?cursor=3"],
    ] as const) {
      expect((await api.req("GET", path, as(who))).body).toEqual(errorBody("validation_error", INVALID_CURSOR));
    }
  });

  it("is append-only in the database", async () => {
    await api.req("POST", "/v1/queues/q/pause", as("acme-admin"));
    await expect(raw(api.system, "UPDATE {audit_log} SET action = 'token.create'")).rejects.toThrow("audit_log is append-only");
    await expect(raw(api.system, "INSERT INTO {audit_log} (tenant_id, actor_kind, action, target_id, at) VALUES ('', 'cli', 'x', 'y', 0)")).rejects.toThrow(/CHECK constraint failed/);
  });

  it("keeps entries for auditRetentionMs: the sweep deletes older ones in small batches", async () => {
    for (const q of ["a", "b", "c", "d", "e"]) await api.req("POST", `/v1/queues/${q}/pause`, as("acme-admin"));
    const old = (await api.system.listAudit({ limit: 500 })).items.length; // these and the setup's
    api.clock.advance(10_001);
    await api.req("POST", "/v1/queues/new/pause", as("acme-admin"));
    const deletes: number[] = [];
    const system = api.conveyor.system;
    const real = system.deleteAuditBefore.bind(system);
    system.deleteAuditBefore = async (ts, limit) => {
      const n = await real(ts, limit);
      deletes.push(n);
      return n;
    };
    expect(await new Maintenance(api.conveyor, { auditBatchSize: 2 }).cleanupAudit()).toBe(old);
    expect(deletes.slice(0, -1).every((n) => n === 2)).toBe(true);
    expect(deletes.at(-1)).toBeLessThan(2);
    expect((await api.req("GET", "/v1/audit", as("acme-admin"))).body.items.map((e: { targetId: string }) => e.targetId)).toEqual(["new"]);
  });
});
