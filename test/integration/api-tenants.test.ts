// The API with several tenants: every request works in its token's tenant and nowhere else;
// system tokens manage tenants and nothing more; another tenant's ids are exactly as missing as
// ids that don't exist; cursors are bound to the tenant and the query; a suspended tenant is
// refused (403) on every route.
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { INVALID_CURSOR } from "../../src/api/cursor.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Scope } from "../../src/core/types.js";
import { raw } from "../raw-sql.js";
import { errorBody, startApi, type Api, type ApiResponse } from "./api-harness.js";

const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");

let api: Api;
/** Token secrets by name: acme-admin, acme-worker, bravo-admin, bravo-worker, ops (system). */
const secret: Record<string, string> = {};

async function tenantWithTokens(id: TenantId, scopes: Record<string, Scope[]>) {
  await api.system.insertTenant({ id, name: id, status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
  for (const [name, s] of Object.entries(scopes)) secret[`${id}-${name}`] = (await createToken(api.system.forTenant(id), name, s, api.clock.now())).secret;
}

beforeEach(async () => {
  api = await startApi({ metrics: true, tokens: { admin: ["admin"], scraper: ["metrics"] }, systemTokens: ["ops"] });
  secret.ops = api.secrets.ops!;
  secret["default-admin"] = api.secrets.admin!;
  for (const t of [ACME, BRAVO]) await tenantWithTokens(t, { admin: ["admin"], worker: ["workers"], reader: ["jobs:read"], scraper: ["metrics"] });
});
afterEach(async () => {
  await api.close();
});

const as = (name: string) => ({ token: secret[name]! });
const ids = (res: ApiResponse) => (res.body.items as { id: string }[]).map((j) => j.id);

describe("the tenant comes from the token, and from nothing else", () => {
  it("each tenant's token sees and changes only its own tenant's jobs", async () => {
    const a = await api.req("POST", "/v1/jobs", { ...as("acme-admin"), body: { queue: "emails", name: "send" } });
    const b = await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "emails", name: "send" } });
    expect([a.status, b.status]).toEqual([201, 201]);
    expect(ids(await api.req("GET", "/v1/jobs", as("acme-admin")))).toEqual([a.body.id]);
    expect(ids(await api.req("GET", "/v1/jobs", as("bravo-admin")))).toEqual([b.body.id]);
    expect(ids(await api.req("GET", "/v1/jobs", as("default-admin")))).toEqual([]);
    expect((await api.system.forTenant(ACME).getJob(a.body.id))?.tenantId).toBe(ACME);
  });

  it("no header, query parameter or body field moves a request to another tenant", async () => {
    const b = await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "q", name: "x" } });
    const tricks = { "x-tenant": "bravo", "x-tenant-id": "bravo", "x-conveyor-tenant": "bravo", tenant: "bravo" };
    const list = await api.req("GET", "/v1/jobs?tenant=bravo&tenantId=bravo", { ...as("acme-admin"), headers: tricks });
    expect(ids(list)).toEqual([]);
    expect((await api.req("GET", `/v1/jobs/${b.body.id}?tenant=bravo`, { ...as("acme-admin"), headers: tricks })).status).toBe(404);
    const made = await api.req("POST", "/v1/jobs?tenant=bravo", { ...as("acme-admin"), headers: tricks, body: { queue: "q", name: "x", tenantId: "bravo", tenant: "bravo" } });
    expect(made.status).toBe(201);
    expect((await api.system.forTenant(ACME).getJob(made.body.id))?.tenantId).toBe(ACME);
    expect(await api.system.forTenant(BRAVO).getJob(made.body.id)).toBeUndefined();
  });

  it("a worker leases only its own tenant's jobs from a queue of the same name", async () => {
    await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "emails", name: "b", priority: 100 } });
    const mine = await api.req("POST", "/v1/jobs", { ...as("acme-admin"), body: { queue: "emails", name: "a" } });
    const lease = await api.req("POST", "/v1/leases", { ...as("acme-worker"), body: { queues: ["emails"], workerId: "w1" } });
    expect(lease.status).toBe(201);
    expect(lease.body.job.id).toBe(mine.body.id);
    expect((await api.req("POST", "/v1/leases", { ...as("acme-worker"), body: { queues: ["emails"], workerId: "w1" } })).status).toBe(204);
  });

  it("a token whose tenant no longer exists is refused with 401", async () => {
    await tenantWithTokens(tenantId("ghost"), { admin: ["admin"] });
    expect((await api.req("GET", "/v1/jobs", as("ghost-admin"))).status).toBe(200);
    await raw(api.system, "DELETE FROM {tenants} WHERE id = 'ghost'");
    const res = await api.req("GET", "/v1/jobs", as("ghost-admin"));
    expect(res.status).toBe(401);
    expect(res.body).toEqual(errorBody("unauthorized", "missing or invalid API token"));
  });

  // Metrics are per tenant: a metrics token reads its own tenant's counters, folded from the event
  // log (whichever process wrote the events), and never another's. The log-wide gauges describe the
  // whole installation, so only the server's own tenant (default) gets them.
  it("/metrics is per tenant: a metrics token counts its own tenant's jobs only, and the log-wide gauges are the server's own tenant's", async () => {
    for (const t of ["acme-admin", "bravo-admin"]) await api.req("POST", "/v1/jobs", { ...as(t), body: { queue: "emails", name: "send" } });
    await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "emails", name: "send" } });
    await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "bravo-only", name: "send" } });
    await api.system.sequenceEvents(1000);
    const scrape = async (token: string) => {
      const res = await api.req("GET", "/metrics", { token });
      expect(res.status).toBe(200);
      return res.text;
    };
    const acme = await scrape(secret["acme-scraper"]!);
    const bravo = await scrape(secret["bravo-scraper"]!);
    const own = await scrape(api.secrets.scraper!);
    expect(acme).toContain('conveyor_jobs_enqueued_total{queue="emails"} 1');
    expect(bravo).toContain('conveyor_jobs_enqueued_total{queue="emails"} 2');
    expect(bravo).toContain('conveyor_jobs_enqueued_total{queue="bravo-only"} 1');
    expect(acme).not.toContain("bravo-only");
    expect(own).not.toContain("conveyor_jobs_enqueued_total{");
    expect(own).toMatch(/^conveyor_event_log_rows \d+$/m);
    // Job log metrics: each tenant's own, without labels.
    for (const text of [acme, bravo, own]) expect(text).toMatch(/^conveyor_job_log_lines 0$/m);
    expect(acme).not.toMatch(/conveyor_job_log_\w+\{/);
    expect(acme).not.toMatch(/^conveyor_event_log_rows /m);
    expect(bravo).not.toMatch(/^conveyor_event_log_rows /m);
  });
});

describe("a suspended tenant", () => {
  it("gets 403 on every route (the public /health aside), whatever its token's scopes, until it is resumed", async () => {
    const routes = api.api.router.routes.filter((r) => r.scope !== undefined);
    expect(routes.length).toBeGreaterThan(40);
    const suspend = await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { status: "suspended" } });
    expect(suspend.body).toMatchObject({ id: "acme", status: "suspended" });
    for (const route of routes) {
      for (const token of ["acme-admin", "acme-worker", "acme-reader"]) {
        const res = await api.req(route.method, route.pattern.replace(/:\w+/g, "x"), { ...as(token), body: {} });
        expect({ route: `${route.method} ${route.pattern}`, token, status: res.status, body: res.body }).toEqual({
          route: `${route.method} ${route.pattern}`,
          token,
          status: 403,
          body: errorBody("tenant_unavailable", "tenant acme is suspended"),
        });
      }
    }
    expect((await api.req("GET", "/health", as("acme-admin"))).status).toBe(200);
    // Other tenants carry on.
    expect((await api.req("GET", "/v1/jobs", as("bravo-admin"))).status).toBe(200);
    await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { status: "active" } });
    expect((await api.req("GET", "/v1/jobs", as("acme-admin"))).status).toBe(200);
  });
});

describe("system tokens and /v1/tenants", () => {
  it("create, list, get, suspend and resume tenants", async () => {
    const created = await api.req("POST", "/v1/tenants", { ...as("ops"), body: { id: "charlie", name: "Charlie Inc." } });
    expect(created.status).toBe(201);
    expect(created.body).toEqual({
      id: "charlie",
      name: "Charlie Inc.",
      status: "active",
      quotas: { maxUnfinishedJobs: null, maxSchedules: null, maxWebhooks: null, maxTokens: null, maxEnqueuePerMinute: null, maxOpenBatches: null, maxJobsPerBatch: null, maxWorkers: null, maxLabelsPerJob: null },
      jobLogCaps: { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: null },
      createdAt: expect.any(String),
      updatedAt: expect.any(String),
    });
    expect((await api.req("GET", "/v1/tenants", as("ops"))).body.items.map((t: { id: string }) => t.id)).toEqual(["acme", "bravo", "charlie", "default"]);
    expect((await api.req("GET", "/v1/tenants/charlie", as("ops"))).body.name).toBe("Charlie Inc.");
    expect((await api.req("PATCH", "/v1/tenants/charlie", { ...as("ops"), body: { status: "suspended" } })).body.status).toBe("suspended");
    expect((await api.req("PATCH", "/v1/tenants/charlie", { ...as("ops"), body: { status: "active" } })).body.status).toBe("active");
  });

  it.each(["Acme", "-acme", "_acme", "a".repeat(64), "has space", "x:y", "é", ""])("refuses the tenant id %j (400)", async (id) => {
    const res = await api.req("POST", "/v1/tenants", { ...as("ops"), body: { id } });
    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe("validation_error");
  });

  it("refuses a second tenant with the same id (409), a bad status (400) and unknown tenants (404)", async () => {
    expect((await api.req("POST", "/v1/tenants", { ...as("ops"), body: { id: "acme" } })).status).toBe(409);
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { status: "deleted" } })).status).toBe(400);
    expect((await api.req("PATCH", "/v1/tenants/nobody", { ...as("ops"), body: { status: "active" } })).body).toEqual(errorBody("not_found", "tenant nobody not found"));
    expect((await api.req("GET", "/v1/tenants/Not%20An%20Id", as("ops"))).status).toBe(404);
  });

  it("a tenant's own job log caps: set at creation or with PATCH (null: the server's setting), checked, audited, and recorded as tenant.log_caps when they change", async () => {
    const created = await api.req("POST", "/v1/tenants", { ...as("ops"), body: { id: "charlie", jobLogCaps: { jobBytes: 100_000 } } });
    expect(created.body.jobLogCaps).toEqual({ lineBytes: null, attemptBytes: null, jobBytes: 100_000, tenantBytes: null });
    const patched = await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { jobLogCaps: { attemptBytes: 50_000, tenantBytes: 10_000_000 }, quotas: { maxTokens: 9 } } });
    expect(patched.status).toBe(200);
    expect(patched.body).toMatchObject({ jobLogCaps: { lineBytes: null, attemptBytes: 50_000, jobBytes: null, tenantBytes: 10_000_000 }, quotas: { maxTokens: 9 } });
    // The same again: no second entry, no second event.
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { jobLogCaps: { attemptBytes: 50_000 } } })).status).toBe(200);
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { jobLogCaps: { attemptBytes: null } } })).body.jobLogCaps.attemptBytes).toBeNull();
    const audit = await api.req("GET", "/v1/audit?tenant=acme", as("ops"));
    expect(audit.body.items.filter((e: { action: string }) => e.action === "tenant.log_caps").map((e: { actor: { kind: string } }) => e.actor.kind)).toEqual(["system", "system"]);
    await api.system.sequenceEvents(1000);
    const events = (await api.system.forTenant(ACME).listEvents()).filter((e) => e.type === "tenant.log_caps");
    expect(events.map((e) => (e.data as { caps: { attemptBytes: number | null } }).caps.attemptBytes)).toEqual([50_000, null]);
    // Refused (400), changing nothing: unknown, not a whole number, out of range, or out of order with the caps kept.
    for (const jobLogCaps of [{ lines: 5 }, { jobBytes: "big" }, { jobBytes: 0 }, { lineBytes: 100 }, { lineBytes: 20_000_000 }, { jobBytes: 20_000_000 }, []]) {
      const res = await api.req("PATCH", "/v1/tenants/acme", { ...as("ops"), body: { jobLogCaps } });
      expect({ jobLogCaps, status: res.status, code: res.body.error?.code }).toEqual({ jobLogCaps, status: 400, code: "validation_error" });
    }
    expect((await api.req("GET", "/v1/tenants/acme", as("ops"))).body.jobLogCaps).toEqual({ lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: 10_000_000 });
    // Only a system token changes them; an unknown tenant is 404.
    expect((await api.req("PATCH", "/v1/tenants/acme", { ...as("acme-admin"), body: { jobLogCaps: { jobBytes: 1 } } })).status).toBe(403);
    expect((await api.req("PATCH", "/v1/tenants/nobody", { ...as("ops"), body: { jobLogCaps: { jobBytes: 1000 } } })).status).toBe(404);
  });

  it("mint a tenant's token, which then works in that tenant only", async () => {
    await api.req("POST", "/v1/tenants", { ...as("ops"), body: { id: "charlie" } });
    const minted = await api.req("POST", "/v1/tenants/charlie/tokens", { ...as("ops"), body: { name: "first-admin", scopes: ["admin"] } });
    expect(minted.status).toBe(201);
    expect(minted.body).toMatchObject({ tenantId: "charlie", name: "first-admin", scopes: ["admin"], secret: expect.stringMatching(/^cvy_/) });
    const job = await api.req("POST", "/v1/jobs", { token: minted.body.secret, body: { queue: "q", name: "x" } });
    expect(job.status).toBe(201);
    expect((await api.system.forTenant(tenantId("charlie")).getJob(job.body.id))?.tenantId).toBe("charlie");
    expect((await api.req("GET", "/v1/tenants", { token: minted.body.secret })).status).toBe(403);
    expect((await api.req("POST", "/v1/tenants/nobody/tokens", { ...as("ops"), body: { name: "x", scopes: ["admin"] } })).status).toBe(404);
  });

  it("a system token can't read or write any tenant's jobs, and no API route creates a system token", async () => {
    const job = await api.req("POST", "/v1/jobs", { ...as("acme-admin"), body: { queue: "q", name: "x" } });
    for (const [method, path] of [
      ["GET", "/v1/jobs"],
      ["GET", `/v1/jobs/${job.body.id}`],
      ["POST", "/v1/jobs"],
      ["POST", "/v1/leases"],
      ["GET", "/v1/tokens"],
      ["POST", "/v1/tokens"],
    ] as const) {
      expect((await api.req(method, path, { ...as("ops"), body: { queue: "q", name: "x", queues: ["q"], workerId: "w", scopes: ["admin"] } })).status).toBe(403);
    }
    // A tenant admin asking for a "system" token gets a token of its own tenant, which can't manage tenants.
    const made = await api.req("POST", "/v1/tokens", { ...as("acme-admin"), body: { name: "sneaky", scopes: ["admin"], system: true, kind: "system" } });
    expect(made.status).toBe(201);
    expect((await api.req("GET", "/v1/tenants", { token: made.body.secret })).status).toBe(403);
    expect(await api.system.listSystemTokens()).toHaveLength(1);
  });
});

describe("another tenant's ids are exactly as missing as ids that don't exist", () => {
  /**
   * An id of the same form that doesn't exist, sorting just before the real one (ids sort in
   * creation order, and a flow refuses a dependency on an id that sorts after its own jobs': the
   * missing id must stand in the same order as the real one for the answers to be comparable).
   */
  const missing = (id: string) => {
    for (let i = id.length - 1; i >= 0; i--) if (id[i]! > "0" && /[0-9a-z]/.test(id[i]!)) return id.slice(0, i) + "0" + id.slice(i + 1);
    throw new Error(`can't make a missing id from ${id}`);
  };

  it("on every route that takes an id: same status, same body, and the other tenant's rows unchanged", async () => {
    // Bravo's things.
    const B = as("bravo-admin");
    const job = (await api.req("POST", "/v1/jobs", { ...B, body: { queue: "q", name: "x" } })).body;
    const leased = (await api.req("POST", "/v1/jobs", { ...B, body: { queue: "lq", name: "x" } })).body;
    const lease = (await api.req("POST", "/v1/leases", { ...as("bravo-worker"), body: { queues: ["lq"], workerId: "bw" } })).body;
    // Its log: lines another tenant must not see, or even learn exist.
    const logged = await api.system.forTenant(BRAVO).appendJobLogs(leased.id, lease.leaseToken, [{ level: "error", message: "bravo's secret", at: api.clock.now() }], {
      maxLineBytes: 8192,
      maxAttemptBytes: 65_536,
      maxJobBytes: 65_536,
      maxTenantBytes: 65_536,
    });
    expect(logged).toMatchObject({ stored: 1 });
    const flow = (await api.req("POST", "/v1/flows", { ...B, body: { jobs: [{ key: "a", queue: "f", name: "x" }] } })).body;
    const schedule = (await api.req("POST", "/v1/schedules", { ...B, body: { name: "s", queue: "q", jobName: "x", cron: "0 * * * *" } })).body;
    const hook = (await api.req("POST", "/v1/webhooks", { ...B, body: { url: "http://127.0.0.1:9/h", events: ["*"] } })).body;
    const token = (await api.req("POST", "/v1/tokens", { ...B, body: { name: "t", scopes: ["jobs:read"] } })).body;
    // A concurrency group: its key is the "id" (a query parameter), and a job of it.
    const groupKey = "customer-7";
    await api.req("PUT", `/v1/queues/q/group-limit?key=${groupKey}`, { ...B, body: { limit: 3 } });
    await api.req("POST", "/v1/jobs", { ...B, body: { queue: "q", name: "x", concurrencyKey: groupKey } });
    const batch = (await api.req("POST", "/v1/batches", { ...B, body: { name: "b", jobs: [{ queue: "bq", name: "x" }], open: true } })).body.batch;
    expect([job.id, leased.id, lease.leaseToken, flow.id, schedule.id, hook.id, token.id, batch.id].every(Boolean)).toBe(true);
    const before = await snapshot(BRAVO);

    const lt = lease.leaseToken as string;
    const cases: [method: string, path: (id: string) => string, id: string, body?: unknown][] = [
      ["GET", (id) => `/v1/jobs/${id}`, job.id],
      ["GET", (id) => `/v1/jobs/${id}/events`, job.id],
      ["GET", (id) => `/v1/jobs/${id}/explain`, job.id],
      ["GET", (id) => `/v1/jobs/${id}/dependencies`, job.id],
      ["GET", (id) => `/v1/jobs/${id}/dependents`, job.id],
      ["GET", (id) => `/v1/jobs/${id}/logs`, leased.id],
      ["GET", (id) => `/v1/jobs/${id}/logs?attempt=1&minLevel=warn&limit=5`, leased.id],
      ["GET", (id) => `/v1/jobs/${id}/logs/summary`, leased.id],
      ["POST", (id) => `/v1/jobs/${id}/cancel`, job.id],
      ["POST", (id) => `/v1/jobs/${id}/retry`, job.id],
      ["POST", (id) => `/v1/jobs/${id}/heartbeat`, leased.id, { leaseToken: lt }],
      ["POST", (id) => `/v1/jobs/${id}/progress`, leased.id, { leaseToken: lt, progress: 0.5 }],
      ["POST", (id) => `/v1/jobs/${id}/logs`, leased.id, { leaseToken: lt, lines: [{ level: "info", message: "acme was here" }] }],
      ["POST", (id) => `/v1/jobs/${id}/complete`, leased.id, { leaseToken: lt }],
      ["POST", (id) => `/v1/jobs/${id}/fail`, leased.id, { leaseToken: lt, error: "x" }],
      ["POST", (id) => `/v1/jobs/${id}/release`, leased.id, { leaseToken: lt }],
      ["POST", () => "/v1/jobs", job.id, (id: string) => ({ queue: "q", name: "x", dependsOn: [id] })],
      ["POST", () => "/v1/flows", job.id, (id: string) => ({ jobs: [{ key: "a", queue: "q", name: "x", dependsOn: [{ jobId: id }] }] })],
      ["GET", (id) => `/v1/flows/${id}`, flow.id],
      ["POST", (id) => `/v1/flows/${id}/cancel`, flow.id],
      ["GET", (id) => `/v1/schedules/${id}`, schedule.id],
      ["PATCH", (id) => `/v1/schedules/${id}`, schedule.id, { cron: "5 * * * *" }],
      ["POST", (id) => `/v1/schedules/${id}/trigger`, schedule.id],
      ["DELETE", (id) => `/v1/schedules/${id}`, schedule.id],
      ["GET", (id) => `/v1/jobs?scheduleId=${id}`, schedule.id],
      ["POST", (id) => `/v1/webhooks/${id}/rotate-secret`, hook.id],
      ["GET", (id) => `/v1/webhooks/${id}/deliveries`, hook.id],
      ["DELETE", (id) => `/v1/webhooks/${id}`, hook.id],
      ["POST", (id) => `/v1/tokens/${id}/rotate`, token.id],
      ["DELETE", (id) => `/v1/tokens/${id}`, token.id],
      ["GET", (id) => `/v1/batches/${id}`, batch.id],
      ["GET", (id) => `/v1/batches/${id}/jobs`, batch.id],
      ["POST", () => "/v1/jobs", batch.id, (id: string) => ({ queue: "q", name: "x", batchId: id })],
      ["POST", (id) => `/v1/batches/${id}/close`, batch.id],
      ["POST", (id) => `/v1/batches/${id}/cancel`, batch.id],
      ["POST", (id) => `/v1/batches/${id}/retry`, batch.id],
      ["GET", (id) => `/v1/queues/q/group-limit?key=${id}`, groupKey],
      ["DELETE", (id) => `/v1/queues/q/group-limit?key=${id}`, groupKey],
      ["PUT", (id) => `/v1/queues/q/group-limit?key=${id}`, groupKey, { limit: 1 }],
      ["GET", (id) => `/v1/jobs?concurrencyKey=${id}`, groupKey],
    ];
    for (const [method, path, theirs, body] of cases) {
      const send = async (id: string, token: string) => {
        const b = typeof body === "function" ? (body as (id: string) => unknown)(id) : (body ?? {});
        const res = await api.req(method, path(id), { ...as(token), body: b });
        // The id itself may appear in the message; everything else must be the same.
        return { status: res.status, body: JSON.parse(res.text.split(id).join("<id>")) };
      };
      const foreign = await send(theirs, method === "POST" && path(theirs).includes("/v1/jobs/") && body ? "acme-worker" : "acme-admin");
      const absent = await send(missing(theirs), method === "POST" && path(theirs).includes("/v1/jobs/") && body ? "acme-worker" : "acme-admin");
      expect({ case: `${method} ${path("<id>")}`, ...foreign }).toEqual({ case: `${method} ${path("<id>")}`, ...absent });
      expect(foreign.status, `${method} ${path("<id>")}`).not.toBe(500);
    }
    expect(await snapshot(BRAVO)).toEqual(before);
    // Its log too: only its own line.
    expect((await api.system.forTenant(BRAVO).listJobLogs(leased.id))!.items.map((l) => l.message)).toEqual(["bravo's secret"]);
  });

  /** A tenant's rows, as its admin sees them through the API. */
  async function snapshot(t: TenantId) {
    const A = as(`${t}-admin`);
    const get = async (path: string) => (await api.req("GET", path, A)).body;
    return {
      jobs: await get("/v1/jobs"),
      batches: await get("/v1/batches"),
      schedules: await get("/v1/schedules"),
      webhooks: await get("/v1/webhooks"),
      tokens: (await get("/v1/tokens")).items.map((x: { id: string; revokedAt: string | null; replacedBy: string | null }) => [x.id, x.revokedAt, x.replacedBy]),
      groupLimits: await get("/v1/group-limits"),
      held: await get("/v1/queues/q/held"),
    };
  }
});

describe("tags", () => {
  it("the same tags in two tenants: each tenant's token lists, pages and schedules only its own jobs by them", async () => {
    const mine: Record<string, string[]> = { acme: [], bravo: [] };
    for (let i = 0; i < 3; i++) {
      for (const t of ["acme", "bravo"]) mine[t]!.push((await api.req("POST", "/v1/jobs", { ...as(`${t}-admin`), body: { queue: "q", name: "x", tags: ["customer:1"] } })).body.id);
    }
    for (const t of ["acme", "bravo"]) {
      const first = await api.req("GET", "/v1/jobs?tags=customer:1&limit=2", as(`${t}-admin`));
      const second = await api.req("GET", `/v1/jobs?tags=customer:1&limit=2&cursor=${first.body.nextCursor}`, as(`${t}-admin`));
      expect([...ids(first), ...ids(second)]).toEqual([...mine[t]!].reverse());
    }
    // Acme's cursor for this tag filter is refused for bravo's token.
    const acme = await api.req("GET", "/v1/jobs?tags=customer:1&limit=1", as("acme-admin"));
    expect(await api.req("GET", `/v1/jobs?tags=customer:1&limit=1&cursor=${acme.body.nextCursor}`, as("bravo-admin"))).toMatchObject({ status: 400, body: errorBody("validation_error", INVALID_CURSOR) });
    // A schedule's tags tag its own tenant's jobs only.
    const s = await api.req("POST", "/v1/schedules", { ...as("bravo-admin"), body: { name: "n", queue: "q", jobName: "r", cron: "* * * * *", tags: ["customer:1", "nightly"] } });
    await api.req("POST", `/v1/schedules/${s.body.id}/trigger`, as("bravo-admin"));
    expect(ids(await api.req("GET", "/v1/jobs?tags=nightly", as("acme-admin")))).toEqual([]);
    expect(ids(await api.req("GET", "/v1/jobs?tags=nightly", as("bravo-admin")))).toHaveLength(1);
  });
});

describe("bulk actions", () => {
  it("a tenant's bulk preview and actions see and change only its own jobs; another tenant's cursor is refused", async () => {
    for (const t of ["acme", "bravo"]) {
      for (let i = 0; i < 3; i++) await api.req("POST", "/v1/jobs", { ...as(`${t}-admin`), body: { queue: "q", name: "x", tags: ["campaign:1"] } });
    }
    expect((await api.req("POST", "/v1/bulk/preview", { ...as("bravo-admin"), body: { tags: ["campaign:1"] } })).body).toMatchObject({ count: 3, more: false });
    const first = await api.req("POST", "/v1/bulk/cancel", { ...as("bravo-admin"), body: { tags: ["campaign:1"], limit: 2 } });
    expect(first.body).toMatchObject({ changed: 2, more: true });
    expect(await api.req("POST", "/v1/bulk/cancel", { ...as("acme-admin"), body: { tags: ["campaign:1"], limit: 2, cursor: first.body.nextCursor } })).toMatchObject({
      status: 400,
      body: errorBody("validation_error", INVALID_CURSOR),
    });
    expect((await api.req("POST", "/v1/bulk/cancel", { ...as("bravo-admin"), body: { tags: ["campaign:1"], limit: 2, cursor: first.body.nextCursor } })).body).toMatchObject({ changed: 1, more: false });
    const states = async (t: string) => ((await api.req("GET", "/v1/jobs", as(`${t}-admin`))).body.items as { state: string }[]).map((j) => j.state);
    expect(await states("bravo")).toEqual(["cancelled", "cancelled", "cancelled"]);
    expect(await states("acme")).toEqual(["waiting", "waiting", "waiting"]);
    const audits = async (t: string) => ((await api.req("GET", "/v1/audit", as(`${t}-admin`))).body.items as { action: string }[]).filter((e) => e.action.startsWith("jobs.bulk_")).length;
    expect([await audits("acme"), await audits("bravo")]).toEqual([0, 2]);
  });
});

describe("cursors are opaque, and bound to the tenant and the query", () => {
  async function pages(t: TenantId) {
    for (let i = 0; i < 3; i++) {
      await api.req("POST", "/v1/jobs", { ...as(`${t}-admin`), body: { queue: "q", name: "x" } });
      api.clock.advance(1);
    }
    const first = await api.req("GET", "/v1/jobs?limit=1&queue=q", as(`${t}-admin`));
    return { first, cursor: first.body.nextCursor as string };
  }

  it("a cursor works for the same tenant and filters (the limit may change)", async () => {
    const { first, cursor } = await pages(ACME);
    const next = await api.req("GET", `/v1/jobs?limit=5&queue=q&cursor=${cursor}`, as("acme-admin"));
    expect(next.status).toBe(200);
    expect(ids(next)).toHaveLength(2);
    expect(ids(next)).not.toContain(ids(first)[0]);
  });

  it("is refused (400) from another tenant, with other filters, on another list, edited, or as a raw job id", async () => {
    const { first, cursor } = await pages(ACME);
    await pages(BRAVO);
    const refused = errorBody("validation_error", INVALID_CURSOR);
    const tries: [string, string][] = [
      ["bravo-admin", `/v1/jobs?limit=1&queue=q&cursor=${cursor}`],
      ["acme-admin", `/v1/jobs?limit=1&queue=other&cursor=${cursor}`],
      ["acme-admin", `/v1/jobs?limit=1&cursor=${cursor}`],
      ["acme-admin", `/v1/jobs?limit=1&queue=q&state=waiting&cursor=${cursor}`],
      ["acme-admin", `/v1/jobs/${ids(first)[0]}/dependents?cursor=${cursor}`],
      ["acme-admin", `/v1/jobs?limit=1&queue=q&cursor=${ids(first)[0]}`],
      // Another position, keeping the signature.
      ["acme-admin", `/v1/jobs?limit=1&queue=q&cursor=${cursor.replace(/\.[^.]+\./, `.${Buffer.from("zzzzzzzzzzzzzzzzzzzz").toString("base64url")}.`)}`],
      ["acme-admin", `/v1/jobs?limit=1&queue=q&cursor=${cursor.slice(0, -2)}`],
      ["acme-admin", `/v1/jobs?limit=1&queue=q&cursor=${randomUUID()}`],
    ];
    for (const [token, path] of tries) {
      const res = await api.req("GET", path, as(token));
      expect({ token, path, status: res.status, body: res.body }).toEqual({ token, path, status: 400, body: refused });
    }
  });

  it("a group limit list's cursor is bound the same way: tenant, list and queue filter", async () => {
    for (const t of ["acme-admin", "bravo-admin"]) for (const key of ["a", "b"]) await api.req("PUT", `/v1/queues/q/group-limit?key=${key}`, { ...as(t), body: { limit: 1 } });
    const first = await api.req("GET", "/v1/group-limits?queue=q&limit=1", as("acme-admin"));
    const cursor = encodeURIComponent(first.body.nextCursor as string);
    expect((await api.req("GET", `/v1/group-limits?queue=q&limit=1&cursor=${cursor}`, as("acme-admin"))).body.items).toMatchObject([{ concurrencyKey: "b" }]);
    const refused = errorBody("validation_error", INVALID_CURSOR);
    for (const [token, path] of [
      ["bravo-admin", `/v1/group-limits?queue=q&limit=1&cursor=${cursor}`],
      ["acme-admin", `/v1/group-limits?limit=1&cursor=${cursor}`],
      ["acme-admin", `/v1/jobs?queue=q&cursor=${cursor}`],
    ] as const) {
      const res = await api.req("GET", path, as(token));
      expect({ path, status: res.status, body: res.body }).toEqual({ path, status: 400, body: refused });
    }
  });
});

describe("concurrency groups are per tenant", () => {
  it("the same queue and key in two tenants: separate limits, separate lists, separate held-back counts", async () => {
    await api.req("PUT", "/v1/queues/q/group-limit?key=k", { ...as("acme-admin"), body: { limit: 1 } });
    await api.req("PUT", "/v1/queues/q/group-limit?key=k", { ...as("bravo-admin"), body: { limit: 5 } });
    for (const t of ["acme-admin", "bravo-admin"]) for (let i = 0; i < 3; i++) await api.req("POST", "/v1/jobs", { ...as(t), body: { queue: "q", name: "x", concurrencyKey: "k" } });
    for (const t of ["acme-worker", "bravo-worker"]) for (let i = 0; i < 3; i++) await api.req("POST", "/v1/leases", { ...as(t), body: { queues: ["q"], workerId: t } });
    expect((await api.req("GET", "/v1/queues/q/group-limit?key=k", as("acme-admin"))).body).toMatchObject({ limit: 1 });
    expect((await api.req("GET", "/v1/group-limits", as("bravo-admin"))).body.items).toMatchObject([{ queue: "q", concurrencyKey: "k", limit: 5 }]);
    // acme's group is full (1 running, 2 held); bravo's has room (3 running of 5).
    expect((await api.req("GET", "/v1/queues/q/held", as("acme-admin"))).body.groups).toEqual([{ concurrencyKey: "k", limit: 1, active: 1, waiting: 2, waitingCapped: false }]);
    expect((await api.req("GET", "/v1/queues/q/held", as("bravo-admin"))).body.groups).toEqual([]);
    expect((await api.req("DELETE", "/v1/queues/q/group-limit?key=k", as("acme-admin"))).status).toBe(204);
    expect((await api.req("GET", "/v1/queues/q/group-limit?key=k", as("bravo-admin"))).body).toMatchObject({ limit: 5 });
  });
});
