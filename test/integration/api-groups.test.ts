// Job groups over HTTP: enqueue with a group (shown on the job only when it has one), the per-group
// limits in the queue settings, and GET /v1/queues/:name/groups (paged, within the caller's tenant).
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { tenantId } from "../../src/core/tenant.js";
import { startApi, type Api } from "./api-harness.js";

const ACME = tenantId("acme");
let api: Api;
let acme: string;
beforeAll(async () => {
  api = await startApi({ tokens: { admin: ["admin"] } });
  await api.system.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
  acme = (await createToken(api.system.forTenant(ACME), "acme", ["admin"], api.clock.now())).secret;
});
afterAll(async () => {
  await api.close();
});
const admin = { as: "admin" };

describe("enqueue with a group", () => {
  it("shows the group on the job only when it has one, single and bulk", async () => {
    const one = await api.req("POST", "/v1/jobs", { ...admin, body: { queue: "enq", name: "x", group: "acme" } });
    expect(one.status).toBe(201);
    expect(one.body.group).toBe("acme");
    const bulk = await api.req("POST", "/v1/jobs/bulk", { ...admin, body: { jobs: [{ queue: "enq", name: "x", group: "b" }, { queue: "enq", name: "x" }] } });
    expect(bulk.body.jobs.map((j: Record<string, unknown>) => ("group" in j ? j.group : "(none)"))).toEqual(["b", "(none)"]);
    expect((await api.req("GET", `/v1/jobs/${one.body.id}`, admin)).body.group).toBe("acme");
  });

  it("refuses a group that is not a string or is too long (400)", async () => {
    for (const group of [7, "g".repeat(129)]) {
      const res = await api.req("POST", "/v1/jobs", { ...admin, body: { queue: "enq", name: "x", group } });
      expect(res.status).toBe(400);
    }
  });
});

describe("queue settings", () => {
  it("PUT /v1/queues/:name takes the per-group limits and returns them; 0 clears one", async () => {
    const set = await api.req("PUT", "/v1/queues/limits", { ...admin, body: { groupConcurrency: 2, groupRateLimitMax: 10, groupRateLimitIntervalMs: 1000 } });
    expect(set.body).toMatchObject({ groupConcurrency: 2, groupRateLimitMax: 10, groupRateLimitIntervalMs: 1000 });
    expect((await api.req("GET", "/v1/queues/limits", admin)).body).toMatchObject({ groupConcurrency: 2, groupRateLimitMax: 10 });
    const cleared = await api.req("PUT", "/v1/queues/limits", { ...admin, body: { groupConcurrency: 0 } });
    expect("groupConcurrency" in cleared.body).toBe(false);
    expect((await api.req("PUT", "/v1/queues/limits", { ...admin, body: { groupConcurrency: -1 } })).status).toBe(400);
    expect((await api.req("PUT", "/v1/queues/other", { ...admin, body: { groupRateLimitMax: 5 } })).body.error.message).toBe("groupRateLimitIntervalMs is required when groupRateLimitMax is set");
  });
});

describe("priority aging setting", () => {
  it("PUT /v1/queues/:name takes agingMs and returns it; 0 turns it off (and it is left out)", async () => {
    expect((await api.req("PUT", "/v1/queues/aging", { ...admin, body: { agingMs: 600_000 } })).body).toMatchObject({ name: "aging", agingMs: 600_000 });
    expect((await api.req("GET", "/v1/queues/aging", admin)).body.agingMs).toBe(600_000);
    expect("agingMs" in (await api.req("PUT", "/v1/queues/aging", { ...admin, body: { agingMs: 0 } })).body).toBe(false);
    for (const agingMs of [-1, "10m", 1.5]) expect((await api.req("PUT", "/v1/queues/aging", { ...admin, body: { agingMs } })).status).toBe(400);
  });
});

describe("GET /v1/queues/:name/groups", () => {
  it("lists the groups a page at a time, with a cursor bound to the tenant and the queue", async () => {
    await api.conveyor.updateQueue("g", { groupConcurrency: 1 });
    await api.conveyor.enqueueBulk(["a", "a", "b"].map((group) => ({ queue: "g", name: "x", group })));
    await api.broker.claim(["g"], "w");
    const first = await api.req("GET", "/v1/queues/g/groups?limit=1", admin);
    expect(first.body.items).toEqual([{ group: "a", waiting: 1, running: 1, atConcurrencyLimit: true, atRateLimit: false, lastServedAt: new Date(api.clock.now()).toISOString() }]);
    const second = await api.req("GET", `/v1/queues/g/groups?limit=1&cursor=${encodeURIComponent(first.body.nextCursor)}`, admin);
    expect(second.body).toEqual({ items: [{ group: "b", waiting: 1, running: 0, atConcurrencyLimit: false, atRateLimit: false, lastServedAt: null }], nextCursor: null });
    // The cursor is for this tenant and this queue only.
    expect((await api.req("GET", `/v1/queues/other/groups?cursor=${encodeURIComponent(first.body.nextCursor)}`, admin)).status).toBe(400);
    expect((await api.req("GET", `/v1/queues/g/groups?cursor=${encodeURIComponent(first.body.nextCursor)}`, { token: acme })).status).toBe(400);
    expect((await api.req("GET", "/v1/queues/g/groups?limit=0", admin)).status).toBe(400);
  });

  it("shows only the caller's tenant's groups, for a queue and group of the same name", async () => {
    await api.req("POST", "/v1/jobs", { token: acme, body: { queue: "shared", name: "x", group: "a" } });
    await api.req("POST", "/v1/jobs/bulk", { ...admin, body: { jobs: [{ queue: "shared", name: "x", group: "a" }, { queue: "shared", name: "x", group: "mine" }] } });
    expect((await api.req("GET", "/v1/queues/shared/groups", { token: acme })).body.items.map((g: { group: string; waiting: number }) => [g.group, g.waiting])).toEqual([["a", 1]]);
    expect((await api.req("GET", "/v1/queues/shared/groups", admin)).body.items.map((g: { group: string; waiting: number }) => [g.group, g.waiting])).toEqual([
      ["a", 1],
      ["mine", 1],
    ]);
  });
});

describe("a suspended tenant", () => {
  it("is refused by the groups endpoint and by queue settings changes (403), like any other tenant call", async () => {
    await api.system.updateTenant(ACME, { status: "suspended" }, api.clock.now());
    try {
      for (const [method, path, body] of [
        ["GET", "/v1/queues/shared/groups", undefined],
        ["PUT", "/v1/queues/shared", { groupConcurrency: 1, agingMs: 60_000 }],
      ] as const) {
        const res = await api.req(method, path, { token: acme, body });
        expect({ path, status: res.status, code: res.body.error?.code }).toEqual({ path, status: 403, code: "tenant_unavailable" });
      }
    } finally {
      await api.system.updateTenant(ACME, { status: "active" }, api.clock.now());
    }
    expect((await api.req("GET", "/v1/queues/shared/groups", { token: acme })).status).toBe(200);
  });
});
