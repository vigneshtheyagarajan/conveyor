import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Scope } from "../../src/core/types.js";
import type { RouteScope } from "../../src/api/auth.js";
import { createToken } from "../../src/api/auth.js";
import { ApiServer } from "../../src/api/server.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

// Every route and the scope it needs, as documented in the README. "system": a system token.
const ROUTES: [method: string, pattern: string, scope: RouteScope | null][] = [
  ["GET", "/health", null],
  ["GET", "/metrics", "metrics"],
  ["POST", "/v1/jobs", "jobs:write"],
  ["POST", "/v1/jobs/bulk", "jobs:write"],
  ["GET", "/v1/jobs", "jobs:read"],
  ["GET", "/v1/jobs/:id", "jobs:read"],
  ["GET", "/v1/jobs/:id/events", "jobs:read"],
  ["GET", "/v1/jobs/:id/explain", "jobs:read"],
  ["GET", "/v1/jobs/:id/dependencies", "jobs:read"],
  ["GET", "/v1/jobs/:id/dependents", "jobs:read"],
  ["GET", "/v1/jobs/:id/logs", "jobs:read"],
  ["GET", "/v1/jobs/:id/logs/summary", "jobs:read"],
  ["GET", "/v1/events", "jobs:read"],
  ["POST", "/v1/flows", "jobs:write"],
  ["GET", "/v1/flows/:id", "jobs:read"],
  ["POST", "/v1/flows/:id/cancel", "jobs:write"],
  ["POST", "/v1/batches", "jobs:write"],
  ["GET", "/v1/batches", "jobs:read"],
  ["GET", "/v1/batches/:id", "jobs:read"],
  ["GET", "/v1/batches/:id/jobs", "jobs:read"],
  ["POST", "/v1/batches/:id/close", "jobs:write"],
  ["POST", "/v1/batches/:id/cancel", "jobs:write"],
  ["POST", "/v1/batches/:id/retry", "jobs:write"],
  ["POST", "/v1/jobs/:id/cancel", "jobs:write"],
  ["POST", "/v1/jobs/:id/retry", "jobs:write"],
  ["POST", "/v1/bulk/preview", "jobs:read"],
  ["POST", "/v1/bulk/cancel", "jobs:write"],
  ["POST", "/v1/bulk/retry", "jobs:write"],
  ["POST", "/v1/bulk/delete", "admin"],
  ["GET", "/v1/queues", "jobs:read"],
  ["GET", "/v1/queues/:name", "jobs:read"],
  ["GET", "/v1/queues/:name/groups", "jobs:read"],
  ["PUT", "/v1/queues/:name", "admin"],
  ["POST", "/v1/queues/:name/pause", "admin"],
  ["POST", "/v1/queues/:name/resume", "admin"],
  ["POST", "/v1/queues/:name/retry-dead", "jobs:write"],
  ["GET", "/v1/group-limits", "jobs:read"],
  ["GET", "/v1/queues/:name/group-limit", "jobs:read"],
  ["PUT", "/v1/queues/:name/group-limit", "admin"],
  ["DELETE", "/v1/queues/:name/group-limit", "admin"],
  ["GET", "/v1/queues/:name/held", "jobs:read"],
  ["GET", "/v1/queues/:name/breaker", "jobs:read"],
  ["PUT", "/v1/queues/:name/breaker", "admin"],
  ["DELETE", "/v1/queues/:name/breaker", "admin"],
  ["POST", "/v1/queues/:name/breaker/force-open", "admin"],
  ["POST", "/v1/queues/:name/breaker/reset", "admin"],
  ["GET", "/v1/queues/:name/hours", "jobs:read"],
  ["DELETE", "/v1/queues/:name/hours", "admin"],
  ["GET", "/v1/queues/:name/hours/preview", "jobs:read"],
  ["POST", "/v1/leases", "workers"],
  ["POST", "/v1/jobs/:id/heartbeat", "workers"],
  ["POST", "/v1/jobs/:id/progress", "workers"],
  ["POST", "/v1/jobs/:id/complete", "workers"],
  ["POST", "/v1/jobs/:id/fail", "workers"],
  ["POST", "/v1/jobs/:id/release", "workers"],
  ["POST", "/v1/workers", "workers"],
  ["POST", "/v1/workers/:id/heartbeat", "workers"],
  ["GET", "/v1/workers", "jobs:read"],
  ["GET", "/v1/workers/:id", "jobs:read"],
  ["POST", "/v1/workers/:id/drain", "admin"],
  ["POST", "/v1/workers/:id/resume", "admin"],
  ["GET", "/v1/unroutable-jobs", "jobs:read"],
  ["POST", "/v1/jobs/:id/logs", "workers"],
  ["GET", "/v1/schedules", "jobs:read"],
  ["POST", "/v1/schedules", "admin"],
  ["GET", "/v1/schedules/:id", "jobs:read"],
  ["PATCH", "/v1/schedules/:id", "admin"],
  ["DELETE", "/v1/schedules/:id", "admin"],
  ["POST", "/v1/schedules/:id/trigger", "jobs:write"],
  ["GET", "/v1/webhooks", "admin"],
  ["POST", "/v1/webhooks", "admin"],
  ["POST", "/v1/webhooks/:id/rotate-secret", "admin"],
  ["DELETE", "/v1/webhooks/:id", "admin"],
  ["GET", "/v1/webhooks/:id/deliveries", "admin"],
  ["POST", "/v1/webhooks/:id/deliveries/:deliveryId/redeliver", "admin"],
  ["GET", "/v1/tokens", "admin"],
  ["POST", "/v1/tokens", "admin"],
  ["POST", "/v1/tokens/:id/rotate", "admin"],
  ["DELETE", "/v1/tokens/:id", "admin"],
  ["GET", "/v1/tenants", "system"],
  ["POST", "/v1/tenants", "system"],
  ["GET", "/v1/tenants/:id", "system"],
  ["PATCH", "/v1/tenants/:id", "system"],
  ["POST", "/v1/tenants/:id/tokens", "system"],
  ["GET", "/v1/tenants/:id/usage", "system"],
  ["GET", "/v1/usage", "jobs:read"],
  ["GET", "/v1/audit", "admin|system"],
];

const SCOPED = ROUTES.filter((r): r is [string, string, Scope] => r[2] !== null && r[2] !== "system" && r[2] !== "admin|system");
const EITHER = ROUTES.filter((r) => r[2] === "admin|system");
const SYSTEM = ROUTES.filter((r) => r[2] === "system");
const TENANT_TOKENS = ["admin", "reader", "writer", "worker", "scraper"];
const concrete = (pattern: string) => pattern.replace(/:\w+/g, "nope");
/** A token that has some scope, but not this one (and not admin). */
const otherScope = (scope: Scope): string => (scope === "jobs:read" ? "writer" : "reader");

let api: Api;
beforeAll(async () => {
  api = await startApi({
    metrics: true,
    tokens: { admin: ["admin"], reader: ["jobs:read"], writer: ["jobs:write"], worker: ["workers"], scraper: ["metrics"], revoked: ["admin"] },
    systemTokens: ["ops"],
  });
  const revoked = (await api.store.listTokens()).find((t) => t.name === "revoked")!;
  await api.store.revokeToken(revoked.id, api.clock.now());
});
afterAll(async () => {
  await api.close();
});

describe("route table", () => {
  it("covers exactly the routes the server registers", () => {
    const registered = api.api.router.routes.map((r) => [r.method, r.pattern, r.scope ?? null]);
    expect(registered.sort()).toEqual([...ROUTES].sort());
  });
});

describe("public routes", () => {
  it.each(ROUTES.filter((r) => r[2] === null))("%s %s needs no token", async (method, pattern) => {
    expect((await api.req(method, concrete(pattern))).status).toBe(200);
  });
});

describe.each(SCOPED)("%s %s (%s)", (method, pattern, scope) => {
  const path = concrete(pattern);

  it("is 401 without a token", async () => {
    const res = await api.req(method, path);
    expect(res.status).toBe(401);
    expect(res.body).toEqual(errorBody("unauthorized", "missing or invalid API token"));
  });

  it("is 401 with an unknown, revoked or malformed token", async () => {
    expect((await api.req(method, path, { token: "cvy_not-a-real-token" })).status).toBe(401);
    expect((await api.req(method, path, { as: "revoked" })).status).toBe(401);
    expect((await api.req(method, path, { headers: { authorization: `Token ${api.secrets.admin}` } })).status).toBe(401);
  });

  if (scope !== "admin") {
    it("is 403 for a token without the scope", async () => {
      const res = await api.req(method, path, { as: otherScope(scope) });
      expect(res.status).toBe(403);
      expect(res.body).toEqual(errorBody("forbidden", `token lacks scope ${scope}`));
    });

    it("is allowed for a token with the scope", async () => {
      const as = { "jobs:read": "reader", "jobs:write": "writer", workers: "worker", metrics: "scraper" }[scope];
      expect([401, 403]).not.toContain((await api.req(method, path, { as, body: {} })).status);
    });
  } else {
    it("is 403 for every non-admin token", async () => {
      for (const as of ["reader", "writer", "worker", "scraper"]) {
        const res = await api.req(method, path, { as });
        expect(res.status).toBe(403);
        expect(res.body).toEqual(errorBody("forbidden", "token lacks scope admin"));
      }
    });
  }

  it("is allowed for an admin token", async () => {
    expect([401, 403]).not.toContain((await api.req(method, path, { as: "admin", body: {} })).status);
  });

  it("is 403 for a system token", async () => {
    const res = await api.req(method, path, { as: "ops", body: {} });
    expect(res.status).toBe(403);
    expect(res.body).toEqual(errorBody("forbidden", "a system token can only manage tenants; use a tenant's token"));
  });
});

describe.each(EITHER)("%s %s (a tenant's admin token or a system token)", (method, pattern) => {
  it("is 401 without a token, 403 for every non-admin tenant token, and allowed for an admin token or a system token", async () => {
    expect((await api.req(method, pattern)).status).toBe(401);
    for (const as of ["reader", "writer", "worker", "scraper"]) {
      const res = await api.req(method, pattern, { as });
      expect(res.body).toEqual(errorBody("forbidden", "token lacks scope admin"));
    }
    for (const as of ["admin", "ops"]) expect((await api.req(method, pattern, { as })).status).toBe(200);
  });
});

describe.each(SYSTEM)("%s %s (system token)", (method, pattern) => {
  const path = concrete(pattern);

  it("is 401 without a token, or with an unknown or revoked one", async () => {
    expect((await api.req(method, path)).status).toBe(401);
    expect((await api.req(method, path, { token: "cvys_not-a-real-token" })).status).toBe(401);
    expect((await api.req(method, path, { as: "revoked" })).status).toBe(401);
  });

  it("is 403 for every tenant token, admin included", async () => {
    for (const as of TENANT_TOKENS) {
      const res = await api.req(method, path, { as, body: {} });
      expect(res.status).toBe(403);
      expect(res.body).toEqual(errorBody("forbidden", "this route needs a system token"));
    }
  });

  it("is allowed for a system token", async () => {
    expect([401, 403]).not.toContain((await api.req(method, path, { as: "ops", body: {} })).status);
  });
});

describe("when no token exists yet", () => {
  // Authentication can't be off by accident: with no token at all, every route but /health is
  // refused. The first token comes from the CLI (`conveyor token-create`), which writes to the
  // database the server reads.
  it("every route but /health is refused", async () => {
    const bare = await startApi({ auth: "required", metrics: true });
    try {
      expect((await bare.req("GET", "/health")).status).toBe(200);
      for (const [method, pattern] of SCOPED) {
        expect((await bare.req(method, concrete(pattern), { body: {} })).status, `${method} ${pattern}`).toBe(401);
      }
    } finally {
      await bare.close();
    }
  });

  // Regression (was KB-24): "no tokens" was cached for 2 seconds, so right after the first token
  // was created, every endpoint still answered without one.
  it("requires the new token immediately after the first one is created [was KB-24]", async () => {
    const bare = await startApi({ auth: "required" });
    try {
      expect((await bare.req("GET", "/v1/tokens")).status).toBe(401);
      const { secret } = await createToken(bare.store, "first", ["admin"], bare.clock.now()); // what `conveyor token-create` does
      expect((await bare.req("GET", "/v1/tokens")).status).toBe(401);
      expect((await bare.req("GET", "/v1/tokens", { token: secret })).status).toBe(200);
    } finally {
      await bare.close();
    }
  });

  // Regression (was KB-2), end to end: revoke the only token, start a new server on the same
  // database (a restart), and nothing is open.
  it("stays closed after the last token is revoked and the server restarts [was KB-2]", async () => {
    const first = await startApi({ tokens: { ops: ["admin"] } });
    try {
      const [ops] = await first.store.listTokens();
      expect((await first.req("DELETE", `/v1/tokens/${ops!.id}`, { as: "ops" })).status).toBe(204);
      const restarted = new ApiServer({ conveyor: first.conveyor, broker: first.broker, scheduler: first.scheduler, webhooks: first.webhooks });
      const { port } = await restarted.listen(0);
      try {
        for (const [method, path] of [["GET", "/v1/jobs"], ["POST", "/v1/tokens"]] as const) {
          const res = await fetch(`http://127.0.0.1:${port}${path}`, { method, headers: { "content-type": "application/json" }, body: method === "POST" ? JSON.stringify({ name: "x", scopes: ["admin"] }) : undefined });
          expect(res.status, `${method} ${path}`).toBe(401);
        }
      } finally {
        await restarted.close();
      }
    } finally {
      await first.close();
    }
  });

  it("a token can't be created through the API without one", async () => {
    const bare = await startApi({ auth: "required" });
    try {
      expect((await bare.req("POST", "/v1/tokens", { body: { name: "first", scopes: ["admin"] } })).status).toBe(401);
      expect(await bare.store.listTokens()).toEqual([]);
    } finally {
      await bare.close();
    }
  });
});

describe("the development opt-in (insecureDisableAuth)", () => {
  it("lets requests through without a token on a loopback address", async () => {
    const open = await startApi({ auth: "disabled" });
    try {
      expect((await open.req("GET", "/v1/jobs")).status).toBe(200);
    } finally {
      await open.close();
    }
  });

  it("refuses to listen anywhere but loopback, even if the configuration check was bypassed", async () => {
    const open = await startApi({ auth: "disabled" });
    try {
      await expect(open.api.listen(0, "0.0.0.0")).rejects.toThrow("may only listen on a loopback address, not 0.0.0.0");
    } finally {
      await open.close();
    }
  });
});

describe("/metrics", () => {
  it("needs a token with the metrics scope (or admin)", async () => {
    expect((await api.req("GET", "/metrics")).status).toBe(401);
    expect((await api.req("GET", "/metrics", { as: "reader" })).status).toBe(403);
    const scraped = await api.req("GET", "/metrics", { as: "scraper" });
    expect(scraped.status).toBe(200);
    expect(scraped.text).toContain("conveyor_");
    expect((await api.req("GET", "/metrics", { as: "admin" })).status).toBe(200);
  });
});

describe("token expiry and rotation", () => {
  it("an expired token is refused on the next request", async () => {
    const t = await startApi({ tokens: { admin: ["admin"] } });
    try {
      const created = await t.req("POST", "/v1/tokens", { as: "admin", body: { name: "ci", scopes: ["jobs:read"], expiresAt: new Date(t.clock.now() + 60_000).toISOString() } });
      expect(created.status).toBe(201);
      expect(created.body.expiresAt).toBe(new Date(t.clock.now() + 60_000).toISOString());
      expect((await t.req("GET", "/v1/jobs", { token: created.body.secret })).status).toBe(200);
      t.clock.advance(59_999);
      expect((await t.req("GET", "/v1/jobs", { token: created.body.secret })).status).toBe(200);
      t.clock.advance(1);
      expect((await t.req("GET", "/v1/jobs", { token: created.body.secret })).status).toBe(401);
    } finally {
      await t.close();
    }
  });

  it("refuses an expiry in the past or an unparseable one", async () => {
    const t = await startApi({ tokens: { admin: ["admin"] } });
    try {
      for (const expiresAt of [new Date(t.clock.now() - 1).toISOString(), "soon", 5]) {
        expect((await t.req("POST", "/v1/tokens", { as: "admin", body: { name: "x", scopes: ["admin"], expiresAt } })).status).toBe(400);
      }
    } finally {
      await t.close();
    }
  });

  it("rotation gives a new secret with the same scopes; the old one works for the grace period only", async () => {
    const t = await startApi({ tokens: { admin: ["admin"], reader: ["jobs:read"] } });
    try {
      const reader = (await t.store.listTokens()).find((x) => x.name === "reader")!;
      const rotated = await t.req("POST", `/v1/tokens/${reader.id}/rotate`, { as: "admin", body: { graceSeconds: 30 } });
      expect(rotated.status).toBe(201);
      expect(rotated.body).toMatchObject({ name: "reader", scopes: ["jobs:read"], secret: expect.stringMatching(/^cvy_/) });
      expect(rotated.body.previous).toMatchObject({ id: reader.id, replacedBy: rotated.body.id, expiresAt: new Date(t.clock.now() + 30_000).toISOString() });
      expect((await t.req("GET", "/v1/jobs", { token: rotated.body.secret })).status).toBe(200);
      expect((await t.req("GET", "/v1/jobs", { as: "reader" })).status).toBe(200);
      t.clock.advance(30_000);
      expect((await t.req("GET", "/v1/jobs", { as: "reader" })).status).toBe(401);
      expect((await t.req("GET", "/v1/jobs", { token: rotated.body.secret })).status).toBe(200);
      // A token is rotated once: a second rotation of the old one is a conflict.
      expect((await t.req("POST", `/v1/tokens/${reader.id}/rotate`, { as: "admin" })).status).toBe(409);
      expect((await t.req("POST", "/v1/tokens/nope/rotate", { as: "admin" })).status).toBe(404);
    } finally {
      await t.close();
    }
  });
});

describe("token use", () => {
  it("records when a token was last used", async () => {
    const fresh = await startApi({ tokens: { worker: ["workers"] } });
    try {
      expect((await fresh.store.listTokens())[0]!.lastUsedAt).toBeNull();
      await fresh.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w" } });
      expect((await fresh.store.listTokens())[0]!.lastUsedAt).toEqual(expect.any(Number));
    } finally {
      await fresh.close();
    }
  });
});
