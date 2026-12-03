import { describe, expect, it } from "vitest";
import { Authenticator, createSystemToken, createToken, hashToken, hasScope, isUsable, rotateToken } from "../../src/api/auth.js";
import { ConflictError, ForbiddenError, NotFoundError, TenantUnavailableError, UnauthorizedError, ValidationError } from "../../src/core/errors.js";
import type { ApiToken, Scope, SystemToken } from "../../src/core/types.js";
import type { SystemStore, TenantStore } from "../../src/storage/store.js";
import { DEFAULT_TENANT, tenantId, type TenantStatus } from "../../src/core/tenant.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

/** Just the token methods of a Store, in memory. Tenants: default and acme are active, sleepy is suspended. */
function tokenStore(initial: ApiToken[] = [], system: SystemToken[] = []) {
  const tokens = [...initial];
  const systemTokens = [...system];
  const tenants = new Map<string, TenantStatus>([["default", "active"], ["acme", "active"], ["sleepy", "suspended"]]);
  const touched: [string, number][] = [];
  const store = {
    insertToken: async (t: ApiToken) => void tokens.push(t),
    findTokenByHash: async (hash: string) => tokens.find((t) => t.hash === hash),
    // The stores' one lookup: a tenant's token with its tenant's status, or a system token.
    findCredential: async (hash: string) => {
      const t = tokens.find((x) => x.hash === hash);
      if (t) return { kind: "tenant", token: t, tenantStatus: tenants.get(t.tenantId) ?? null };
      const st = systemTokens.find((x) => x.hash === hash);
      return st ? { kind: "system", token: st } : undefined;
    },
    insertSystemToken: async (t: SystemToken) => void systemTokens.push(t),
    touchSystemToken: async (id: string, now: number) => void touched.push([`system:${id}`, now]),
    listTokens: async () => [...tokens],
    touchToken: async (id: string, now: number) => void touched.push([id, now]),
    revokeToken: async (id: string, now: number) => {
      const t = tokens.find((x) => x.id === id && !x.revokedAt);
      if (t) t.revokedAt = now;
      return Boolean(t);
    },
    // The stores' rule (see Store.rotateToken), in memory.
    rotateToken: async (id: string, replacement: ApiToken, expiresAt: number, now: number) => {
      const t = tokens.find((x) => x.id === id && x.revokedAt === null && x.replacedBy === null && (x.expiresAt === null || x.expiresAt > now));
      if (!t) return false;
      t.replacedBy = replacement.id;
      t.expiresAt = t.expiresAt === null || t.expiresAt > expiresAt ? expiresAt : t.expiresAt;
      tokens.push(replacement);
      return true;
    },
  };
  // One object for both views: the default tenant's (token calls) and the system's (lookup by hash).
  const both = { ...store, tenantId: DEFAULT_TENANT, forTenant: () => both };
  return { store: both as unknown as TenantStore & SystemStore, tokens, systemTokens, touched };
}

function token(secret: string, scopes: Scope[], extra: Partial<ApiToken> = {}): ApiToken {
  return { tenantId: DEFAULT_TENANT, id: `id-${secret}`, name: secret, hash: hashToken(secret), scopes, createdAt: T, lastUsedAt: null, revokedAt: null, expiresAt: null, replacedBy: null, ...extra };
}

describe("hashToken", () => {
  it("is the hex SHA-256 of the secret", () => {
    expect(hashToken("abc")).toBe("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  });
});

describe("hasScope", () => {
  it("grants a scope the token has, and everything to admin", () => {
    expect(hasScope(token("a", ["jobs:read"]), "jobs:read")).toBe(true);
    expect(hasScope(token("a", ["jobs:read"]), "jobs:write")).toBe(false);
    expect(hasScope(token("a", ["jobs:write"]), "admin")).toBe(false);
    for (const s of ["jobs:read", "jobs:write", "workers", "metrics", "admin"] as Scope[]) {
      expect(hasScope(token("a", ["admin"]), s)).toBe(true);
    }
  });
});

describe("createToken", () => {
  it("stores only the hash and returns the secret once", async () => {
    const { store, tokens } = tokenStore();
    const { token: t, secret } = await createToken(store, "ops", ["jobs:read", "workers"], T);
    expect(secret).toMatch(/^cvy_/);
    expect(tokens).toEqual([t]);
    expect(t).toMatchObject({ name: "ops", hash: hashToken(secret), scopes: ["jobs:read", "workers"], createdAt: T, lastUsedAt: null, revokedAt: null, expiresAt: null, replacedBy: null });
    expect(JSON.stringify(t)).not.toContain(secret);
  });

  it("validates name and scopes", async () => {
    const { store, tokens } = tokenStore();
    await expect(createToken(store, "", ["admin"])).rejects.toThrow(ValidationError);
    await expect(createToken(store, "x", [])).rejects.toThrow("at least one scope is required");
    await expect(createToken(store, "x", ["root" as Scope])).rejects.toThrow("unknown scope root");
    expect(tokens).toEqual([]);
  });

  it("sets an optional expiry, which must be in the future", async () => {
    const { store, tokens } = tokenStore();
    const { token: t } = await createToken(store, "ci", ["jobs:read"], T, { expiresAt: T + 60_000 });
    expect(t.expiresAt).toBe(T + 60_000);
    await expect(createToken(store, "x", ["admin"], T, { expiresAt: T })).rejects.toThrow("expiresAt must be in the future");
    await expect(createToken(store, "x", ["admin"], T, { expiresAt: Number.NaN })).rejects.toThrow("expiresAt must be a valid time");
    expect(tokens).toHaveLength(1);
  });
});

describe("isUsable", () => {
  it("is false once revoked, and from the expiry on", () => {
    expect(isUsable(token("a", ["admin"]), T)).toBe(true);
    expect(isUsable(token("a", ["admin"], { revokedAt: T - 1 }), T)).toBe(false);
    expect(isUsable(token("a", ["admin"], { expiresAt: T + 1 }), T)).toBe(true);
    expect(isUsable(token("a", ["admin"], { expiresAt: T }), T)).toBe(false);
  });
});

describe("rotateToken", () => {
  it("creates a token with the same name and scopes, and the old one stops working at once by default", async () => {
    const { store, tokens } = tokenStore([token("old", ["jobs:read", "workers"])]);
    const rotated = await rotateToken(store, "id-old", T);
    expect(rotated.token).toMatchObject({ name: "old", scopes: ["jobs:read", "workers"], expiresAt: null, replacedBy: null });
    expect(rotated.previous).toMatchObject({ id: "id-old", replacedBy: rotated.token.id, expiresAt: T });
    const auth = new Authenticator(store);
    await expect(auth.authenticate("Bearer old", "jobs:read", T)).rejects.toThrow(UnauthorizedError);
    await expect(auth.authenticate(`Bearer ${rotated.secret}`, "jobs:read", T)).resolves.toMatchObject({ token: { id: rotated.token.id } });
    expect(tokens).toHaveLength(2);
  });

  it("keeps the old token working for the grace period, then refuses it", async () => {
    const { store } = tokenStore([token("old", ["admin"])]);
    await rotateToken(store, "id-old", T, { graceSeconds: 60 });
    const auth = new Authenticator(store);
    await expect(auth.authenticate("Bearer old", "admin", T + 59_999)).resolves.toMatchObject({ token: { id: "id-old" } });
    await expect(auth.authenticate("Bearer old", "admin", T + 60_000)).rejects.toThrow(UnauthorizedError);
  });

  it("gives the new token the old one's lifetime, counted from now, unless told otherwise", async () => {
    const { store } = tokenStore([token("old", ["admin"], { createdAt: T - 1000, expiresAt: T + 9000 })]);
    expect((await rotateToken(store, "id-old", T)).token.expiresAt).toBe(T + 10_000);
    const other = tokenStore([token("b", ["admin"], { expiresAt: T + 9000 })]);
    expect((await rotateToken(other.store, "id-b", T, { expiresAt: null })).token.expiresAt).toBeNull();
  });

  it("never extends the old token's life", async () => {
    const { store } = tokenStore([token("old", ["admin"], { expiresAt: T + 1000 })]);
    expect((await rotateToken(store, "id-old", T, { graceSeconds: 3600 })).previous.expiresAt).toBe(T + 1000);
  });

  it("refuses unknown, revoked, expired and already rotated tokens", async () => {
    const { store } = tokenStore([token("gone", ["admin"], { revokedAt: T - 1 }), token("late", ["admin"], { expiresAt: T }), token("ok", ["admin"])]);
    await expect(rotateToken(store, "nope", T)).rejects.toThrow(NotFoundError);
    await expect(rotateToken(store, "id-gone", T)).rejects.toThrow(ConflictError);
    await expect(rotateToken(store, "id-late", T)).rejects.toThrow(ConflictError);
    await rotateToken(store, "id-ok", T, { graceSeconds: 60 });
    await expect(rotateToken(store, "id-ok", T)).rejects.toThrow(ConflictError);
    await expect(rotateToken(store, "id-ok", T, { graceSeconds: -1 })).rejects.toThrow(ValidationError);
  });
});

describe("Authenticator", () => {
  it("lets public routes through without looking at the header", async () => {
    const { store } = tokenStore();
    await expect(new Authenticator(store).authenticate(undefined, undefined, T)).resolves.toBeUndefined();
  });

  it("requires a token even when none exists", async () => {
    const { store } = tokenStore();
    await expect(new Authenticator(store).authenticate(undefined, "admin", T)).rejects.toThrow(UnauthorizedError);
  });

  it("lets everything through only with the explicit development opt-in", async () => {
    const { store } = tokenStore([token("a", ["jobs:read"])]);
    const auth = new Authenticator(store, { disabled: true });
    expect(auth.disabled).toBe(true);
    await expect(auth.authenticate(undefined, "admin", T)).resolves.toEqual({ kind: "tenant", tenantId: DEFAULT_TENANT, token: null });
    await expect(auth.authenticate(undefined, "system", T)).resolves.toEqual({ kind: "system", token: null });
  });

  it.each([
    ["no header", undefined],
    ["a non-Bearer scheme", "Basic abc"],
    ["an empty bearer token", "Bearer "],
    ["a blank bearer token", "Bearer    "],
    ["an unknown secret", "Bearer cvy_nope"],
  ])("rejects %s with 401", async (_label, header) => {
    const { store } = tokenStore([token("good", ["admin"])]);
    await expect(new Authenticator(store).authenticate(header, "jobs:read", T)).rejects.toThrow(UnauthorizedError);
  });

  it("a tenant's token works in its own tenant: the tenant comes from the token", async () => {
    const { store } = tokenStore([token("theirs", ["admin"], { tenantId: tenantId("acme") })]);
    await expect(new Authenticator(store).authenticate("Bearer theirs", "jobs:read", T)).resolves.toMatchObject({ kind: "tenant", tenantId: "acme", token: { id: "id-theirs" } });
  });

  it("refuses a suspended tenant's token with TenantUnavailableError (403), and one whose tenant is gone with 401", async () => {
    const { store } = tokenStore([token("zzz", ["admin"], { tenantId: tenantId("sleepy") }), token("orphan", ["admin"], { tenantId: tenantId("gone") })]);
    await expect(new Authenticator(store).authenticate("Bearer zzz", "jobs:read", T)).rejects.toThrow(new TenantUnavailableError("sleepy", "suspended"));
    await expect(new Authenticator(store).authenticate("Bearer orphan", "jobs:read", T)).rejects.toThrow(UnauthorizedError);
  });

  it("keeps system tokens and tenant tokens to their own routes", async () => {
    const sys = tokenStore([token("tenant-admin", ["admin"])]);
    const { token: systemToken, secret } = await createSystemToken(sys.store, "ops", T);
    expect(secret).toMatch(/^cvys_/);
    const auth = new Authenticator(sys.store);
    await expect(auth.authenticate(`Bearer ${secret}`, "system", T)).resolves.toEqual({ kind: "system", token: systemToken });
    for (const scope of ["jobs:read", "jobs:write", "workers", "metrics", "admin"] as Scope[]) {
      await expect(auth.authenticate(`Bearer ${secret}`, scope, T)).rejects.toThrow(ForbiddenError);
    }
    await expect(auth.authenticate("Bearer tenant-admin", "system", T)).rejects.toThrow(new ForbiddenError("this route needs a system token"));
    expect(sys.touched).toEqual([[`system:${systemToken.id}`, T]]);
  });

  it("refuses a revoked or expired system token with 401", async () => {
    const { store, systemTokens } = tokenStore();
    const { secret } = await createSystemToken(store, "ops", T, { expiresAt: T + 1000 });
    const auth = new Authenticator(store);
    await expect(auth.authenticate(`Bearer ${secret}`, "system", T + 1000)).rejects.toThrow(UnauthorizedError);
    systemTokens[0]!.expiresAt = null;
    systemTokens[0]!.revokedAt = T;
    await expect(auth.authenticate(`Bearer ${secret}`, "system", T)).rejects.toThrow(UnauthorizedError);
  });

  it("rejects a revoked token with 401", async () => {
    const { store } = tokenStore([token("old", ["admin"], { revokedAt: T - 1 })]);
    await expect(new Authenticator(store).authenticate("Bearer old", "jobs:read", T)).rejects.toThrow(UnauthorizedError);
  });

  it("rejects an expired token with 401 from its expiry on, and reads the token on every request", async () => {
    const t = token("ci", ["admin"], { expiresAt: T + 1000 });
    const { store } = tokenStore([t]);
    const auth = new Authenticator(store);
    await expect(auth.authenticate("Bearer ci", "admin", T + 999)).resolves.toEqual({ kind: "tenant", tenantId: DEFAULT_TENANT, token: t });
    await expect(auth.authenticate("Bearer ci", "admin", T + 1000)).rejects.toThrow(UnauthorizedError);
  });

  it("rejects a token without the scope with 403", async () => {
    const { store } = tokenStore([token("reader", ["jobs:read"])]);
    await expect(new Authenticator(store).authenticate("Bearer reader", "jobs:write", T)).rejects.toThrow(new ForbiddenError("token lacks scope jobs:write"));
  });

  it("returns the token for a valid secret, ignoring surrounding spaces", async () => {
    const t = token("good", ["jobs:write"]);
    const { store } = tokenStore([t]);
    await expect(new Authenticator(store).authenticate("Bearer  good ", "jobs:write", T)).resolves.toEqual({ kind: "tenant", tenantId: DEFAULT_TENANT, token: t });
  });

  it("records use at most once a minute", async () => {
    const { store, touched } = tokenStore([token("a", ["admin"]), token("b", ["admin"], { lastUsedAt: T - 30_000 }), token("c", ["admin"], { lastUsedAt: T - 60_001 })]);
    const auth = new Authenticator(store);
    for (const s of ["a", "b", "c"]) await auth.authenticate(`Bearer ${s}`, "admin", T);
    expect(touched).toEqual([
      ["id-a", T],
      ["id-c", T],
    ]);
  });

  // Regression (was KB-2): auth was only enforced while an unrevoked token existed, so revoking
  // the last token (say, after a leak) turned authentication off on the next restart.
  it("keeps requiring a token after every token has been revoked [was KB-2]", async () => {
    const { store } = tokenStore([token("leaked", ["admin"], { revokedAt: T })]);
    const auth = new Authenticator(store);
    await expect(auth.authenticate(undefined, "admin", T)).rejects.toThrow(UnauthorizedError);
    await expect(auth.authenticate("Bearer leaked", "admin", T)).rejects.toThrow(UnauthorizedError);
  });
});
