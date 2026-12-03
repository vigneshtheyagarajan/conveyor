import { createHash, randomUUID } from "node:crypto";
import type { SystemStore, TenantStore } from "../storage/store.js";
import { DEFAULT_TENANT, type TenantId } from "../core/tenant.js";
import { LIBRARY_ACTOR, type ApiToken, type AuditActor, type Scope, type SystemToken } from "../core/types.js";
import { ALL_SCOPES } from "../core/types.js";
import { MAX_RUN_AT } from "../core/conveyor.js";
import { ConflictError, ForbiddenError, NotFoundError, TenantUnavailableError, UnauthorizedError, ValidationError } from "../core/errors.js";
import { apiTokenSecret } from "../util/ids.js";

export function hashToken(secret: string): string {
  return createHash("sha256").update(secret).digest("hex");
}

/** How long a rotated token keeps working next to its replacement, at most (7 days). */
export const MAX_TOKEN_GRACE_SEC = 7 * 24 * 60 * 60;

export interface TokenOptions {
  /** When the token stops working (ms since the epoch); it must be in the future. Null or absent: never. */
  expiresAt?: number | null;
  /** Who is making the change, for the audit log (default: code using the library). */
  actor?: AuditActor;
}

function checkExpiry(expiresAt: number | null | undefined, now: number): number | null {
  if (expiresAt === undefined || expiresAt === null) return null;
  if (!Number.isSafeInteger(expiresAt) || expiresAt > MAX_RUN_AT) throw new ValidationError("expiresAt must be a valid time");
  if (expiresAt <= now) throw new ValidationError("expiresAt must be in the future");
  return expiresAt;
}

function newToken(tenantId: TenantId, name: string, scopes: Scope[], now: number, expiresAt: number | null): { token: ApiToken; secret: string } {
  if (!name) throw new ValidationError("token name is required");
  if (scopes.length === 0) throw new ValidationError("at least one scope is required");
  for (const s of scopes) {
    if (!ALL_SCOPES.includes(s)) throw new ValidationError(`unknown scope ${s}`);
  }
  const secret = apiTokenSecret();
  const token: ApiToken = {
    tenantId,
    id: randomUUID(),
    name,
    hash: hashToken(secret),
    scopes: [...new Set(scopes)],
    createdAt: now,
    lastUsedAt: null,
    revokedAt: null,
    expiresAt,
    replacedBy: null,
  };
  return { token, secret };
}

/** Create a token in `store`'s tenant. */
export async function createToken(
  store: TenantStore,
  name: string,
  scopes: Scope[],
  now = Date.now(),
  options: TokenOptions = {},
): Promise<{ token: ApiToken; secret: string }> {
  const created = newToken(store.tenantId, name, scopes, now, checkExpiry(options.expiresAt, now));
  await store.insertToken(created.token, { actor: options.actor ?? LIBRARY_ACTOR, action: "token.create", targetId: created.token.id, at: now });
  return created;
}

/** Revoke a tenant's token (NotFoundError if it has none by that id, or it is already revoked). */
export async function revokeToken(store: TenantStore, id: string, now = Date.now(), actor: AuditActor = LIBRARY_ACTOR): Promise<void> {
  if (!(await store.revokeToken(id, now, { actor, action: "token.revoke", targetId: id, at: now }))) throw new NotFoundError(`token ${id} not found`);
}

export interface RotateOptions {
  /** How long the old token keeps working, in seconds (default 0: it stops at once). */
  graceSeconds?: number;
  /**
   * When the new token expires. Default: if the old token had an expiry, the same lifetime
   * counted from now; otherwise never. Null: never.
   */
  expiresAt?: number | null;
  actor?: AuditActor;
}

/**
 * Replace a token with a new one (same name and scopes, new secret). The old token stops working
 * after the grace period (at once by default) and records which token replaced it. Throws a
 * NotFoundError for an unknown token and a ConflictError for one that is revoked, expired or
 * already rotated (so two rotations at once give one new token, not two).
 */
export async function rotateToken(store: TenantStore, id: string, now = Date.now(), options: RotateOptions = {}): Promise<{ token: ApiToken; secret: string; previous: ApiToken }> {
  const grace = options.graceSeconds ?? 0;
  if (!Number.isInteger(grace) || grace < 0 || grace > MAX_TOKEN_GRACE_SEC) throw new ValidationError(`graceSeconds must be an integer from 0 to ${MAX_TOKEN_GRACE_SEC}`);
  const old = (await store.listTokens()).find((t) => t.id === id);
  if (!old) throw new NotFoundError(`token ${id} not found`);
  const expiresAt =
    options.expiresAt !== undefined ? checkExpiry(options.expiresAt, now) : old.expiresAt === null ? null : now + Math.max(1, old.expiresAt - old.createdAt);
  const created = newToken(store.tenantId, old.name, old.scopes, now, expiresAt);
  if (!(await store.rotateToken(id, created.token, now + grace * 1000, now, { actor: options.actor ?? LIBRARY_ACTOR, action: "token.rotate", targetId: id, at: now }))) {
    throw new ConflictError(`token ${id} can't be rotated: it is revoked, expired or already rotated`);
  }
  const previous = (await store.listTokens()).find((t) => t.id === id)!;
  return { ...created, previous };
}

export function hasScope(token: ApiToken, scope: Scope): boolean {
  return token.scopes.includes("admin") || token.scopes.includes(scope);
}

/** Whether a token can be used at `now`: not revoked and not expired. */
export function isUsable(token: { revokedAt: number | null; expiresAt: number | null }, now: number): boolean {
  return token.revokedAt === null && (token.expiresAt === null || now < token.expiresAt);
}

/**
 * Create a system-admin token (see SystemToken). Only the CLI calls this: no API route creates
 * one. Its secret starts with "cvys_" (a tenant token's with "cvy_"), so a leaked one is easy to
 * tell apart; the prefix grants nothing, the hash is looked up in both tables.
 */
export async function createSystemToken(
  store: SystemStore,
  name: string,
  now = Date.now(),
  options: TokenOptions = {},
): Promise<{ token: SystemToken; secret: string }> {
  if (!name) throw new ValidationError("token name is required");
  const secret = "cvys_" + apiTokenSecret().slice("cvy_".length);
  const token: SystemToken = {
    id: randomUUID(),
    name,
    hash: hashToken(secret),
    createdAt: now,
    lastUsedAt: null,
    revokedAt: null,
    expiresAt: checkExpiry(options.expiresAt, now),
  };
  await store.insertSystemToken(token);
  return { token, secret };
}

const TOUCH_INTERVAL_MS = 60_000;

/**
 * What a route needs: a tenant token's scope, a system token ("system"), or either a tenant's
 * admin token or a system token ("admin|system"). Undefined: public.
 */
export type RouteScope = Scope | "system" | "admin|system";

/**
 * Who a request is. A tenant token's requests work in its tenant, and only there: the tenant
 * comes from the token and nothing else (no header, no parameter). A system token's requests
 * can only reach the system routes (tenants). `token` is null with authentication disabled.
 */
export type Principal = { kind: "tenant"; tenantId: TenantId; token: ApiToken | null } | { kind: "system"; token: SystemToken | null };

export interface AuthenticatorOptions {
  /**
   * DEVELOPMENT ONLY (config.insecureDisableAuth): let every request through. Authentication is
   * otherwise always required, whether or not any token exists.
   */
  disabled?: boolean;
  /** With authentication disabled: the tenant requests work in. Default: the default tenant. */
  tenant?: TenantId;
}

export class Authenticator {
  private readonly tenant: TenantId;

  constructor(
    private store: SystemStore,
    private options: AuthenticatorOptions = {},
  ) {
    this.tenant = options.tenant ?? DEFAULT_TENANT;
  }

  get disabled(): boolean {
    return this.options.disabled === true;
  }

  /**
   * Who a request is, checked against the route's scope. One lookup per request finds the
   * credential and, for a tenant token, its tenant's status, so a revocation, an expiry or a
   * suspension applies from the next request on.
   *
   * 401: no token, an unknown, revoked or expired one, or a tenant token whose tenant no longer
   * exists. 403: a suspended tenant (TenantUnavailableError), a scope the token lacks, a system
   * token on a tenant's route, or a tenant token on a system route.
   */
  async authenticate(header: string | undefined, scope: RouteScope | undefined, now = Date.now()): Promise<Principal | undefined> {
    if (!scope) return undefined;
    if (this.disabled) return scope === "system" ? { kind: "system", token: null } : { kind: "tenant", tenantId: this.tenant, token: null };
    if (!header?.startsWith("Bearer ")) throw new UnauthorizedError();
    const secret = header.slice("Bearer ".length).trim();
    if (!secret) throw new UnauthorizedError();
    const found = await this.store.findCredential(hashToken(secret));
    if (!found || !isUsable(found.token, now)) throw new UnauthorizedError();
    const touch = !found.token.lastUsedAt || now - found.token.lastUsedAt > TOUCH_INTERVAL_MS;
    if (found.kind === "system") {
      if (scope !== "system" && scope !== "admin|system") throw new ForbiddenError("a system token can only manage tenants; use a tenant's token");
      if (touch) await this.store.touchSystemToken(found.token.id, now);
      return { kind: "system", token: found.token };
    }
    const token = found.token;
    // A token whose tenant is gone authenticates no one.
    if (found.tenantStatus === null) throw new UnauthorizedError();
    if (found.tenantStatus === "suspended") throw new TenantUnavailableError(token.tenantId, "suspended");
    if (scope === "system") throw new ForbiddenError("this route needs a system token");
    const needed: Scope = scope === "admin|system" ? "admin" : scope;
    if (!hasScope(token, needed)) throw new ForbiddenError(`token lacks scope ${needed}`);
    if (touch) await this.store.forTenant(token.tenantId).touchToken(token.id, now);
    return { kind: "tenant", tenantId: token.tenantId, token };
  }
}
