import type { IncomingMessage, ServerResponse } from "node:http";
import type { Broker } from "../broker/broker.js";
import type { Conveyor } from "../core/conveyor.js";
import { ValidationError } from "../core/errors.js";
import type { TenantId } from "../core/tenant.js";
import type { Scheduler } from "../scheduler/scheduler.js";
import type { TenantWebhooks } from "../webhooks/dispatcher.js";
import type { AuditActor } from "../core/types.js";
import type { Principal, RouteScope } from "./auth.js";
import type { CursorCodec } from "./cursor.js";
import type { TenantRequestLimits } from "./request-limits.js";

/**
 * What a request works with in its tenant (the token's). Every tenant route uses these and
 * nothing else, so it can't reach another tenant's rows.
 */
export interface TenantServices {
  id: TenantId;
  conveyor: Conveyor;
  broker: Broker;
  scheduler: Scheduler;
  webhooks: TenantWebhooks;
  cursors: CursorCodec;
  /** The tenant's request rates in this process (job log reads and appends). */
  limits: TenantRequestLimits;
}

export interface RequestContext {
  req: IncomingMessage;
  res: ServerResponse;
  method: string;
  path: string;
  params: Record<string, string>;
  query: URLSearchParams;
  body: unknown;
  /** Who is asking (undefined on a public route). */
  principal?: Principal;
  /** The token's tenant's services (tenant routes only). */
  tenant?: TenantServices;
  requestId: string;
}

/** Who made a request, for the audit log: its token's id (never the secret) and its request id. */
export function actorOf(ctx: RequestContext): AuditActor {
  const p = ctx.principal;
  if (!p) throw new Error(`no principal for ${ctx.method} ${ctx.path}`);
  return { kind: p.kind, tokenId: p.token?.id ?? null, requestId: ctx.requestId };
}

/** The tenant's services of a request to a tenant route (a server bug if there are none). */
export function tenantOf(ctx: RequestContext): TenantServices {
  if (!ctx.tenant) throw new Error(`no tenant for ${ctx.method} ${ctx.path}`);
  return ctx.tenant;
}

export interface HandlerResult {
  status?: number;
  body?: unknown;
  headers?: Record<string, string>;
  /** Raw text body (e.g. metrics). */
  text?: string;
}

export type RouteHandler = (ctx: RequestContext) => Promise<HandlerResult | void>;

export interface Route {
  method: string;
  pattern: string;
  regex: RegExp;
  keys: string[];
  handler: RouteHandler;
  /** A tenant token's scope, or "system" for a system token; undefined means public. */
  scope?: RouteScope;
}

export class Router {
  readonly routes: Route[] = [];

  add(method: string, pattern: string, handler: RouteHandler, scope?: RouteScope): this {
    const keys: string[] = [];
    const regex = new RegExp(
      "^" +
        pattern.replace(/\//g, "\\/").replace(/:(\w+)/g, (_, k: string) => {
          keys.push(k);
          return "([^/]+)";
        }) +
        "\\/?$",
    );
    this.routes.push({ method, pattern, regex, keys, handler, scope });
    return this;
  }

  get(p: string, h: RouteHandler, scope?: RouteScope) {
    return this.add("GET", p, h, scope);
  }
  post(p: string, h: RouteHandler, scope?: RouteScope) {
    return this.add("POST", p, h, scope);
  }
  put(p: string, h: RouteHandler, scope?: RouteScope) {
    return this.add("PUT", p, h, scope);
  }
  patch(p: string, h: RouteHandler, scope?: RouteScope) {
    return this.add("PATCH", p, h, scope);
  }
  delete(p: string, h: RouteHandler, scope?: RouteScope) {
    return this.add("DELETE", p, h, scope);
  }

  match(method: string, path: string): { route: Route; params: Record<string, string> } | { allowed: string[] } | undefined {
    const allowed: string[] = [];
    for (const route of this.routes) {
      const m = route.regex.exec(path);
      if (!m) continue;
      if (route.method !== method) {
        allowed.push(route.method);
        continue;
      }
      const params: Record<string, string> = {};
      route.keys.forEach((k, i) => (params[k] = decodeParam(m[i + 1]!)));
      return { route, params };
    }
    return allowed.length ? { allowed } : undefined;
  }
}

function decodeParam(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new ValidationError("malformed percent-encoding in URL path");
  }
}
