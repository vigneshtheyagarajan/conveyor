import { randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Broker } from "../broker/broker.js";
import { isLoopbackHost, normalizeHostName } from "../core/config.js";
import type { Conveyor } from "../core/conveyor.js";
import { ConveyorError, ForbiddenError, LimitExceededError, RateLimitedError } from "../core/errors.js";
import { sqlState } from "../storage/postgres/db.js";
import type { TenantId } from "../core/tenant.js";
import type { Logger } from "../core/logger.js";
import { conveyorMetrics } from "../metrics/conveyor-metrics.js";
import type { MetricsRegistry } from "../metrics/registry.js";
import { Scheduler } from "../scheduler/scheduler.js";
import type { WebhookDispatcher } from "../webhooks/dispatcher.js";
import { Authenticator, isUsable } from "./auth.js";
import { CursorCodec } from "./cursor.js";
import { tenantRequestLimits } from "./request-limits.js";
import { EventStreams } from "./event-stream.js";
import { registerScheduleRoutes, registerTokenRoutes, registerWebhookRoutes } from "./handlers/admin.js";
import { registerTenantRoutes } from "./handlers/tenants.js";
import { quotaDefaults } from "../core/config.js";
import { registerFlowRoutes } from "./handlers/flows.js";
import { registerBatchRoutes } from "./handlers/batches.js";
import { registerBulkRoutes, registerJobRoutes } from "./handlers/jobs.js";
import { registerQueueRoutes } from "./handlers/queues.js";
import { registerGroupRoutes } from "./handlers/groups.js";
import { registerWorkerRoutes } from "./handlers/workers.js";
import { Router, tenantOf, type HandlerResult, type RequestContext, type TenantServices } from "./router.js";

const STATUS_BY_CODE: Record<string, number> = {
  validation_error: 400,
  unauthorized: 401,
  forbidden: 403,
  // A suspended tenant (or one gone while a request was under way): its token is refused.
  tenant_unavailable: 403,
  not_found: 404,
  conflict: 409,
  lease_lost: 409,
  queue_paused: 423,
  // A tenant's quota (the body names it, with its limit).
  quota_exceeded: 429,
  // A limit on one caller: a rate (with Retry-After), or a count (the body names it).
  limit_exceeded: 429,
  // A per-tenant request rate of this process (job log reads and appends), with Retry-After.
  rate_limited: 429,
  unavailable: 503,
};

/** A client's x-request-id is used (and echoed) only if it looks like an id: anything else gets a new one. */
const REQUEST_ID = /^[A-Za-z0-9._:-]{1,128}$/;

/** Methods whose body is read; a Content-Type other than JSON is refused on them. */
const BODY_METHODS = new Set(["POST", "PUT", "PATCH"]);

/** Host names every server answers to (no DNS rebinding can produce them for another site). */
const LOOPBACK_NAMES = ["localhost", "127.0.0.1", "::1"];

const WILDCARD_HOSTS = new Set(["0.0.0.0", "::", "[::]", ""]);

export interface ApiServerOptions {
  conveyor: Conveyor;
  broker: Broker;
  scheduler: Scheduler;
  webhooks: WebhookDispatcher;
  metrics?: MetricsRegistry;
  maxBodyBytes?: number;
  /** The event streams of GET /v1/events (made here if not given). */
  streams?: EventStreams;
}

export class ApiServer {
  readonly router = new Router();
  readonly streams: EventStreams;
  private server?: Server;
  /** Requests being handled, so that close() can let them finish. */
  private inflight = new Set<Promise<void>>();
  private auth: Authenticator;
  private logger: Logger;
  private maxBodyBytes: number;
  /** Host names allowed in Host (and Origin); undefined: any. */
  private allowedHosts: Set<string> | undefined;
  private readonly cursors: CursorCodec;
  /** Each tenant's services, made on its first request. */
  private readonly tenants = new Map<TenantId, TenantServices>();
  private readonly tenantMetrics = new Map<TenantId, MetricsRegistry>();

  constructor(private opts: ApiServerOptions) {
    const { conveyor } = opts;
    this.logger = conveyor.logger.child({ component: "api" });
    this.auth = new Authenticator(conveyor.system, { disabled: conveyor.config.insecureDisableAuth, tenant: conveyor.tenant });
    this.maxBodyBytes = opts.maxBodyBytes ?? conveyor.config.maxPayloadBytes * 4;
    this.allowedHosts = this.hostsFor(conveyor.config.host);

    this.cursors = new CursorCodec(conveyor.config.cursorSecret);

    this.router.get("/health", async () => ({ body: { status: "ok", time: new Date().toISOString() } }));
    if (opts.metrics) {
      const metrics = opts.metrics;
      this.router.get(
        "/metrics",
        async (ctx) => {
          // A tenant's token sees its own tenant's metrics, never another's. The server's own tenant
          // gets the given registry (with the process-wide and log-wide gauges); any other tenant
          // one of its own, made on its first scrape, with only its own series.
          const t = tenantOf(ctx);
          const registry = t.id === conveyor.tenant ? metrics : this.metricsFor(t);
          return { text: await registry.render(), headers: { "content-type": "text/plain; version=0.0.4" } };
        },
        "metrics",
      );
    }
    registerJobRoutes(this.router);
    registerBulkRoutes(this.router);
    registerFlowRoutes(this.router);
    registerBatchRoutes(this.router);
    registerQueueRoutes(this.router);
    registerGroupRoutes(this.router);
    registerWorkerRoutes(this.router);
    registerScheduleRoutes(this.router);
    registerWebhookRoutes(this.router);
    registerTokenRoutes(this.router);
    registerTenantRoutes(this.router, conveyor.system, conveyor.clock, this.cursors, conveyor.config, quotaDefaults(conveyor.config), (events) => conveyor.publish(events));
    this.streams = opts.streams ?? new EventStreams(conveyor);
    // The tenant's event log as Server-Sent Events (src/api/event-stream.ts).
    this.router.get("/v1/events", (ctx) => this.streams.handle(ctx), "jobs:read");
  }

  /**
   * A tenant's services: its Conveyor (sharing this server's store, clock and events), a broker
   * (sharing this server's extra per-process rate limiter, if it has one), a scheduler, and its
   * view of the webhooks. Made once per tenant. The tenant comes from the request's token, and
   * from nowhere else.
   */
  private servicesFor(id: TenantId): TenantServices {
    let t = this.tenants.get(id);
    if (!t) {
      const { conveyor, broker, scheduler, webhooks } = this.opts;
      const own = id === conveyor.tenant;
      const c = own ? conveyor : conveyor.sibling(id);
      t = {
        id,
        conveyor: c,
        broker: own ? broker : new Broker(c, { rateLimiter: broker.rateLimiter, leaseMs: broker.leaseMs }),
        scheduler: own ? scheduler : new Scheduler(c),
        webhooks: webhooks.forTenant(c),
        cursors: this.cursors,
        limits: tenantRequestLimits(conveyor.config, conveyor.clock),
      };
      this.tenants.set(id, t);
    }
    return t;
  }

  /** A tenant's metrics registry (a tenant other than the server's own): only its own series. */
  private metricsFor(t: TenantServices): MetricsRegistry {
    let m = this.tenantMetrics.get(t.id);
    if (!m) this.tenantMetrics.set(t.id, (m = conveyorMetrics(t.conveyor, { global: false })));
    return m;
  }

  /** The Host allowlist for a server listening on `host` (see ConveyorConfig.allowedHosts). */
  private hostsFor(host: string): Set<string> | undefined {
    const configured = this.opts.conveyor.config.allowedHosts;
    if (configured.includes("*")) return undefined;
    const names = configured.length > 0 ? configured : [...LOOPBACK_NAMES, ...(WILDCARD_HOSTS.has(host.trim()) ? [] : [host])];
    return new Set(names.map(normalizeHostName));
  }

  /** Handle one request. Exposed for tests that don't want a socket. */
  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const given = req.headers["x-request-id"];
    const requestId = typeof given === "string" && REQUEST_ID.test(given) ? given : randomUUID();
    const started = Date.now();
    const method = (req.method ?? "GET").toUpperCase();
    let path = "(unparsed)";
    let status = 500;
    try {
      const target = parseTarget(req.url ?? "");
      if (!target) {
        status = 400;
        return this.send(res, 400, { error: { code: "bad_request", message: "malformed request path" } }, requestId);
      }
      path = target.path;
      const matched = this.router.match(method, target.path);
      // Health checks (load balancers, Kubernetes probes) address the server by IP; /health tells nothing.
      if (target.path !== "/health") {
        const refusal = this.checkHostAndOrigin(req);
        if (refusal) {
          status = refusal.status;
          return this.send(res, refusal.status, { error: { code: refusal.code, message: refusal.message } }, requestId);
        }
      }
      if (!matched) {
        status = 404;
        return this.send(res, 404, { error: { code: "not_found", message: "route not found" } }, requestId);
      }
      if ("allowed" in matched) {
        status = 405;
        res.setHeader("allow", matched.allowed.join(", "));
        return this.send(res, 405, { error: { code: "method_not_allowed", message: "method not allowed" } }, requestId);
      }
      const { route, params } = matched;
      const principal = await this.auth.authenticate(req.headers.authorization, route.scope, this.opts.conveyor.clock.now());
      const body = BODY_METHODS.has(method) ? await this.readJson(req) : undefined;
      const tenant = principal?.kind === "tenant" ? this.servicesFor(principal.tenantId) : undefined;
      const ctx: RequestContext = { req, res, method, path: target.path, params, query: target.query, body, principal, tenant, requestId };
      const result: HandlerResult = (await route.handler(ctx)) ?? {};
      status = result.status ?? (result.body === undefined && result.text === undefined ? 204 : 200);
      for (const [k, v] of Object.entries(result.headers ?? {})) res.setHeader(k, v);
      if (result.text !== undefined) {
        res.writeHead(status, { "x-request-id": requestId });
        res.end(result.text);
        return;
      }
      this.send(res, status, result.body, requestId);
    } catch (err) {
      if (err instanceof ConveyorError) {
        status = STATUS_BY_CODE[err.code] ?? 400;
        if (err instanceof LimitExceededError && err.retryAfterMs !== undefined) res.setHeader("retry-after", String(Math.max(1, Math.ceil(err.retryAfterMs / 1000))));
        if (err instanceof RateLimitedError) res.setHeader("retry-after", String(Math.max(1, Math.ceil(err.retryAfterMs / 1000))));
        this.send(res, status, { error: { code: err.code, message: err.message, ...err.details() } }, requestId);
      } else if (err instanceof BodyError) {
        status = err.status;
        // The rest of an oversized upload is discarded; don't reuse the connection for it.
        if (status === 413) res.setHeader("connection", "close");
        this.send(res, status, { error: { code: err.code, message: err.message } }, requestId);
      } else if (sqlState(err) === "57014" && /statement timeout/.test(String((err as Error).message))) {
        // PostgreSQL's statement_timeout: the one bound on how many rows a filter may read to find
        // its matches (docs/tags.md, "Abuse and limits"). The caller can narrow the filter.
        status = 503;
        this.logger.warn("a statement ran past the statement timeout", { requestId, path });
        this.send(
          res,
          503,
          {
            error: {
              code: "query_timeout",
              message: `the database stopped the query after ${this.opts.conveyor.config.databaseStatementTimeoutMs} ms (CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS); narrow the filter (a queue, a state, or the rarest tag first)`,
            },
          },
          requestId,
        );
      } else {
        status = 500;
        this.logger.error("unhandled error", { err, requestId, path });
        this.send(res, 500, { error: { code: "internal", message: "internal server error" } }, requestId);
      }
    } finally {
      this.logger.debug("request", { method, path, status, ms: Date.now() - started, requestId });
    }
  }

  /**
   * Host must name this server (DNS rebinding: a page on another site whose name now resolves to
   * this address sends its own name). A browser request from another origin is refused too
   * (CSRF): browsers always send Origin on those, and this API serves no pages of its own, so a
   * legitimate request has no Origin or one naming this server.
   */
  private checkHostAndOrigin(req: IncomingMessage): { status: number; code: string; message: string } | undefined {
    if (!this.allowedHosts) return undefined;
    const host = hostName(req.headers.host);
    if (host === undefined || !this.allowedHosts.has(host)) {
      return {
        status: 421,
        code: "misdirected_request",
        message: `host ${JSON.stringify(req.headers.host ?? "")} is not served here; add it to CONVEYOR_ALLOWED_HOSTS if it should be`,
      };
    }
    const origin = req.headers.origin;
    if (origin !== undefined) {
      let originHost: string | undefined;
      try {
        originHost = origin === "null" ? undefined : normalizeHostName(new URL(origin).hostname);
      } catch {
        originHost = undefined;
      }
      if (originHost === undefined || !this.allowedHosts.has(originHost)) {
        return { status: 403, code: "forbidden", message: "cross-origin requests are not allowed" };
      }
    }
    return undefined;
  }

  private send(res: ServerResponse, status: number, body: unknown, requestId: string): void {
    if (res.headersSent) return;
    if (status === 204 || body === undefined) {
      res.writeHead(status, { "x-request-id": requestId });
      res.end();
      return;
    }
    const data = JSON.stringify(body);
    res.writeHead(status, {
      "content-type": "application/json; charset=utf-8",
      "content-length": Buffer.byteLength(data),
      "x-request-id": requestId,
    });
    res.end(data);
  }

  /**
   * The JSON body of a POST, PUT or PATCH. A Content-Type that isn't application/json is refused
   * with 415 even when the body is empty: that is what an HTML form or a "simple" cross-site
   * fetch sends (text/plain, form encodings), and it must not be able to trigger anything. A
   * request with neither a body nor a Content-Type (curl -X POST) is accepted.
   */
  private readJson(req: IncomingMessage): Promise<unknown> {
    const type = req.headers["content-type"];
    if (type !== undefined && !isJson(type)) {
      req.resume();
      return Promise.reject(new BodyError(415, "content-type must be application/json"));
    }
    return new Promise((resolve, reject) => {
      const chunks: Buffer[] = [];
      let size = 0;
      let tooLarge = false;
      const refuse = () => {
        tooLarge = true;
        chunks.length = 0;
        // Keep reading (and discarding) the upload rather than destroying the socket, so the
        // client gets the 413 response instead of a connection reset. The request timeout bounds it.
        req.resume();
        reject(new BodyError(413, `body exceeds ${this.maxBodyBytes} bytes`));
      };
      if (Number(req.headers["content-length"]) > this.maxBodyBytes) refuse();
      req.on("data", (chunk: Buffer) => {
        if (tooLarge) return;
        size += chunk.length;
        if (size > this.maxBodyBytes) return refuse();
        chunks.push(chunk);
      });
      req.on("end", () => {
        if (tooLarge) return;
        if (size === 0) return resolve(undefined);
        if (type === undefined) return reject(new BodyError(415, "content-type must be application/json"));
        try {
          resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
        } catch {
          reject(new BodyError(400, "invalid JSON body"));
        }
      });
      req.on("error", reject);
    });
  }

  listen(port: number, host = "127.0.0.1"): Promise<AddressInfo> {
    const config = this.opts.conveyor.config;
    if (this.auth.disabled && !isLoopbackHost(host)) {
      return Promise.reject(new Error(`authentication is disabled (CONVEYOR_INSECURE_DISABLE_AUTH), so the API may only listen on a loopback address, not ${host}`));
    }
    this.allowedHosts = this.hostsFor(host);
    this.server = createServer(
      {
        headersTimeout: config.httpHeadersTimeoutMs,
        requestTimeout: config.httpRequestTimeoutMs,
        keepAliveTimeout: config.httpKeepAliveTimeoutMs,
        // How often the two timeouts above are checked (Node's default, 30 s, would let a slow
        // client hold a connection for up to that long past them).
        connectionsCheckingInterval: Math.min(1000, config.httpHeadersTimeoutMs),
        maxHeaderSize: 16 * 1024,
      },
      (req, res) => {
        const p = this.handle(req, res);
        this.inflight.add(p);
        void p.finally(() => this.inflight.delete(p));
      },
    );
    this.server.maxConnections = config.httpMaxConnections;
    this.server.maxHeadersCount = 100;
    // Idle sockets (no request in progress, or a request that stopped sending) are closed too.
    this.server.setTimeout(config.httpRequestTimeoutMs);
    return new Promise((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(port, host, () => {
        void this.warnAtStart();
        resolve(this.server!.address() as AddressInfo);
      });
    });
  }

  private async warnAtStart(): Promise<void> {
    if (this.auth.disabled) {
      this.logger.warn("API authentication is DISABLED (CONVEYOR_INSECURE_DISABLE_AUTH): for local development only");
      return;
    }
    try {
      const now = this.opts.conveyor.clock.now();
      const { conveyor } = this.opts;
      const usable = (await conveyor.store.listTokens()).some((t) => isUsable(t, now)) || (await conveyor.system.listSystemTokens()).some((t) => isUsable(t, now));
      if (!usable) {
        this.logger.warn("no usable API token", {
          hint: "every API request is refused until one exists; create one with: conveyor tokens create admin --scopes admin (a token of the default tenant) or conveyor tokens create ops --system (to manage tenants)",
        });
      }
    } catch {
      // Only a hint; the store may be closing.
    }
  }

  /**
   * Stop accepting connections, let the requests in progress finish (their handlers may be using
   * the store, which is closed next), then close what is left (idle keep-alive connections).
   */
  async close(): Promise<void> {
    const server = this.server;
    if (!server) return;
    this.server = undefined; // a second close() does nothing
    const closed = new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
    server.closeIdleConnections();
    // Event streams would never finish by themselves: end them (their clients reconnect).
    await this.streams.close();
    await Promise.allSettled([...this.inflight]);
    server.closeAllConnections();
    await closed;
  }
}

/**
 * The path and query of a request target, or undefined if the target isn't a plain absolute
 * path: "//x/v1/tokens" (which a URL parser reads as host "x", path "/v1/tokens"), an
 * absolute-form "http://host/path", "*", a backslash, or a "." or ".." segment (raw or
 * percent-encoded). Such targets are refused rather than normalised, so every route has exactly
 * one spelling and nothing in front of the server (a proxy's path rules) can be bypassed by
 * another.
 */
export function parseTarget(target: string): { path: string; query: URLSearchParams } | undefined {
  if (!target.startsWith("/") || target.startsWith("//")) return undefined;
  const q = target.indexOf("?");
  const path = q === -1 ? target : target.slice(0, q);
  if (path.includes("//") || path.includes("\\") || /%5c/i.test(path)) return undefined;
  for (const segment of path.split("/")) {
    const decoded = segment.replace(/%2e/gi, ".");
    if (decoded === "." || decoded === "..") return undefined;
  }
  // Encoded slashes stay inside one segment (a path parameter), never a new segment.
  return { path, query: new URLSearchParams(q === -1 ? "" : target.slice(q + 1)) };
}

/** The host name of a Host header ("name:port", "[v6]:port"), normalised; undefined if malformed. */
function hostName(header: string | undefined): string | undefined {
  if (!header) return undefined;
  const m = /^(?:([A-Za-z0-9.-]+)|\[([0-9A-Fa-f:.]+)\])(?::\d{1,5})?$/.exec(header);
  if (!m) return undefined;
  return normalizeHostName(m[1] ?? m[2]!);
}

/** application/json, with or without parameters (charset). */
function isJson(contentType: string): boolean {
  return contentType.split(";")[0]!.trim().toLowerCase() === "application/json";
}

class BodyError extends Error {
  /** The error code clients see (unchanged from earlier releases for every status). */
  readonly code = "bad_request";
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}
