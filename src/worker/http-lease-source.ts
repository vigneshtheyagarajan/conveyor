// A Worker's jobs from a Conveyor server over HTTP (the lease routes of src/api/handlers/workers.ts):
//
//   const worker = new Worker(new HttpLeaseSource({ url: "http://127.0.0.1:7420", token }), { queues, handlers });
//
// The same loop, heartbeats, timeouts, shutdown and handler context as an in-process worker. A
// handler's ctx.log goes through the same JobLogWriter (batches, memory bounds, dropped counts),
// whose writes are POST /v1/jobs/:id/logs. The token needs the `workers` scope, and `jobs:read` too
// for handlers that read their dependencies (ctx.dependencies(), ctx.dependency()).
//
// Errors come back as the server's: 409 lease_lost is a LeaseLostError (the run is abandoned, as
// in process), 404 a NotFoundError, 400 a ValidationError, 429 a RateLimitedError (log appends are
// tried again after the server's Retry-After, at most twice), and any other answer a ConveyorError
// with the server's code, or an HttpStatusError when the body isn't the API's.
import type { Lease } from "../broker/broker.js";
import { errorMessage } from "../broker/broker.js";
import type { DependencyResult } from "../core/dependencies.js";
import { ConveyorError, LeaseLostError, NotFoundError, RateLimitedError, UnrecoverableError, ValidationError } from "../core/errors.js";
import { DEFAULT_CONFIG } from "../core/config.js";
import { jobLogCaps, type JobLogAppendResult, type JobLogCaps, type JobLogInput } from "../core/job-logs.js";
import { createLogger, type Logger } from "../core/logger.js";
import { DEFAULT_TENANT, type TenantId } from "../core/tenant.js";
import type { Job, JobState } from "../core/types.js";
import type { Json } from "../util/json.js";
import type { LeaseSource } from "./lease-source.js";

export interface HttpLeaseSourceOptions {
  /** The server's base URL, e.g. `http://127.0.0.1:7420`. */
  url: string;
  /** An API token of the tenant (scopes `workers`, and `jobs:read` for dependencies). */
  token?: string;
  /** The token's tenant, for the worker's status and its own log lines (jobs carry theirs from the lease). Default "default". */
  tenantId?: TenantId;
  logger?: Logger;
  /** How often a running job's lease is extended (ms). Default 10 000, a third of the server's default lease. */
  heartbeatMs?: number;
  /** How long one request may take (ms) before it fails. Default 30 000. */
  requestTimeoutMs?: number;
  /**
   * The most bytes (as log lines are counted) one log request carries. Default 256 KiB: a default
   * server takes bodies of 1 MiB (4 × CONVEYOR_MAX_PAYLOAD_BYTES), which leaves room for JSON's
   * quoting and escapes.
   */
  logBatchBytes?: number;
  /** The fetch to use (tests). Default the global one. */
  fetch?: typeof fetch;
}

/** An answer that isn't the API's JSON error body (a proxy's, say). */
export class HttpStatusError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "HttpStatusError";
  }
}

/** How many times a log append refused for the tenant's rate (429) is tried again, and the longest wait. */
const APPEND_RETRIES = 2;
const MAX_RETRY_WAIT_MS = 2000;

export class HttpLeaseSource implements LeaseSource {
  readonly tenantId: TenantId;
  readonly logger: Logger;
  readonly heartbeatMs: number;
  readonly logBatchBytes: number;
  private readonly base: string;
  private readonly fetch: typeof fetch;
  private readonly timeoutMs: number;

  constructor(private readonly opts: HttpLeaseSourceOptions) {
    this.base = opts.url.replace(/\/+$/, "");
    this.tenantId = opts.tenantId ?? DEFAULT_TENANT;
    this.logger = opts.logger ?? createLogger("info");
    this.heartbeatMs = opts.heartbeatMs ?? 10_000;
    this.timeoutMs = opts.requestTimeoutMs ?? 30_000;
    this.logBatchBytes = opts.logBatchBytes ?? 256 * 1024;
    this.fetch = opts.fetch ?? fetch;
  }

  async claim(queues: string[], workerId: string): Promise<Lease | undefined> {
    const res = await this.call<LeaseBody>("POST", "/v1/leases", { queues, workerId });
    if (res === undefined) return undefined;
    return { job: jobOf(res.job, res.tenantId as TenantId, res.leaseToken), token: res.leaseToken, expiresAt: Date.parse(res.leaseExpiresAt), jobLogCaps: res.jobLogCaps };
  }

  async heartbeat(jobId: string, token: string): Promise<number> {
    const res = await this.call<{ leaseExpiresAt: string }>("POST", `/v1/jobs/${enc(jobId)}/heartbeat`, { leaseToken: token }, jobId);
    return Date.parse(res!.leaseExpiresAt);
  }

  async progress(jobId: string, token: string, value: number): Promise<void> {
    await this.call("POST", `/v1/jobs/${enc(jobId)}/progress`, { leaseToken: token, progress: value }, jobId);
  }

  async complete(jobId: string, token: string, result: Json | null): Promise<unknown> {
    return this.call("POST", `/v1/jobs/${enc(jobId)}/complete`, { leaseToken: token, result }, jobId);
  }

  async fail(jobId: string, token: string, error: unknown): Promise<unknown> {
    return this.call("POST", `/v1/jobs/${enc(jobId)}/fail`, { leaseToken: token, error: errorMessage(error), unrecoverable: error instanceof UnrecoverableError }, jobId);
  }

  async release(jobId: string, token: string): Promise<void> {
    await this.call("POST", `/v1/jobs/${enc(jobId)}/release`, { leaseToken: token }, jobId);
  }

  async appendLogs(jobId: string, token: string, lines: JobLogInput[], droppedBefore: number): Promise<JobLogAppendResult> {
    const body = {
      leaseToken: token,
      lines: lines.map((l) => ({ level: l.level, message: l.message, ...(l.fields ? { fields: l.fields } : {}), at: new Date(l.at).toISOString() })),
      droppedBefore,
    };
    for (let attempt = 0; ; attempt++) {
      try {
        return (await this.call<JobLogAppendResult>("POST", `/v1/jobs/${enc(jobId)}/logs`, body, jobId))!;
      } catch (err) {
        // Refused for the tenant's rate: nothing was stored, so it can be sent again.
        if (!(err instanceof RateLimitedError) || attempt >= APPEND_RETRIES) throw err;
        await sleep(Math.min(err.retryAfterMs, MAX_RETRY_WAIT_MS));
      }
    }
  }

  /**
   * The caps the server sent with the lease (its tenant's own where set); the default settings'
   * if it sent none. Only the line cap matters here (messages are cut to it): the server decides
   * every line against its own caps.
   */
  async jobLogCaps(lease: Lease): Promise<JobLogCaps> {
    return lease.jobLogCaps ?? jobLogCaps(DEFAULT_CONFIG);
  }

  async dependencyResults(job: Job): Promise<DependencyResult[]> {
    const results: DependencyResult[] = [];
    for (let cursor: string | null = null; ; ) {
      const page: { items: DependencyResult[]; nextCursor: string | null } | undefined = await this.call(
        "GET",
        `/v1/jobs/${enc(job.id)}/dependencies?all=true&limit=500${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`,
      );
      results.push(...page!.items);
      if (!page!.nextCursor) return results;
      cursor = page!.nextCursor;
    }
  }

  now(): number {
    return Date.now();
  }

  /** One request: the body as JSON, the answer's JSON (undefined for 204), or its error thrown. */
  private async call<T>(method: "GET" | "POST", path: string, body?: unknown, jobId?: string): Promise<T | undefined> {
    const headers: Record<string, string> = {};
    if (this.opts.token) headers.authorization = `Bearer ${this.opts.token}`;
    if (body !== undefined) headers["content-type"] = "application/json";
    const res = await this.fetch(this.base + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (res.status === 204) return undefined;
    const text = await res.text();
    let parsed: unknown;
    try {
      parsed = text ? JSON.parse(text) : undefined;
    } catch {
      parsed = undefined;
    }
    if (res.ok) return parsed as T;
    throw errorOf(res.status, parsed, text, jobId);
  }
}

interface LeaseBody {
  job: JobView;
  tenantId: string;
  leaseToken: string;
  leaseExpiresAt: string;
  jobLogCaps?: JobLogCaps;
}

/** A job as the API shows it (src/api/serialize.ts, jobView). */
interface JobView {
  id: string;
  queue: string;
  name: string;
  state: JobState;
  payload: Json;
  priority: number;
  attempts: number;
  maxAttempts: number;
  progress: number;
  result: Json | null;
  lastError: string | null;
  uniqueKey: string | null;
  scheduleId: string | null;
  flowId: string | null;
  flowKey: string | null;
  terminatedBy: string | null;
  timeoutMs: number;
  runAt: string | null;
  createdAt: string | null;
  startedAt: string | null;
  finishedAt: string | null;
  workerId: string | null;
  leaseExpiresAt: string | null;
  traceparent: string | null;
  /** Only given for a job that has the field set (the API leaves the rest out). */
  expiresAt?: string | null;
  expireAfterMs?: number | null;
  concurrencyKey?: string | null;
  batchId?: string | null;
  tags?: string[];
}

const ms = (iso: string | null): number | null => (iso === null ? null : Date.parse(iso));

/** The Job a handler sees, from the lease's view of it. The view has no backoff (null here). */
function jobOf(v: JobView, tenantId: TenantId, leaseToken: string): Job {
  const createdAt = ms(v.createdAt) ?? 0;
  return {
    tenantId,
    id: v.id,
    queue: v.queue,
    name: v.name,
    payload: v.payload,
    state: v.state,
    priority: v.priority,
    attempts: v.attempts,
    maxAttempts: v.maxAttempts,
    backoff: null,
    timeoutMs: v.timeoutMs,
    runAt: ms(v.runAt) ?? createdAt,
    createdAt,
    updatedAt: ms(v.startedAt) ?? createdAt,
    startedAt: ms(v.startedAt),
    finishedAt: ms(v.finishedAt),
    workerId: v.workerId,
    leaseToken,
    leaseExpiresAt: ms(v.leaseExpiresAt),
    progress: v.progress,
    result: v.result,
    lastError: v.lastError,
    uniqueKey: v.uniqueKey,
    scheduleId: v.scheduleId,
    flowId: v.flowId,
    flowKey: v.flowKey,
    terminatedBy: v.terminatedBy,
    traceparent: v.traceparent,
    expiresAt: ms(v.expiresAt ?? null),
    expireAfterMs: v.expireAfterMs ?? null,
    concurrencyKey: v.concurrencyKey ?? null,
    batchId: v.batchId ?? null,
    tags: v.tags ?? [],
  };
}

/** The error an answer stands for: the API's own classes where the worker acts on them. */
function errorOf(status: number, body: unknown, text: string, jobId: string | undefined): Error {
  const e = (body as { error?: { code?: unknown; message?: unknown; retryAfterMs?: unknown; limit?: unknown; perSecond?: unknown } } | undefined)?.error;
  if (!e || typeof e.code !== "string") return new HttpStatusError(status, `HTTP ${status}: ${text.slice(0, 200)}`);
  const message = typeof e.message === "string" ? e.message : e.code;
  switch (e.code) {
    case "lease_lost":
      return new LeaseLostError(jobId ?? "?");
    case "not_found":
      return new NotFoundError(message);
    case "validation_error":
      return new ValidationError(message);
    case "rate_limited":
      return new RateLimitedError(String(e.limit ?? "?"), Number(e.perSecond ?? 0), Number(e.retryAfterMs ?? 1000));
    default:
      return new ConveyorError(e.code, message);
  }
}

const enc = encodeURIComponent;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
