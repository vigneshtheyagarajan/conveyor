import { wholeDelay, type Conveyor } from "../core/conveyor.js";
import { LeaseLostError, NotFoundError, UnrecoverableError, ValidationError } from "../core/errors.js";
import { MAX_TIMER_MS } from "../util/limits.js";
import type { Job } from "../core/types.js";
import type { ClaimParams, ClaimResult } from "../storage/store.js";
import type { RateLimiter } from "../ratelimit/limiter.js";
import { jobLogCaps, type JobLogAppendResult, type JobLogCaps, type JobLogInput } from "../core/job-logs.js";

/** How long the tenant's own job log caps are trusted before they are read again (ms). */
const LOG_CAPS_TTL_MS = 2000;
import { backoffDelay, DEFAULT_BACKOFF } from "../util/backoff.js";
import { leaseToken } from "../util/ids.js";
import type { Json } from "../util/json.js";
import { storedErrorText } from "../util/text.js";
import { checkJsonSize, claimQueues } from "../util/validate.js";

export interface Lease {
  job: Job;
  token: string;
  expiresAt: number;
  /** The caps the job's log lines are held to, when the lease came with them (over HTTP). */
  jobLogCaps?: JobLogCaps;
}

export interface FailOptions {
  /** Skip retries and move straight to dead. */
  unrecoverable?: boolean;
  /** Override the backoff delay for this retry. */
  retryInMs?: number;
}

export interface BrokerOptions {
  /**
   * @deprecated Queue rate limits are enforced by the store, across every process sharing the
   * database (docs/fairness.md). A limiter given here is applied as well, in this process only.
   */
  rateLimiter?: RateLimiter;
  leaseMs?: number;
  random?: () => number;
}

// Lease protocol between the store and workers
export class Broker {
  /** @deprecated An extra per-process limit, if one was given (see BrokerOptions.rateLimiter). */
  readonly rateLimiter: RateLimiter | undefined;
  readonly leaseMs: number;
  private random: () => number;
  private logCaps?: { caps: JobLogCaps; at: number };

  constructor(
    readonly conveyor: Conveyor,
    opts: BrokerOptions = {},
  ) {
    this.rateLimiter = opts.rateLimiter;
    this.leaseMs = opts.leaseMs ?? conveyor.config.leaseMs;
    if (!Number.isInteger(this.leaseMs) || this.leaseMs < 1 || this.leaseMs > MAX_TIMER_MS) {
      throw new Error(`leaseMs must be an integer from 1 to ${MAX_TIMER_MS}, got ${this.leaseMs}`);
    }
    this.random = opts.random ?? Math.random;
  }

  private get store() {
    return this.conveyor.store;
  }

  private get clock() {
    return this.conveyor.clock;
  }

  /**
   * Lease the next job from `queues` to a worker. Which job, and whether a queue is paused or
   * at its concurrency limit, is decided by the store in one atomic step, so this is safe with
   * any number of concurrent claims in this process and in other processes.
   *
   * Rate limits are part of that step too: the store takes a token from the bucket of the queue
   * that supplies the job, in the claim's own transaction, and leaves out queues that are out of
   * tokens, so they don't block the others. The buckets are in the database, shared by every
   * process (docs/fairness.md).
   */
  async claim(queues: string[], workerId: string): Promise<Lease | undefined> {
    checkWorkerId(workerId);
    const names = claimQueues(queues);
    const now = this.clock.now();
    const token = leaseToken();
    const expiresAt = now + this.leaseMs;
    const params: ClaimParams = { queues: names, workerId, leaseToken: token, leaseExpiresAt: expiresAt, now };
    const claimed = this.rateLimiter ? await this.claimWithLocalLimit(this.rateLimiter, params) : await this.store.claimNext(params);
    if (!claimed) return undefined;
    this.conveyor.publish(claimed.events);
    return { job: claimed.job, token, expiresAt };
  }

  /**
   * A claim with an extra per-process limit (deprecated; BrokerOptions.rateLimiter): a token is
   * reserved in each of its rate-limited queues before the claim, queues without one are left
   * out, and the tokens of queues that did not supply the job are given back.
   */
  private async claimWithLocalLimit(limiter: RateLimiter, params: ClaimParams): Promise<ClaimResult | undefined> {
    const reserved: string[] = [];
    const exclude: string[] = [];
    let claimed: ClaimResult | undefined;
    try {
      for (const name of params.queues) {
        // Take the token as soon as the settings are read, so parallel claims in this process
        // can't both count on the last one.
        if (await limiter.acquire(this.conveyor.tenant, await this.conveyor.queueSettings(name))) reserved.push(name);
        else exclude.push(name);
      }
      if (exclude.length === params.queues.length) return undefined;
      claimed = await this.store.claimNext({ ...params, exclude });
    } finally {
      for (const name of reserved) if (name !== claimed?.job.queue) await limiter.release(this.conveyor.tenant, name);
    }
    return claimed;
  }

  /**
   * Read the job and check the caller holds its lease. This gives a NotFoundError for an unknown
   * job and the job's current data, but it is not what protects the job: another process can
   * take the lease right after this read. Every write that follows is conditional on the lease
   * token, and `held()` turns a write that changed nothing into a LeaseLostError.
   */
  private async owned(jobId: string, token: string): Promise<Job> {
    const job = await this.store.getJob(jobId);
    if (!job) throw new NotFoundError(`job ${jobId} not found`);
    if (job.state !== "active" || job.leaseToken !== token) throw new LeaseLostError(jobId);
    return job;
  }

  private held(jobId: string, written: boolean): void {
    if (!written) throw new LeaseLostError(jobId);
  }

  /** Extend the lease. Returns the new expiry. */
  async heartbeat(jobId: string, token: string): Promise<number> {
    await this.owned(jobId, token);
    const now = this.clock.now();
    const expiresAt = now + this.leaseMs;
    this.held(jobId, await this.store.extendLease(jobId, token, expiresAt, now));
    return expiresAt;
  }

  async progress(jobId: string, token: string, progress: number): Promise<void> {
    if (typeof progress !== "number" || !Number.isFinite(progress)) {
      throw new ValidationError("progress must be a finite number");
    }
    const job = await this.owned(jobId, token);
    const clamped = Math.max(0, Math.min(1, progress));
    this.held(jobId, await this.store.updateProgress(jobId, token, clamped, this.clock.now()));
    this.conveyor.events.emit("job.progress", { ...job, progress: clamped }, clamped);
  }

  /**
   * Store log lines of the run holding the lease, under the configured caps (docs/job-logs.md);
   * `droppedBefore` lines the caller dropped itself are added to the attempt's dropped count.
   * Nothing is stored if the lease isn't held: a LeaseLostError, or a NotFoundError if the job
   * doesn't exist (in this tenant: another tenant's job is as missing), as complete() tells them
   * apart. Only an append that stored nothing reads the job, so the path every write takes is
   * one store call.
   */
  async appendLogs(jobId: string, token: string, lines: JobLogInput[], droppedBefore = 0): Promise<JobLogAppendResult> {
    const res = await this.store.appendJobLogs(jobId, token, lines, jobLogCaps(this.conveyor.config), droppedBefore);
    if (!res) throw await this.leaseError(jobId);
    return res;
  }

  /**
   * The job log caps this broker's tenant is held to: its own where it set them, the server's
   * otherwise. For a worker's writer, which cuts long messages to the line cap; the store still
   * decides every line against the tenant's row itself. Read at most every 2 s; if the read fails,
   * the server's settings.
   */
  async jobLogCaps(): Promise<JobLogCaps> {
    const server = jobLogCaps(this.conveyor.config);
    const now = Date.now();
    if (this.logCaps && now - this.logCaps.at < LOG_CAPS_TTL_MS) return this.logCaps.caps;
    try {
      const caps = await this.conveyor.jobLogCaps();
      this.logCaps = { caps, at: now };
      return caps;
    } catch {
      return server;
    }
  }

  /** A result larger than config.maxResultBytes is refused (ValidationError): the caller can fail the job instead. */
  async complete(jobId: string, token: string, result: Json | null = null): Promise<Job> {
    checkJsonSize(result, "result", this.conveyor.config.maxResultBytes);
    // No owned() read first: completeJob is conditional on the lease, and only a completion that
    // changed nothing reads the job, to tell a lost lease from an unknown job. One round trip less
    // on the path every job takes.
    const res = await this.store.completeJob(jobId, token, result, this.clock.now(), { metricsMaxQueues: this.conveyor.config.metricsMaxQueues });
    if (!res) throw await this.leaseError(jobId);
    this.conveyor.publish(res.events);
    return res.job;
  }

  async fail(jobId: string, token: string, error: unknown, opts: FailOptions = {}): Promise<Job> {
    // Rounded to a whole millisecond, like every delay.
    const retryInMs = opts.retryInMs === undefined ? undefined : wholeDelay(opts.retryInMs, "retryInMs");
    const job = await this.owned(jobId, token);
    const message = errorMessage(error);
    const now = this.clock.now();
    const unrecoverable = opts.unrecoverable || error instanceof UnrecoverableError;

    // `job` is only read to decide between retry and dead; the write below checks the lease
    // again, so nothing that happened in between is overwritten.
    if (unrecoverable || job.attempts >= job.maxAttempts) {
      // An unrecoverable failure is the job's own: its queue's circuit breaker doesn't count it.
      const res = await this.store.markDead(jobId, token, message, now, { unrecoverable, metricsMaxQueues: this.conveyor.config.metricsMaxQueues });
      if (!res) throw await this.leaseError(jobId);
      this.conveyor.publish(res.events);
      return res.job;
    }

    const delay = retryInMs ?? backoffDelay(job.backoff ?? DEFAULT_BACKOFF, job.attempts, this.random);
    const res = await this.store.scheduleRetry(jobId, token, message, now + delay, now, { metricsMaxQueues: this.conveyor.config.metricsMaxQueues });
    if (!res) throw await this.leaseError(jobId);
    this.conveyor.publish(res.events);
    return res.job;
  }

  /** Give a job back without counting it as a failure (e.g. on shutdown). */
  async release(jobId: string, token: string): Promise<void> {
    await this.owned(jobId, token);
    const res = await this.store.releaseLease(jobId, token, this.clock.now());
    if (!res) throw await this.leaseError(jobId);
    this.conveyor.publish(res.events);
  }

  /** Why a transition that needed the lease changed nothing (it was lost after `owned()` looked). */
  private async leaseError(jobId: string): Promise<Error> {
    return (await this.store.getJob(jobId)) ? new LeaseLostError(jobId) : new NotFoundError(`job ${jobId} not found`);
  }
}

/** Throws a ValidationError for a worker id no backend can store. */
export function checkWorkerId(workerId: string): void {
  if (typeof workerId !== "string") throw new ValidationError("workerId must be a string");
  // PostgreSQL can't store NUL in text, so no backend accepts it.
  if (workerId.includes("\0")) throw new ValidationError("workerId must not contain NUL characters");
}

/**
 * A string describing any thrown value, so every failure can be recorded. NUL characters are
 * replaced with U+FFFD and the text is cut to MAX_ERROR_BYTES (see storedErrorText), so the message
 * recorded is the message reported.
 */
export function errorMessage(error: unknown): string {
  return storedErrorText(describe(error));
}

function describe(error: unknown): string {
  if (error instanceof Error) return error.message || error.name;
  if (typeof error === "string") return error;
  if (typeof error === "function") return error.name ? `[function ${error.name}]` : "[function]";
  try {
    // undefined for undefined and symbols; throws for BigInt and circular values
    const json = JSON.stringify(error);
    if (json !== undefined) return json;
  } catch {
    // fall through
  }
  return String(error);
}
