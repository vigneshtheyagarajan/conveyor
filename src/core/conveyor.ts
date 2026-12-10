import { ConflictError, LimitExceededError, NotFoundError, QueuePausedError, QuotaExceededError, ValidationError } from "./errors.js";
import { TokenBucket } from "../ratelimit/token-bucket.js";
import { EventBus, type RecordedEvent } from "./events.js";
import { silentLogger, type Logger } from "./logger.js";
import { DEFAULT_CONFIG, quotaDefaults, validateConfig, type ConveyorConfig } from "./config.js";
import { MAX_TIMER_MS } from "../util/limits.js";
import { randomUUID } from "node:crypto";
import { dependencyResult, type DependencyResult } from "./dependencies.js";
import { flowStatus, MAX_DEPENDENCIES, planFlow, stateCounts } from "./flow.js";
import type {
  Batch,
  BatchCallback,
  BatchRequest,
  BatchState,
  DependencyEdge,
  DependencyInput,
  EnqueueRequest,
  FailurePolicy,
  Flow,
  FlowOutcome,
  FlowRequest,
  GroupLimit,
  HeldBack,
  Job,
  LinkedJob,
  JobFilter,
  GroupStatus,
  Page,
  QueueRetention,
  QueueSettings,
  ArchivedJob,
  ReplayFilter,
  ReplayOptions,
  ReplayResult,
  PurgeOptions,
  PurgeResult,
  ArchivePurgeOptions,
  RetentionUsage,
  QueueOpenState,
  QueueStats,
} from "./types.js";
import { BATCH_STATES, BULK_ACTIONS, DEFAULT_BULK_BATCH, DEFAULT_PREVIEW_SAMPLE, FAILURE_POLICIES, LIBRARY_ACTOR, PREVIEW_COUNT_CAP, UNFINISHED_STATES, WORKER_STATES, type AuditAction, type AuditActor, type AuditInput, type BreakerControl, type BreakerSettings, type BreakerView, type BulkAction, type BulkFilter, type BulkSkips, type NewWorker, type WorkerRecord } from "./types.js";
import { explainWait, type WaitExplanation } from "./explain.js";
import { breakerView } from "../storage/shared.js";
import { assertUpToDate } from "../storage/migrate.js";
import { MAX_HELD_COUNT, MAX_PAGE as MAX_HELD_GROUPS } from "../storage/shared.js";
import { auditedFilter, checkArchivedJob, keyCursor, keyCursorOf, MAX_PURGE, type RetentionKey } from "../storage/shared.js";
import type { BulkPreview, GroupLimitFilter, InsertOptions, JobTransition, QueuePatch, QueueRetentionPatch, ReplayBatch, SystemStore, TenantStore, WorkerFilter } from "../storage/store.js";
import { DEFAULT_TENANT, type QuotaDefaults, type TenantId } from "./tenant.js";
import { systemClock, type Clock } from "../util/clock.js";
import { jobId } from "../util/ids.js";
import { DEFAULT_BACKOFF } from "../util/backoff.js";
import { checkConcurrencyKey, checkJsonSize, int, jobTags, LABEL_PATTERN, LABEL_RULE, NAME_PATTERN, normalizeLabels, str, strArray } from "../util/validate.js";
import { canonicalFilter, checkBulkLimit, checkJobFilter, insertDeadline, isEmptyFilter } from "../storage/shared.js";
import { importedQueue, parseSettingsImport, settingsExport, type QueueSettingsExport, type QueueSettingsImportResult } from "./queue-settings-transfer.js";
import { normalizeTraceparent } from "../util/traceparent.js";
import { DEFAULT_PREVIEW_CHANGES, hoursAt, hoursChanges, MAX_PREVIEW_CHANGES, type HoursChange, type QueueHours } from "./hours.js";
import { effectiveJobLogCaps, jobLogCaps, prunedOf, type JobLogAttempt, type JobLogCaps, type JobLogPage, type JobLogPruned, type JobLogQuery, type JobLogSummary } from "./job-logs.js";
import { TERMINAL_STATES } from "./types.js";
import type { Json } from "../util/json.js";

/** What one call of Conveyor.bulk did. */
export interface BulkExecution {
  /** The call's id: the target of its audit entry. */
  id: string;
  action: BulkAction;
  /** Jobs matched and changed. */
  changed: number;
  /** Other jobs changed as their consequence (dependents cancelled or revived). */
  dependents: number;
  /** Jobs matched and left alone, by reason (see BulkSkipReason). */
  skipped: BulkSkips;
  /** Why the call stopped before its last candidate, if it did. */
  stoppedBy: "cap" | "quota" | null;
  /** More jobs may match: call again, with `cursor`. */
  more: boolean;
  /** Where the next call starts (undefined: from the newest job). */
  cursor: string | undefined;
}

export interface ConveyorOptions {
  /** The store (its SystemStore); this Conveyor works in `tenant`'s view of it. */
  store: SystemStore;
  /** The tenant this Conveyor enqueues, reads and changes jobs for (default: DEFAULT_TENANT). */
  tenant?: TenantId;
  config?: Partial<ConveyorConfig>;
  clock?: Clock;
  logger?: Logger;
  events?: EventBus;
}

const MAX_PRIORITY = 1000;
/** Longest job group (EnqueueOptions.group). */
export const MAX_GROUP_LENGTH = 128;

export { MAX_DEPENDENCIES, MAX_FLOW_JOBS } from "./flow.js";

/** How far explainJob counts the waiting jobs ahead of a job (more: "at least" this many). */
export const EXPLAIN_AHEAD_CAP = 1000;

/** Largest page of GET /v1/jobs/:id/dependencies. */
const MAX_DEPENDENCY_PAGE = 500;

/**
 * Latest run time a job can have: the last instant whose ISO-8601 form has a four-digit year
 * (the API renders times that way). Earliest is the Unix epoch.
 */
export const MAX_RUN_AT = Date.UTC(9999, 11, 31, 23, 59, 59, 999);

/** A queue's hours and whether it is open at `at` (Conveyor.queueHours). */
export interface QueueHoursView extends QueueOpenState {
  queue: string;
  hours: QueueHours | null;
  paused: boolean;
  /** The time the state was worked out for (the clock, when asked). */
  at: number;
}

/** The next openings and closings of a queue's hours (Conveyor.previewQueueHours). */
export interface QueueHoursPreview {
  queue: string;
  timezone: string | null;
  /** Whether the queue is paused now: the preview is of its hours only. */
  paused: boolean;
  from: number;
  /** Whether its hours have it open at `from`. */
  open: boolean;
  /** Each opening or closing, at `at` (ms) and as ISO 8601 (`iso`). */
  changes: (HoursChange & { iso: string })[];
}

/** Whether a queue with these settings is open at `now`: paused first, then its hours (as a claim decides). */
function openState(settings: QueueSettings, now: number): QueueOpenState {
  if (settings.paused) return { open: false, closedBy: "paused", opensAt: null, closesAt: null };
  const state = hoursAt(settings.hours, now);
  return state.open ? { open: true, closedBy: null, opensAt: null, closesAt: state.closesAt } : { open: false, closedBy: state.reason, opensAt: state.opensAt, closesAt: null };
}

/**
 * Longest delay accepted anywhere a delay is given (delayMs, retryInMs, backoff settings):
 * 100 years. That keeps every computed run time far inside MAX_RUN_AT, and a longer delay is
 * almost certainly a unit mistake.
 */
export const MAX_DELAY_MS = 100 * 365.25 * 24 * 60 * 60 * 1000;

/**
 * Longest `timeoutMs`: the longest a timer can wait (2^31 - 1 ms, about 24.8 days). A longer
 * timer would fire at once (was KB-29).
 */
export const MAX_TIMEOUT_MS = MAX_TIMER_MS;

const RUN_AT_RANGE = `between ${new Date(0).toISOString()} and ${new Date(MAX_RUN_AT).toISOString()}`;

/**
 * A delay in ms, rounded to a whole millisecond (every backend stores whole milliseconds).
 * Throws a ValidationError unless `value` is a finite, non-negative number that rounds to at most
 * MAX_DELAY_MS.
 */
export function wholeDelay(value: unknown, name: string): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw new ValidationError(`${name} must be a non-negative number`);
  }
  const ms = wholeMs(value);
  if (ms > MAX_DELAY_MS) throw new ValidationError(`${name} must be at most ${MAX_DELAY_MS} (100 years)`);
  return ms;
}

/** Round to a whole millisecond (Math.round, so .5 goes up), never giving -0. */
function wholeMs(value: number): number {
  return Math.round(value) || 0;
}

// Producer-side API
export class Conveyor {
  /** The whole store: migrations and the sweeps across tenants. */
  readonly system: SystemStore;
  /** The tenant this Conveyor works for. */
  readonly tenant: TenantId;
  /** That tenant's view of the store: everything this Conveyor reads and writes goes through it. */
  readonly store: TenantStore;
  readonly config: ConveyorConfig;
  readonly clock: Clock;
  readonly logger: Logger;
  /** Shared by every tenant's Conveyor (see forTenant); events carry the job's tenantId. */
  readonly events: EventBus;
  /** One Conveyor per tenant, shared by all of them. */
  private siblings: Map<TenantId, Conveyor>;
  /** This tenant's bulk calls in the last minute (see takeBulkCall); made at the first one. */
  private bulkCalls?: TokenBucket;

  constructor(opts: ConveyorOptions) {
    this.system = opts.store;
    this.tenant = opts.tenant ?? DEFAULT_TENANT;
    this.store = this.system.forTenant(this.tenant);
    this.config = { ...DEFAULT_CONFIG, ...opts.config };
    validateConfig(this.config);
    this.clock = opts.clock ?? systemClock;
    this.logger = opts.logger ?? silentLogger;
    this.events = opts.events ?? new EventBus();
    this.siblings = new Map([[this.tenant, this]]);
  }

  /**
   * The Conveyor of another tenant, sharing this one's store, configuration, clock, logger and
   * event bus. Refuses (TenantUnavailableError) a tenant that doesn't exist or is suspended. Its
   * store view checks again on every call (cached, see storage/tenant-gate.ts), so a tenant
   * suspended later stops working too.
   */
  async forTenant(tenant: TenantId): Promise<Conveyor> {
    await this.system.assertTenant(tenant);
    return this.sibling(tenant);
  }

  /**
   * forTenant() without the up-front check, for the work done across tenants (maintenance, the
   * scheduler, webhooks), which acts on each row a sweep returned as the row's own tenant. (Its
   * store view still refuses a tenant that isn't active.)
   */
  sibling(tenant: TenantId): Conveyor {
    let c = this.siblings.get(tenant);
    if (!c) {
      c = new Conveyor({ store: this.system, tenant, config: this.config, clock: this.clock, logger: this.logger, events: this.events });
      c.siblings = this.siblings;
      this.siblings.set(tenant, c);
    }
    return c;
  }

  /**
   * Prepare the store: migrate it (the default), or with `autoMigrate: false` only check that it
   * is up to date, refusing to start if it is behind. A database newer than this code, or one
   * whose applied migrations were edited, is refused either way.
   */
  async init(): Promise<void> {
    if (this.config.autoMigrate) await this.system.migrate();
    else assertUpToDate(await this.system.migrationStatus());
  }

  /**
   * Enqueue one job. With `batchId`, it joins that batch (addToBatch): NotFoundError if there is no
   * such batch (or it is another tenant's), ConflictError once it is closed.
   */
  async enqueue(req: EnqueueRequest): Promise<Job> {
    if (req.batchId !== undefined) {
      const { batchId, ...job } = req;
      if (typeof batchId !== "string" || batchId.length === 0) throw new ValidationError("batchId must be a non-empty string");
      return (await this.addToBatch(batchId, [job])).jobs[0]!;
    }
    const [job] = await this.enqueueMany([req]);
    return job!;
  }

  /**
   * Enqueue several jobs atomically: if any request is invalid or the insert fails, no job is
   * stored. Unique keys are de-duplicated within the batch as well as against existing jobs.
   */
  async enqueueBulk(reqs: EnqueueRequest[]): Promise<Job[]> {
    if (reqs.length > 1000) throw new ValidationError("at most 1000 jobs per bulk request");
    return this.enqueueMany(reqs);
  }

  /**
   * Enqueue a manual run of a schedule (Scheduler.trigger): the job and schedule.fired are
   * recorded in one transaction.
   */
  async enqueueScheduleRun(req: EnqueueRequest & { scheduleId: string }): Promise<Job> {
    const [job] = await this.enqueueMany([req], { firedSchedule: req.scheduleId });
    return job!;
  }

  private async enqueueMany(reqs: EnqueueRequest[], options: InsertOptions = {}): Promise<Job[]> {
    const checked = reqs.map((r) => this.validate(r));
    const deps = checked.map((c) => c.deps);
    const now = this.clock.now();
    const queues = new Map<string, QueueSettings>();
    const jobs: Job[] = [];
    const edges: DependencyEdge[] = [];
    for (const [i, { req }] of checked.entries()) {
      let queue = queues.get(req.queue);
      if (!queue) queues.set(req.queue, (queue = await this.queueSettings(req.queue)));
      const job = this.newJob(req, queue, now, deps[i]!.length > 0);
      for (const d of deps[i]!) edges.push({ childId: job.id, parentId: d.jobId, onFailure: d.onFailure });
      jobs.push(job);
    }
    // The store checks unique keys in the same transaction as the insert: a job whose key an
    // unfinished job already holds (or one earlier in this batch) is not inserted, and that
    // job is returned in its place. Dependencies are checked and settled in the same
    // transaction: a job whose dependencies have all finished already comes back unblocked.
    const { jobs: stored, settled, events } = await this.store.insertJobs(
      jobs,
      jobs.map((job) => ({ jobId: job.id, type: "enqueued", data: { state: job.state }, at: now })),
      edges,
      { ...options, defaults: this.quotaDefaults() },
    );
    this.publish(events);
    const latest = new Map(settled.map((t) => [t.job.id, t.job]));
    return stored.map((job) => latest.get(job.id) ?? job);
  }

  /**
   * Validate a request and build the job it would create, without storing it. For callers that
   * store the job themselves as part of a larger atomic step (the scheduler), and then publish
   * the events the store recorded.
   */
  async buildJob(request: EnqueueRequest): Promise<Job> {
    const { req, deps } = this.validate(request);
    if (deps.length > 0) throw new ValidationError("this job can't have dependencies");
    return this.newJob(req, await this.queueSettings(req.queue), this.clock.now(), false);
  }

  private newJob(req: EnqueueRequest, queue: QueueSettings, now: number, blocked: boolean): Job {
    const runAt = req.runAt ?? now + (req.delayMs ?? 0);
    // An absolute deadline at or before the job may first run (or already past) would only ever expire it.
    if (req.expiresAt !== undefined && (req.expiresAt <= now || req.expiresAt <= runAt)) {
      throw new ValidationError("expiresAt must be later than now and than the job's run time");
    }
    // Relative: the job's own (0: none, whatever the queue says), else the queue's default (0:
    // none), copied onto the job so that changing the default later leaves it as it is. An
    // absolute deadline of its own replaces both.
    const expireAfterMs = req.expiresAt !== undefined ? null : (req.expireAfterMs ?? queue.defaultExpireAfterMs) || null;
    const state = blocked ? "blocked" : runAt > now ? "delayed" : "waiting";
    // The deadline it starts with is the store's rule (insertDeadline): from when it becomes
    // runnable; none yet while blocked (set when its last dependency settles).
    const expiresAt = insertDeadline({ state, runAt, createdAt: now, expiresAt: req.expiresAt ?? null, expireAfterMs });
    return {
      tenantId: this.tenant,
      id: jobId(now),
      queue: req.queue,
      name: req.name,
      payload: req.payload ?? null,
      state,
      priority: req.priority ?? 0,
      attempts: 0,
      maxAttempts: req.maxAttempts ?? queue.defaultMaxAttempts,
      backoff: req.backoff ?? DEFAULT_BACKOFF,
      timeoutMs: req.timeoutMs ?? 0,
      runAt,
      expiresAt,
      expireAfterMs,
      createdAt: now,
      updatedAt: now,
      startedAt: null,
      finishedAt: null,
      workerId: null,
      leaseToken: null,
      leaseExpiresAt: null,
      progress: 0,
      result: null,
      lastError: null,
      uniqueKey: req.uniqueKey ?? null,
      concurrencyKey: req.concurrencyKey ?? null,
      scheduleId: req.scheduleId ?? null,
      flowId: null,
      flowKey: null,
      terminatedBy: null,
      // Kept only if valid: an invalid traceparent is ignored, not an error.
      traceparent: normalizeTraceparent(req.traceparent),
      // Absent, not empty, for a job without a group: such a job is exactly what it was before groups.
      ...(req.group ? { group: req.group } : {}),
      batchId: null,
      // Only when there are some: a job without labels is the same as before labels existed.
      ...(req.requiredLabels !== undefined && req.requiredLabels.length > 0 ? { requiredLabels: req.requiredLabels } : {}),
      // Checked and without repeats (validate()).
      tags: req.tags ?? [],
    };
  }

  /**
   * Create a batch. With `jobs` (at most batchMaxJobs), they are created with it in one
   * transaction, and the batch is closed at once (running) unless `open` is set. Without jobs it
   * is created open: add jobs with addToBatch, then closeBatch. Either everything is stored or,
   * if any request is invalid, nothing is. Batch jobs can't have a uniqueKey (a job whose key is
   * held would not be created, and the batch would finish without it).
   */
  async createBatch(req: BatchRequest, actor: AuditActor = LIBRARY_ACTOR): Promise<{ batch: Batch; jobs: Job[] }> {
    if (typeof req !== "object" || req === null) throw new ValidationError("a batch request must be an object");
    const name = req.name === undefined ? "" : checkBatchName(req.name);
    const metadata = req.metadata ?? null;
    checkJsonSize(metadata, "metadata", this.config.maxPayloadBytes);
    if (req.jobs !== undefined && !Array.isArray(req.jobs)) throw new ValidationError("jobs must be an array");
    const reqs = req.jobs ?? [];
    if (req.open !== undefined && typeof req.open !== "boolean") throw new ValidationError("open must be true or false");
    const open = req.open ?? reqs.length === 0;
    if (!open && reqs.length === 0) throw new ValidationError("a batch created closed needs jobs (create it open to add them later)");
    const callback = await this.batchCallback(req.callback);
    const now = this.clock.now();
    const id = jobId(now);
    const { jobs, events, edges } = await this.batchJobs(id, reqs, now);
    const res = await this.store.createBatch({
      id,
      name,
      metadata,
      open,
      callback,
      createdAt: now,
      jobs,
      events,
      dependencies: edges,
      quotaDefaults: quotaDefaults(this.config),
      audit: { actor, action: "batch.create", targetId: id, at: now },
    });
    this.publish(res.events);
    this.logger.debug("batch created", { batchId: id, jobs: jobs.length, open });
    return { batch: res.batch, jobs: res.jobs };
  }

  /**
   * Add jobs (at least one, at most batchMaxJobs) to an open batch, in one transaction. A
   * ConflictError once the batch is closed: of an add and a close at the same moment, whichever
   * commits first wins, and a close that wins counts every job added before it.
   */
  async addToBatch(batchId: string, reqs: EnqueueRequest[]): Promise<{ batch: Batch; jobs: Job[] }> {
    if (!Array.isArray(reqs) || reqs.length === 0) throw new ValidationError("jobs must be a non-empty array");
    const now = this.clock.now();
    const { jobs, events, edges } = await this.batchJobs(batchId, reqs, now);
    const res = await this.store.addBatchJobs(batchId, jobs, events, edges, { quotaDefaults: quotaDefaults(this.config) });
    this.publish(res.events);
    return { batch: res.batch, jobs: res.jobs };
  }

  /**
   * Close an open batch: no more jobs can be added, and it finishes once every job has. A batch
   * whose jobs have all finished already (or an empty one) finishes at once. NotFoundError for no
   * such batch, ConflictError for one that is already closed.
   */
  async closeBatch(batchId: string, actor: AuditActor = LIBRARY_ACTOR): Promise<Batch> {
    const now = this.clock.now();
    const res = await this.store.closeBatch(batchId, now, { actor, action: "batch.close", targetId: batchId, at: now });
    if (!res) throw new ConflictError(`batch ${batchId} is already closed (${(await this.getBatch(batchId)).state})`);
    this.publish(res.events);
    return res.batch;
  }

  /**
   * A batch request's callback as it is stored: its queue and name checked, its data a JSON object
   * (without batchId or outcome, which the finish adds) within maxPayloadBytes, its attempts and
   * backoff those of its queue now.
   */
  private async batchCallback(raw: BatchRequest["callback"]): Promise<BatchCallback | null> {
    if (raw === undefined || raw === null) return null;
    if (typeof raw !== "object" || Array.isArray(raw)) throw new ValidationError("callback must be an object with queue, name and data");
    if (typeof raw.queue !== "string" || !NAME_PATTERN.test(raw.queue)) throw new ValidationError("callback: invalid queue name");
    if (typeof raw.name !== "string" || !NAME_PATTERN.test(raw.name)) throw new ValidationError("callback: invalid job name");
    const data = raw.data ?? {};
    if (typeof data !== "object" || data === null || Array.isArray(data)) throw new ValidationError("callback: data must be a JSON object");
    for (const key of ["batchId", "outcome"]) if (key in data) throw new ValidationError(`callback: data can't have the key ${key} (the finish adds it)`);
    checkJsonSize(data, "callback data", this.config.maxPayloadBytes);
    const queue = await this.queueSettings(raw.queue);
    return { queue: raw.queue, name: raw.name, data, maxAttempts: queue.defaultMaxAttempts, backoff: DEFAULT_BACKOFF };
  }

  /**
   * Cancel a batch as a whole, in one transaction: every unfinished job of it is cancelled (a
   * running one's worker finds out at its next heartbeat, as with cancel), the batch is closed and
   * finishes as cancelled (batch.cancelled, and its callback job). NotFoundError for no such batch;
   * refused, changing nothing, for a batch that has finished (ConflictError), with more than
   * batchOperationMaxJobs unfinished jobs (ValidationError), or with a job that refuses (a
   * ConflictError naming it).
   */
  async cancelBatch(batchId: string, actor: AuditActor = LIBRARY_ACTOR): Promise<Batch> {
    const now = this.clock.now();
    const res = await this.store.cancelBatch(batchId, now, { limit: this.config.batchOperationMaxJobs, audit: { actor, action: "batch.cancel", targetId: batchId, at: now } });
    if (!res) throw new NotFoundError(`batch ${batchId} not found`);
    this.publish(res.events);
    return res.batch;
  }

  /**
   * Retry a batch as a whole, in one transaction: each dead or cancelled job of it is retried as
   * retry() does, with one batch.retried event; a finished batch runs again, and finishes again
   * later with a new event. NotFoundError for no such batch; refused, changing nothing, if it has no
   * dead or cancelled job (ConflictError), more than batchOperationMaxJobs of them
   * (ValidationError), or one that can't be retried (a ConflictError naming it).
   */
  async retryBatch(batchId: string, actor: AuditActor = LIBRARY_ACTOR): Promise<Batch> {
    const now = this.clock.now();
    const res = await this.store.retryBatch(batchId, now, { limit: this.config.batchOperationMaxJobs, audit: { actor, action: "batch.retry", targetId: batchId, at: now } });
    if (!res) throw new NotFoundError(`batch ${batchId} not found`);
    this.publish(res.events);
    return res.batch;
  }

  /** A batch with its counts: one row, however many jobs it has. */
  async getBatch(batchId: string): Promise<Batch> {
    const batch = await this.store.getBatch(batchId);
    if (!batch) throw new NotFoundError(`batch ${batchId} not found`);
    return batch;
  }

  /** Batches newest first; only those in `state` if given (ValidationError for an unknown one). */
  async listBatches(page: { cursor?: string; limit?: number; state?: BatchState } = {}): Promise<Page<Batch>> {
    if (page.state !== undefined && !BATCH_STATES.includes(page.state)) throw new ValidationError(`unknown batch state ${page.state} (one of ${BATCH_STATES.join(", ")})`);
    return this.store.listBatches(page);
  }

  /** A batch's jobs, newest first, paged like listJobs. NotFoundError for no such batch. */
  async listBatchJobs(batchId: string, page: { cursor?: string; limit?: number } = {}): Promise<Page<Job>> {
    await this.getBatch(batchId);
    return this.store.listJobs({ batchId, cursor: page.cursor, limit: page.limit });
  }

  /** Validate batch job requests (at most batchMaxJobs) and build their jobs, history and edges. */
  private async batchJobs(batchId: string, reqs: EnqueueRequest[], now: number): Promise<{ jobs: Job[]; events: { jobId: string; type: string; data: Json; at: number }[]; edges: DependencyEdge[] }> {
    if (reqs.length > this.config.batchMaxJobs) throw new ValidationError(`at most ${this.config.batchMaxJobs} jobs per batch request (batchMaxJobs)`);
    const checked = reqs.map((r, i) => {
      try {
        if (typeof r !== "object" || r === null) throw new ValidationError("must be an object");
        if (r.uniqueKey !== undefined) throw new ValidationError("batch jobs can't have a uniqueKey");
        return this.validate(r);
      } catch (err) {
        // validate() only throws ValidationErrors; name the job it was about.
        throw new ValidationError(`job ${i}: ${(err as Error).message}`);
      }
    });
    const queues = new Map<string, QueueSettings>();
    const jobs: Job[] = [];
    const edges: DependencyEdge[] = [];
    for (const { req, deps } of checked) {
      let queue = queues.get(req.queue);
      if (!queue) queues.set(req.queue, (queue = await this.queueSettings(req.queue)));
      const job: Job = { ...this.newJob(req, queue, now, deps.length > 0), batchId };
      for (const d of deps) edges.push({ childId: job.id, parentId: d.jobId, onFailure: d.onFailure });
      jobs.push(job);
    }
    return { jobs, events: jobs.map((job) => ({ jobId: job.id, type: "enqueued", data: { state: job.state, batchId }, at: now })), edges };
  }

  /**
   * Publish on the EventBus the events a store call recorded, in their order. Call once the call
   * has returned (committed): the bus then carries exactly what the event log holds.
   */
  publish(events: RecordedEvent[]): void {
    for (const event of events) {
      this.events.publish(event);
      if (event.type === "job.enqueued" && event.from === null) {
        this.logger.debug("job enqueued", { jobId: event.job.id, queue: event.job.queue, name: event.job.name });
      } else if (event.type === "job.cancelled" && event.cause !== null) {
        this.logger.info("job cancelled by its dependency", { jobId: event.job.id, dependencyId: event.cause });
      } else if (event.type === "flow.completed" || event.type === "flow.failed") {
        this.logger.info(event.type, { flowId: event.outcome.flowId, reason: event.outcome.reason, jobId: event.outcome.jobId });
      } else if (event.type === "batch.completed" || event.type === "batch.failed" || event.type === "batch.cancelled") {
        this.logger.info(event.type, { batchId: event.batch.batchId, total: event.batch.total, callbackJobId: event.batch.callbackJobId });
      } else if (event.type === "batch.retried") {
        this.logger.info(event.type, { batchId: event.retry.batchId, retried: event.retry.retried });
      }
    }
  }

  /**
   * Submit a flow: jobs that depend on each other by key, and on existing jobs by id. Either
   * the whole flow is stored or, if anything is wrong with it, nothing is: see planFlow for the
   * structural checks. A `fail` dependency on an existing job that is already dead or
   * cancelled is a ConflictError; with `ignore` or `continue` it counts as settled at once.
   */
  async enqueueFlow(req: FlowRequest): Promise<Flow> {
    const plan = planFlow(req);
    // Each job's request as validate() normalised it (times rounded to whole milliseconds).
    const checked = new Map<string, EnqueueRequest>();
    for (const node of plan.jobs) {
      const { key, dependsOn: _deps, ...request } = node;
      try {
        // The flow's trace, unless the job has its own.
        checked.set(key, this.validate({ ...request, traceparent: request.traceparent ?? req.traceparent }).req);
      } catch (err) {
        // validate() only throws ValidationErrors; name the job it was about.
        throw new ValidationError(`job ${node.key}: ${(err as Error).message}`);
      }
    }
    const now = this.clock.now();
    const flowId = randomUUID();
    const blocked = new Set(plan.edges.map((e) => e.childKey));
    const queues = new Map<string, QueueSettings>();
    const ids = new Map<string, string>();
    const jobs: Job[] = [];
    for (const node of plan.jobs) {
      let queue = queues.get(node.queue);
      if (!queue) queues.set(node.queue, (queue = await this.queueSettings(node.queue)));
      const key = node.key;
      // Created in dependency order, so ids (which sort by creation) do too.
      let built: Job;
      try {
        built = this.newJob(checked.get(key)!, queue, now, blocked.has(key));
      } catch (err) {
        // newJob only throws ValidationErrors (an absolute deadline too early): name the job.
        throw new ValidationError(`job ${key}: ${(err as Error).message}`);
      }
      const job = { ...built, flowId, flowKey: key };
      ids.set(key, job.id);
      jobs.push(job);
    }
    const dependencies: DependencyEdge[] = plan.edges.map((e) => ({
      childId: ids.get(e.childKey)!,
      parentId: "key" in e.parent ? ids.get(e.parent.key)! : e.parent.jobId,
      onFailure: e.onFailure,
    }));
    const { events } = await this.store.insertFlow(
      {
        id: flowId,
        jobs,
        dependencies,
        events: jobs.map((job) => ({ jobId: job.id, type: "enqueued", data: { state: job.state, flowId }, at: now })),
      },
      { defaults: this.quotaDefaults() },
    );
    this.publish(events);
    this.logger.debug("flow enqueued", { flowId, jobs: jobs.length });
    return this.getFlow(flowId);
  }

  async getFlow(id: string): Promise<Flow> {
    const jobs = await this.store.listFlowJobs(id);
    if (jobs.length === 0) throw new NotFoundError(`flow ${id} not found`);
    return {
      id,
      status: flowStatus(jobs),
      outcome: (await this.store.getFlowOutcome(id)) ?? null,
      counts: stateCounts(jobs),
      jobs,
      edges: await this.store.listFlowDependencies(id),
    };
  }

  /**
   * Cancel every unfinished job of a flow, running ones included (their workers find out at
   * their next heartbeat). Jobs outside the flow that depend on them are settled by their
   * policies. A ConflictError if every job has already finished.
   */
  async cancelFlow(id: string): Promise<Flow> {
    const res = await this.store.cancelFlow(id, this.clock.now());
    if (!res) throw new NotFoundError(`flow ${id} not found`);
    if (res.jobs.length === 0) throw new ConflictError(`flow ${id} has already finished`);
    this.publish(res.events);
    return this.getFlow(id);
  }

  /**
   * Every dependency of a job as it sees them, with results: what ctx.dependency(key) looks up.
   * ctx.dependencies() is this filtered by isVisibleToDependent.
   */
  async dependencyResults(job: Job): Promise<DependencyResult[]> {
    return (await this.store.listDependencyJobs(job.id)).map((link) => dependencyResult(job, link));
  }

  /**
   * A page of a job's dependencies with results, ordered by id: what GET
   * /v1/jobs/:id/dependencies returns. By default it is what the job itself sees (`ignore`
   * dependencies that ended dead or cancelled are left out); `all` includes them.
   */
  async dependencyResultsPage(id: string, page: { cursor?: string; limit?: number; all?: boolean } = {}): Promise<Page<DependencyResult>> {
    const job = await this.getJob(id);
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_DEPENDENCY_PAGE);
    const links = await this.store.listDependencyJobs(id, { after: page.cursor, limit: limit + 1, visibleOnly: !page.all });
    const items = links.slice(0, limit).map((link) => dependencyResult(job, link));
    return { items, nextCursor: links.length > limit ? items[items.length - 1]!.id : null };
  }

  /** The jobs that depend on a job, newest first. */
  async dependents(id: string, page: { cursor?: string; limit?: number } = {}): Promise<Page<LinkedJob>> {
    await this.getJob(id);
    return this.store.listDependentJobs(id, page);
  }

  async getJob(id: string): Promise<Job> {
    const job = await this.store.getJob(id);
    if (!job) throw new NotFoundError(`job ${id} not found`);
    return job;
  }

  listJobs(filter: JobFilter): Promise<Page<Job>> {
    return this.store.listJobs(filter);
  }

  /**
   * Cancel an unfinished job. The store checks the state and cancels in one step, so a job that
   * completes or dies at the same moment is never overwritten: whichever lands first wins, and a
   * cancel that lost gets a ConflictError. Its dependents are settled by their failure policies.
   * A worker running the job finds out at its next heartbeat (LeaseLostError), and its result is
   * discarded.
   */
  async cancel(id: string): Promise<Job> {
    const res = await this.store.cancelJob(id, this.clock.now());
    if (!res) throw new ConflictError(`job ${id} is already ${(await this.getJob(id)).state}`);
    this.publish(res.events);
    return res.job;
  }

  /**
   * Re-run a dead, cancelled or expired job from scratch. Checked and applied in one step: of two
   * concurrent retries, one requeues the job and the other gets a ConflictError. A job whose
   * unique key a newer unfinished job holds is refused (ConflictError) until that job finishes,
   * and so is one that would take the tenant over maxUnfinishedJobs (QuotaExceededError).
   * Dependents that were cancelled because it failed or expired come back too, blocked until it
   * finishes. A refused retry changes nothing.
   *
   * The deadline: `deadline` replaces the job's own (expireAfterMs 0: none). Without it, a relative
   * deadline counts again from when the job becomes runnable, and an absolute one that has already
   * passed is refused (ConflictError): give a new one.
   */
  async retry(
    id: string,
    deadline: { expireAfterMs?: number; expiresAt?: number } = {},
    /** Who retries it, for the audit entry of a new deadline (default: code using the library). */
    actor: AuditActor = LIBRARY_ACTOR,
  ): Promise<Job> {
    const now = this.clock.now();
    const d = checkDeadline(deadline);
    if (d.expiresAt !== undefined && d.expiresAt <= now) throw new ValidationError("expiresAt must be later than now");
    const given = d.expireAfterMs !== undefined ? { expireAfterMs: d.expireAfterMs || null, expiresAt: null } : d.expiresAt !== undefined ? { expireAfterMs: null, expiresAt: d.expiresAt } : undefined;
    // A new deadline is audited (job.deadline, with the old and new one), in the retry's transaction.
    const audit = given ? { actor, action: "job.deadline" as const, targetId: id, at: now } : undefined;
    const res = await this.store.retryJob(id, now, given, audit);
    if (!res) {
      const job = await this.getJob(id);
      throw new ConflictError(`only dead, cancelled or expired jobs can be retried (job is ${job.state})`);
    }
    this.publish(res.events);
    return res.job;
  }

  /**
   * Add tags to a job, whatever its state (a running, finished or dead job too). Tags it already
   * has are left alone, so adding them again is safe; the rest are appended. The tags follow the
   * enqueue rules, and the job can have at most MAX_TAGS (ValidationError, nothing changed). The
   * change is atomic, recorded in the audit log as `job.tag` by `actor` and as a job.tags_changed
   * event, but only if something changed. Returns the job with its tags.
   */
  async addTags(id: string, tags: string[], actor: AuditActor = LIBRARY_ACTOR): Promise<Job> {
    return this.changeTags(id, tags, "job.tag", actor);
  }

  /** Remove tags from a job, as addTags adds them: removing a tag it hasn't got is safe (audited as `job.untag`). */
  async removeTags(id: string, tags: string[], actor: AuditActor = LIBRARY_ACTOR): Promise<Job> {
    return this.changeTags(id, tags, "job.untag", actor);
  }

  private async changeTags(id: string, tags: string[], action: "job.tag" | "job.untag", actor: AuditActor): Promise<Job> {
    const now = this.clock.now();
    const audit = { actor, action, targetId: id, at: now };
    const res = action === "job.tag" ? await this.store.addJobTags(id, tags, now, audit) : await this.store.removeJobTags(id, tags, now, audit);
    if (!res) throw new NotFoundError(`job ${id} not found`);
    this.publish(res.events);
    return res.job;
  }

  /**
   * What a bulk action would act on, changing nothing: how many jobs match `filter` (and, with
   * `action`, are in a state it applies to), counted up to PREVIEW_COUNT_CAP (`more`: more than
   * that), and the newest `sample` of them (DEFAULT_PREVIEW_SAMPLE; at most MAX_PREVIEW_SAMPLE).
   */
  async previewBulk(filter: BulkFilter, opts: { action?: BulkAction; sample?: number } = {}): Promise<BulkPreview & { cap: number }> {
    if (opts.action !== undefined && !BULK_ACTIONS.includes(opts.action)) throw new ValidationError(`action must be one of ${BULK_ACTIONS.join(", ")}`);
    checkJobFilter(filter);
    await this.takeBulkCall();
    const found = await this.store.previewBulk(opts.action ?? null, filter, { cap: PREVIEW_COUNT_CAP, sample: opts.sample ?? DEFAULT_PREVIEW_SAMPLE });
    return { ...found, cap: PREVIEW_COUNT_CAP };
  }

  /**
   * One batch of a bulk action on the jobs matching `filter` (docs/tags.md, "Bulk actions"): the
   * next `limit` of them (DEFAULT_BULK_BATCH, at most MAX_BULK_BATCH) below `cursor`, newest
   * first, each acted on only if it is unchanged since it was matched (otherwise skipped as
   * `changed`). The call changes at most `limit` jobs, dependents included. Call it again with
   * the returned `cursor` while `more`. A filter with no condition at all is refused unless
   * `all: true` says that every job is meant. One audit entry (`jobs.bulk_<action>`, by `actor`,
   * with the filter and the counts) per call; each job's events as its single action records them.
   */
  async bulk(action: BulkAction, filter: BulkFilter, opts: { limit?: number; cursor?: string; all?: boolean } = {}, actor: AuditActor = LIBRARY_ACTOR): Promise<BulkExecution> {
    if (!BULK_ACTIONS.includes(action)) throw new ValidationError(`action must be one of ${BULK_ACTIONS.join(", ")}`);
    const f = checkJobFilter(filter);
    if (isEmptyFilter(filter) && opts.all !== true) {
      throw new ValidationError("a bulk action needs a filter (queue, state, name, scheduleId, tags or a time range); to act on every job, pass all: true");
    }
    const limit = checkBulkLimit(opts.limit ?? DEFAULT_BULK_BATCH, "limit");
    await this.takeBulkCall();
    const now = this.clock.now();
    const id = randomUUID();
    const found = await this.store.bulkCandidates(action, filter, opts.cursor, limit);
    const res = await this.store.applyBulk({
      action,
      filter,
      candidates: found.jobs,
      moreMatched: found.more,
      cap: limit,
      now,
      audit: {
        actor,
        action: `jobs.bulk_${action}`,
        targetId: id,
        at: now,
        details: { filter: canonicalFilter(f), all: opts.all === true, limit, cursor: opts.cursor ?? null, matched: found.jobs.length },
      },
    });
    this.publish(res.events);
    // Where the next call starts: after the last job decided (the ones left are matched again).
    const cursor = res.processed > 0 ? found.jobs[res.processed - 1]!.id : opts.cursor;
    return { id, action, changed: res.changed, dependents: res.dependents, skipped: res.skipped, stoppedBy: res.stoppedBy, more: res.more, cursor: res.more ? cursor : undefined };
  }

  /**
   * One of this tenant's bulk calls (previews and batches), under bulkMaxCallsPerMinute: a token
   * bucket per Conveyor (one per tenant in a process, siblings included), refilled evenly over a
   * minute. Taken after the call's input is checked and the tenant is known to be active (the
   * tenant gate's cached check), so a refused input or a suspended tenant costs nothing, and a
   * suspended tenant is told it is suspended. Throws a LimitExceededError, with how long to wait,
   * when it is empty.
   */
  private async takeBulkCall(): Promise<void> {
    await this.system.assertTenant(this.tenant);
    const max = this.config.bulkMaxCallsPerMinute;
    if (max === 0) return;
    if (!this.bulkCalls || this.bulkCalls.capacity !== max) this.bulkCalls = new TokenBucket(max, 60_000, this.clock, this.bulkCalls?.available());
    if (this.bulkCalls.tryTake()) return;
    const wait = this.bulkCalls.msUntilAvailable();
    throw new LimitExceededError(
      "bulkMaxCallsPerMinute",
      max,
      `too many bulk action calls for tenant ${this.tenant}: at most ${max} a minute (CONVEYOR_BULK_MAX_CALLS_PER_MINUTE); try again in ${Math.ceil(wait / 1000)} s`,
      wait,
    );
  }

  /** Retry every dead job in a queue (up to `limit`). Returns how many were retried. */
  async retryAllDead(queue: string, limit = 1000): Promise<number> {
    return (await this.retryDead(queue, limit)).retried;
  }

  /**
   * Retry every dead job in a queue (up to `limit`). A job that can't be retried (a dependency
   * it was created with no longer exists) is skipped, with the reason, and stays dead.
   */
  async retryDead(queue: string, limit = 1000): Promise<{ retried: number; skipped: { jobId: string; error: string }[] }> {
    const page = await this.store.listJobs({ queue, state: "dead", limit });
    const skipped: { jobId: string; error: string }[] = [];
    let retried = 0;
    for (const job of page.items) {
      try {
        await this.retry(job.id);
        retried++;
      } catch (err) {
        // Retried (or removed) by someone else since the list was read: not ours to count.
        if (err instanceof NotFoundError) continue;
        // At the tenant's job quota: every further retry would be refused too.
        if (err instanceof QuotaExceededError) {
          skipped.push({ jobId: job.id, error: err.message });
          break;
        }
        if (!(err instanceof ConflictError)) throw err;
        skipped.push({ jobId: job.id, error: err.message });
        this.logger.warn("dead job not retried", { jobId: job.id, error: err.message });
      }
    }
    return { retried, skipped };
  }

  /**
   * A page of a job's log (see TenantStore.listJobLogs), and whether it is `complete`: this page is
   * the last, and no line can be added to what it covers (the whole log, or one attempt's). The
   * job is finished (completed, dead or cancelled), or the attempt asked for is over: a later one
   * has started, or the job isn't running. A manual retry of a dead or cancelled job starts a new
   * attempt, whose lines come after (docs/job-logs.md, "Following a log").
   *
   * The order of the reads is what makes `complete` true: lines are written only while the job
   * is active and holds the lease, and every line of a run commits before the run's end does.
   * So a job read as finished has all its lines committed, and the lines are read after it. With
   * an attempt, the attempts are read first: an attempt seen then, of a job not running when read
   * after, is over.
   *
   * `pruned`: what retention removed of the lines asked for (the job's, or the attempt's), or
   * null. A pruned log reads as pruned: an empty page with `pruned` set, not an empty log.
   */
  async jobLogs(id: string, query: JobLogQuery = {}): Promise<{ job: Job; page: JobLogPage; complete: boolean; pruned: JobLogPruned | null }> {
    const attempts = await this.store.listJobLogAttempts(id);
    const job = await this.getJob(id);
    // The page's byte budget is the server's setting unless the caller gave a smaller one.
    const maxBytes = Math.min(query.maxBytes ?? this.config.jobLogPageMaxBytes, this.config.jobLogPageMaxBytes);
    const page = await this.store.listJobLogs(id, { ...query, maxBytes });
    // Deleted in between: as missing as it is now.
    if (!page || !attempts) throw new NotFoundError(`job ${id} not found`);
    const scope = query.attempt === undefined ? attempts : attempts.filter((a) => a.attempt === query.attempt);
    return { job, page, complete: page.nextCursor === null && logOver(job, query.attempt, attempts), pruned: prunedOf(scope) };
  }

  /**
   * The caps this tenant's log lines are held to: its own where it set them, the server's
   * settings otherwise (what the store's append decides with). One read of the tenant's row.
   */
  async jobLogCaps(): Promise<JobLogCaps> {
    const server = jobLogCaps(this.config);
    const tenant = await this.system.getTenant(this.tenant);
    return tenant ? effectiveJobLogCaps(server, tenant.jobLogCaps) : server;
  }

  /** A job's log at a glance (TenantStore.jobLogSummary), with the job. */
  async jobLogSummary(id: string): Promise<{ job: Job; summary: JobLogSummary }> {
    const job = await this.getJob(id);
    const summary = await this.store.jobLogSummary(id);
    if (!summary) throw new NotFoundError(`job ${id} not found`);
    return { job, summary };
  }

  async jobEvents(id: string) {
    await this.getJob(id);
    return this.store.listJobEvents(id);
  }

  async queueSettings(name: string): Promise<QueueSettings> {
    const existing = await this.store.getQueue(name);
    if (existing) return existing;
    const now = this.clock.now();
    return {
      name,
      paused: false,
      concurrency: 0,
      rateLimitMax: 0,
      rateLimitIntervalMs: 0,
      defaultMaxAttempts: 3,
      breaker: null,
      hours: null,
      createdAt: now,
      updatedAt: now,
    };
  }

  // The worker registry, in this Conveyor's tenant. A worker of another tenant is, here, a worker
  // that doesn't exist (NotFoundError). Changes are published like job changes: exactly what the
  // store recorded, once it returned.

  /**
   * Register a worker (or register it again): it is active, with these labels, queues and details.
   * A QuotaExceededError (maxWorkers) for a worker that would take a new slot over the tenant's
   * limit. Audited, as done by `actor`.
   */
  async registerWorker(worker: NewWorker, actor: AuditActor = LIBRARY_ACTOR): Promise<WorkerRecord> {
    const now = this.clock.now();
    const res = await this.store.registerWorker(worker, now, {
      defaults: this.quotaDefaults(),
      audit: { actor, action: "worker.register", targetId: worker.id, at: now },
    });
    this.publish(res.events);
    return res.worker;
  }

  /**
   * A worker's heartbeat: returns it, its state telling it whether to drain. A NotFoundError for
   * a worker that isn't registered, and a ConflictError for one that is stale or has left: it must
   * register again.
   */
  async heartbeatWorker(id: string): Promise<WorkerRecord> {
    return (await this.store.heartbeatWorker(id, this.clock.now())) ?? this.workerRefused(id, "can't send heartbeats");
  }

  async getWorker(id: string): Promise<WorkerRecord> {
    const w = await this.store.getWorker(id);
    if (!w) throw new NotFoundError(`worker ${id} not found`);
    return w;
  }

  /** A page of workers by id, optionally of one state or with one label. */
  async listWorkers(filter: WorkerFilter = {}): Promise<Page<WorkerRecord>> {
    if (filter.state !== undefined && !WORKER_STATES.includes(filter.state)) throw new ValidationError(`state must be one of ${WORKER_STATES.join(", ")}`);
    if (filter.label !== undefined && !LABEL_PATTERN.test(filter.label)) throw new ValidationError(`invalid label ${JSON.stringify(filter.label)}: ${LABEL_RULE}`);
    return this.store.findWorkers(filter);
  }

  /** The jobs a worker is running now (NotFoundError for a worker that isn't registered). */
  async workerJobs(id: string): Promise<Job[]> {
    await this.getWorker(id);
    return this.store.listWorkerJobs(id);
  }

  /** Waiting jobs that no active worker can run (TenantStore.listUnroutableJobs). */
  async listUnroutableJobs(page: { cursor?: string; limit?: number } = {}): Promise<Page<Job>> {
    return this.store.listUnroutableJobs(page);
  }

  /**
   * Drain a worker: it claims nothing more and keeps its running jobs. Those still running at the
   * deadline (`deadline`, ms since the epoch, or `timeoutMs` from now; default
   * config.drainTimeoutMs from now) are handed over by the worker sweep, each using its attempt;
   * once they have all finished, or been handed over, the worker has left. A NotFoundError for a
   * worker that isn't registered, and a ConflictError for one that is stale or has left (it must
   * register again). A worker already draining keeps its deadline.
   */
  async drainWorker(id: string, opts: { timeoutMs?: number; deadline?: number } = {}, actor: AuditActor = LIBRARY_ACTOR): Promise<WorkerRecord> {
    if (opts.timeoutMs !== undefined && opts.deadline !== undefined) throw new ValidationError("give a deadline or a timeout, not both");
    const now = this.clock.now();
    let deadline: number;
    if (opts.deadline !== undefined) {
      if (!Number.isSafeInteger(opts.deadline)) throw new ValidationError("deadline must be a time (ms since the epoch)");
      deadline = opts.deadline;
    } else {
      const timeoutMs = opts.timeoutMs ?? this.config.drainTimeoutMs;
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0) throw new ValidationError("timeoutMs must be a non-negative integer");
      deadline = now + timeoutMs;
    }
    const res = await this.store.drainWorker(id, now, { deadline, audit: { actor, action: "worker.drain", targetId: id, at: now } });
    if (!res) return this.workerRefused(id, "can't be drained");
    this.publish(res.events);
    return res.worker;
  }

  /** Put a draining worker back in service (it claims again). Errors as drainWorker's. Audited. */
  async resumeWorker(id: string, actor: AuditActor = LIBRARY_ACTOR): Promise<WorkerRecord> {
    const now = this.clock.now();
    const res = await this.store.resumeWorker(id, now, { audit: { actor, action: "worker.resume", targetId: id, at: now } });
    if (!res) return this.workerRefused(id, "can't be resumed");
    this.publish(res.events);
    return res.worker;
  }

  /** The deployment's defaults of the tenant quotas that have one (the config). */
  quotaDefaults(): QuotaDefaults {
    return quotaDefaults(this.config);
  }

  /** Why a registry call changed nothing: no such worker, or one that must register again. */
  private async workerRefused(id: string, what: string): Promise<never> {
    const w = await this.store.getWorker(id);
    if (!w) throw new NotFoundError(`worker ${id} not found`);
    throw new ConflictError(`worker ${id} ${w.state === "left" ? "has left" : `is ${w.state}`} and ${what}: it must register again`);
  }



  /**
   * Change some of a queue's settings. One store call (KB-28): the current settings are read,
   * patched, checked and written in one transaction, so a change made at the same moment by
   * another request or process is kept; only the given settings are written. queue.paused and
   * queue.resumed are published when `paused` was given and changed. The change is audited in the
   * same transaction (a pause or a resume on its own as such; anything else as an update). A patch
   * that turns a circuit breaker on is refused (ConflictError) when the tenant already has
   * config.breakerMaxQueues queues with one (default 1000).
   */
  async updateQueue(
    name: string,
    patch: QueuePatch,
    /** Who is making the change, for the audit log (default: code using the library). */
    actor: AuditActor = LIBRARY_ACTOR,
  ): Promise<QueueSettings> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const keys = Object.keys(patch).filter((k) => patch[k as keyof QueuePatch] !== undefined);
    // A pause or a resume on its own, or anything else as an update (its `changes` have the old and
    // new value of each setting that changed, the default deadline's included).
    const only = keys.length === 1 ? keys[0] : undefined;
    const action = only === "paused" ? (patch.paused ? "queue.pause" : "queue.resume") : "queue.update";
    const now = this.clock.now();
    const { after, events } = await this.store.updateQueue(
      name,
      patch,
      now,
      { actor, action, targetId: name, at: now },
      { breakerMaxQueues: this.config.breakerMaxQueues },
    );
    this.publish(events);
    return after;
  }

  /** A queue's own retention limits (null: falls back to the global setting; see QueueRetention). */
  async queueRetention(name: string): Promise<QueueRetention> {
    return this.store.getQueueRetention(name);
  }

  /**
   * Change some of a queue's retention limits (docs/retention.md): undefined leaves a limit as it
   * is, null makes it fall back. One store call, audited as queue.update in the same transaction.
   * The janitor applies them on its next pass.
   */
  async updateQueueRetention(name: string, patch: QueueRetentionPatch, actor: AuditActor = LIBRARY_ACTOR): Promise<QueueRetention> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const now = this.clock.now();
    const { after } = await this.store.updateQueueRetention(name, patch, now, { actor, action: "queue.update", targetId: name, at: now });
    return after;
  }

  /** A queue's archived jobs, newest archived first (see TenantStore.listArchivedJobs). */
  async listArchivedJobs(queue: string, page: { cursor?: string; limit?: number; archivedBefore?: number } = {}): Promise<Page<ArchivedJob>> {
    return this.store.listArchivedJobs(queue, page);
  }

  /**
   * Put an archived job back exactly as it was, with its dependency edges, and remove it from the
   * archive; audited as job.restore. Its finish time becomes now, so retention counts its queue's
   * limits from the restore. Refused (ConflictError) if a job has its id, a job of its queue its
   * unique key, or a job of its flow its flow key, or if its flow is over and its result deleted.
   */
  async restoreArchivedJob(id: string, actor: AuditActor = LIBRARY_ACTOR): Promise<Job> {
    const now = this.clock.now();
    return this.store.restoreArchivedJob(id, now, { actor, action: "job.restore", targetId: id, at: now });
  }

  /**
   * Replay dead jobs of a queue (docs/retention.md): the ones matching the filter go back to
   * waiting (or blocked, if a dependency is unfinished again), as retry() does: same id, payload
   * and history, attempts reset. Only this Conveyor's tenant's jobs, and only dead ones. In death
   * order, in batches (one store transaction each); examines at most `max` jobs, pausing between
   * batches to stay under `ratePerSecond`, and returns a cursor to continue from. A job retry
   * refuses (its unique key is held by a live job, a dependency is gone) is skipped with the
   * reason and stays dead; at the tenant's job quota the call stops. Two replays of a queue at the
   * same time take turns batch by batch, so no job is replayed twice. `dryRun` changes nothing.
   */
  async replayDeadJobs(queue: string, options: ReplayOptions = {}, actor: AuditActor = LIBRARY_ACTOR): Promise<ReplayResult> {
    const { filter, max, start } = this.deadJobsOptions(queue, options);
    const o = options as Record<string, unknown>;
    const rate = o.ratePerSecond;
    if (rate !== undefined && (typeof rate !== "number" || !Number.isFinite(rate) || rate <= 0)) throw new ValidationError("ratePerSecond must be a positive number");
    const cursorOf = (b: ReplayBatch, after: RetentionKey | undefined) => (b.exhausted ? null : after ? keyCursorOf(after) : (options.cursor ?? null));
    if (options.dryRun) {
      // What a real call would do, done in one transaction and rolled back: the same checks, in
      // the same order, so a job whose unique key an earlier one of the run takes shows as skipped.
      const { matched } = await this.store.findDeadJobs(queue, filter, start, 0);
      const b = await this.store.replayDeadJobs({ queue, filter, after: start, limit: max, now: this.clock.now(), dryRun: true });
      return { dryRun: true, matched, replayed: b.replayed.map((j) => j.id), skipped: b.skipped, cursor: cursorOf(b, b.last ?? start), quotaReached: b.quotaReached };
    }
    const batchSize = rate === undefined ? 100 : Math.max(1, Math.floor(rate as number));
    const replayed: string[] = [];
    const skipped: { jobId: string; error: string }[] = [];
    let after = start;
    // Each batch is a transaction, and writes its own audit entry in it (the call's id and the
    // batch's number link them): committed work never lacks its entry.
    const call = randomUUID();
    for (let examined = 0, batch = 1; ; batch++) {
      const now = this.clock.now();
      const audit: AuditInput = { actor, action: "job.replay", targetId: queue, at: now, details: { call, batch, filter: auditedFilter(filter), dryRun: false } };
      const b = await this.store.replayDeadJobs({ queue, filter, after, limit: Math.min(batchSize, max - examined), now, audit, auditIfEmpty: batch === 1 });
      this.publish(b.events);
      replayed.push(...b.replayed.map((j) => j.id));
      skipped.push(...b.skipped);
      examined += b.examined;
      if (b.last) after = b.last;
      if (b.quotaReached || b.exhausted || examined >= max) {
        if (skipped.length > 0) this.logger.warn("dead jobs not replayed", { queue, skipped: skipped.length });
        return { dryRun: false, replayed, skipped, cursor: cursorOf(b, after), quotaReached: b.quotaReached };
      }
      if (rate !== undefined && b.replayed.length > 0) await new Promise((r) => setTimeout(r, (b.replayed.length / (rate as number)) * 1000));
    }
  }

  /** The queue, filter, max and cursor of a replay or purge, checked. */
  private deadJobsOptions(queue: string, options: object): { filter: ReplayFilter; max: number; start: RetentionKey | undefined } {
    if (!NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
    const o = options as Record<string, unknown>;
    const max = int(o, "max", { min: 1, max: 10_000 }) ?? 1000;
    const jobIds = strArray(o, "jobIds");
    if (jobIds !== undefined && (jobIds.length === 0 || jobIds.length > 1000)) throw new ValidationError("jobIds must have 1 to 1000 ids");
    const filter: ReplayFilter = {
      errorContains: str(o, "errorContains", { required: o.errorContains !== undefined, max: 1000 }),
      minAttempts: int(o, "minAttempts", { min: 0 }),
      diedBefore: int(o, "diedBefore"),
      diedAfter: int(o, "diedAfter"),
      jobIds,
    };
    for (const k of Object.keys(filter) as (keyof ReplayFilter)[]) if (filter[k] === undefined) delete filter[k];
    return { filter, max, start: keyCursor(str(o, "cursor")) };
  }

  /**
   * Delete dead jobs of a queue for good (docs/retention.md): the ones matching the filter (as
   * replayDeadJobs's) that no unfinished job depends on, with their history. Never by accident:
   * without `confirm` nothing is deleted and the result says how many would be (`matched`). Pass
   * that count back as `confirm` to delete them, all in one transaction: exactly those, or nothing.
   * Refused with a ConflictError, deleting nothing, if a different number matches by then, if more
   * than `max` (default 1000, at most 10000) match, or if one of them changed meanwhile. Audited as
   * job.purge in the same transaction.
   */
  async purgeDeadJobs(queue: string, options: PurgeOptions = {}, actor: AuditActor = LIBRARY_ACTOR): Promise<PurgeResult> {
    const { filter } = this.deadJobsOptions(queue, { ...options, max: undefined });
    const o = options as Record<string, unknown>;
    const max = int(o, "max", { min: 1, max: MAX_PURGE }) ?? 1000;
    const confirm = int(o, "confirm", { min: 0 });
    if (confirm === undefined) {
      const { matched, kept } = await this.store.countPurgeable(queue, filter, undefined);
      return { dryRun: true, matched, kept, deleted: 0, limit: max };
    }
    const audit: AuditInput = { actor, action: "job.purge", targetId: queue, at: this.clock.now(), details: { filter: auditedFilter(filter), confirmed: confirm, limit: max, dryRun: false } };
    const { deleted, kept } = await this.store.purgeDeadJobs({ queue, filter, expect: confirm, max, audit });
    return { dryRun: false, matched: confirm, kept, deleted, limit: max };
  }

  /**
   * Delete archived jobs of a queue for good, the ones archived before `archivedBefore` (all if
   * not given), confirmed as purgeDeadJobs is: all in one transaction, or nothing.
   */
  async purgeArchive(queue: string, options: ArchivePurgeOptions = {}, actor: AuditActor = LIBRARY_ACTOR): Promise<PurgeResult> {
    if (!NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
    const o = options as Record<string, unknown>;
    const max = int(o, "max", { min: 1, max: MAX_PURGE }) ?? 1000;
    const confirm = int(o, "confirm", { min: 0 });
    const archivedBefore = int(o, "archivedBefore");
    if (confirm === undefined) {
      const matched = await this.store.countArchive(queue, archivedBefore, undefined);
      return { dryRun: true, matched, kept: 0, deleted: 0, limit: max };
    }
    const audit: AuditInput = { actor, action: "archive.purge", targetId: queue, at: this.clock.now(), details: { archivedBefore: archivedBefore ?? null, confirmed: confirm, limit: max, dryRun: false } };
    const { deleted } = await this.store.purgeArchive({ queue, archivedBefore, expect: confirm, max, audit });
    return { dryRun: false, matched: confirm, kept: 0, deleted, limit: max };
  }

  /**
   * Put archived jobs read back from an export (one per item, as listArchivedJobs gives them) into
   * this tenant's archive. Each is checked first; one of another tenant, or not an archived job,
   * refuses the whole import (ValidationError naming it) before anything is written. One whose id
   * is archived already, or is a live job of this tenant, is skipped. In transactions of 500.
   */
  async importArchivedJobs(items: unknown[], actor: AuditActor = LIBRARY_ACTOR): Promise<{ imported: number; skipped: { jobId: string; reason: string }[] }> {
    const checked = items.map((item, i) => {
      try {
        return checkArchivedJob(item, this.tenant);
      } catch (err) {
        throw new ValidationError(`item ${i + 1}: ${(err as Error).message}`);
      }
    });
    let imported = 0;
    const skipped: { jobId: string; reason: string }[] = [];
    const queues = [...new Set(checked.map((a) => a.job.queue))].sort();
    const call = randomUUID();
    // A transaction of 500 at a time, each with its own audit entry (the call's id links them).
    for (let i = 0, batch = 1; i < Math.max(checked.length, 1); i += 500, batch++) {
      const audit: AuditInput = { actor, action: "archive.import", targetId: queues.length === 1 ? queues[0]! : "*", at: this.clock.now(), details: { call, batch } };
      const res = await this.store.importArchivedJobs(checked.slice(i, i + 500), audit);
      imported += res.imported.length;
      skipped.push(...res.skipped);
    }
    return { imported, skipped };
  }

  /**
   * Retention usage of a queue, or of every queue of this tenant (docs/retention.md): jobs by
   * state, the archive's size, and the ages (ms, now minus when it finished) of the oldest
   * finished (completed or cancelled) and oldest dead job; null when there is none. Cheap: index
   * ranges and seeks, this tenant's rows only.
   */
  async retentionUsage(queue?: string): Promise<RetentionUsage[]> {
    if (queue !== undefined && !NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
    const now = this.clock.now();
    const age = (t: number | null) => (t === null ? null : Math.max(0, now - t));
    return (await this.store.retentionUsage(queue)).map((u) => ({ ...u, oldestFinishedAgeMs: age(u.oldestFinishedAt), oldestDeadAgeMs: age(u.oldestDeadAt) }));
  }

  /**
   * Set a concurrency group's limit: at most `limit` of the queue's jobs with this key active at
   * once (docs/concurrency-groups.md). One store call: the limit, its audit entry (group_limit.set,
   * with the limit before and after) and group.limit_set, in one transaction; the event is published
   * once it has committed. Raising a limit wakes the queue's idle workers (here through the event;
   * other processes, on PostgreSQL, through the store).
   */
  async setGroupLimit(queue: string, concurrencyKey: string, limit: number, actor: AuditActor = LIBRARY_ACTOR): Promise<GroupLimit> {
    const now = this.clock.now();
    const { after, events } = await this.store.setGroupLimit(queue, concurrencyKey, limit, now, { actor, action: "group_limit.set", targetId: queue, at: now });
    this.publish(events);
    return after;
  }

  /**
   * Remove a concurrency group's limit (the group is unlimited then), with its audit entry
   * (group_limit.delete, with the limit it had) and group.limit_removed, which wakes the queue's idle
   * workers. Returns the limit removed, or undefined if the group had none (nothing is recorded).
   */
  async deleteGroupLimit(queue: string, concurrencyKey: string, actor: AuditActor = LIBRARY_ACTOR): Promise<GroupLimit | undefined> {
    checkGroupOf(queue, concurrencyKey);
    const now = this.clock.now();
    const { removed, events } = await this.store.deleteGroupLimit(queue, concurrencyKey, now, { actor, action: "group_limit.delete", targetId: queue, at: now });
    this.publish(events);
    return removed;
  }

  /**
   * Why a job hasn't started (or what it is doing): its facts read now, each bounded (the job, its
   * queue's settings and running count, its group's limit and running count, its unfinished
   * dependencies, and its place among the queue's waiting jobs, counted up to EXPLAIN_AHEAD_CAP),
   * explained by explainWait (core/explain.ts). A snapshot: things can change right after.
   */
  async explainJob(id: string): Promise<WaitExplanation> {
    const job = await this.getJob(id);
    const now = this.clock.now();
    const waiting = job.state === "waiting";
    const key = job.concurrencyKey;
    return explainWait({
      job,
      now,
      queue: waiting ? await this.store.getQueue(job.queue) : undefined,
      queueActive: waiting ? await this.store.countActive(job.queue) : 0,
      group: waiting && key !== null ? { limit: await this.store.getGroupLimit(job.queue, key), active: await this.store.countGroupActive(job.queue, key) } : null,
      unfinishedDependencies:
        job.state === "blocked"
          ? (await this.store.listDependencyJobs(id)).filter((l) => UNFINISHED_STATES.includes(l.job.state)).map((l) => ({ jobId: l.job.id, onFailure: l.onFailure, state: l.job.state }))
          : [],
      ahead: waiting && job.runAt <= now ? await this.store.waitingAhead(job, now, EXPLAIN_AHEAD_CAP) : null,
    });
  }

  /** A concurrency group's limit; undefined if the group has none. */
  async getGroupLimit(queue: string, concurrencyKey: string): Promise<GroupLimit | undefined> {
    checkGroupOf(queue, concurrencyKey);
    return this.store.getGroupLimit(queue, concurrencyKey);
  }

  /** Group limits, one queue's or every queue's, a page at a time (see TenantStore.listGroupLimits). */
  async listGroupLimits(filter: GroupLimitFilter = {}): Promise<Page<GroupLimit>> {
    if (filter.queue !== undefined && !NAME_PATTERN.test(filter.queue)) throw new ValidationError("invalid queue name");
    return this.store.listGroupLimits(filter);
  }

  /**
   * What a queue's full concurrency groups hold back: each full group (its running jobs at or above
   * its limit) with its waiting jobs counted, up to `countCap`; at most `limit` groups, in key
   * order. Reads only the groups' indexes, never every waiting job (see TenantStore.heldGroups).
   */
  async heldBack(queue: string, opts: { limit?: number; countCap?: number } = {}): Promise<HeldBack> {
    if (!NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
    for (const [name, v, max] of [["limit", opts.limit, MAX_HELD_GROUPS], ["countCap", opts.countCap, MAX_HELD_COUNT]] as const) {
      if (v !== undefined && (!Number.isSafeInteger(v) || v < 1 || v > max)) throw new ValidationError(`${name} must be a whole number from 1 to ${max}`);
    }
    return this.store.heldGroups(queue, opts);
  }

  pause(name: string, actor?: AuditActor) {
    return this.updateQueue(name, { paused: true }, actor);
  }

  /**
   * A queue's circuit breaker as it is now: its settings and its state, half-open worked out from
   * the clock (docs/circuit-breaker.md). Null if the queue has no breaker. `settings`: the queue's
   * breaker settings if the caller already read them (saves reading them again).
   */
  async breaker(name: string, settings?: BreakerSettings | null): Promise<BreakerView | null> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const s = settings === undefined ? (await this.queueSettings(name)).breaker : settings;
    if (!s) return null;
    return breakerView(s, await this.store.getBreaker(name), this.clock.now());
  }

  /** Turn a queue's breaker on, or change its settings (the others are kept; defaults for a new one). Returns it as it is now. */
  async setBreaker(name: string, settings: Partial<BreakerSettings>, actor?: AuditActor): Promise<BreakerView> {
    const after = await this.updateQueue(name, { breaker: settings }, actor);
    return (await this.breaker(name, after.breaker))!;
  }

  /**
   * Turn a queue's breaker off (its state is deleted; its jobs are handed out as if it never had
   * one). Nothing happens (nothing is written or audited) for a queue without one.
   */
  async removeBreaker(name: string, actor?: AuditActor): Promise<void> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    if (!(await this.queueSettings(name)).breaker) return;
    await this.updateQueue(name, { breaker: null }, actor);
  }

  /** Hold a queue's breaker open until it is reset (queue.breaker_opened, reason `forced`). NotFoundError without a breaker. */
  forceOpenBreaker(name: string, actor?: AuditActor): Promise<BreakerView> {
    return this.controlBreaker(name, "force_open", actor);
  }

  /** Close a queue's breaker, with an empty window and the cool-down at its start (queue.breaker_closed, reason `reset`, if it was open). NotFoundError without a breaker. */
  resetBreaker(name: string, actor?: AuditActor): Promise<BreakerView> {
    return this.controlBreaker(name, "reset", actor);
  }

  private async controlBreaker(name: string, control: BreakerControl, actor?: AuditActor): Promise<BreakerView> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    if (!(await this.queueSettings(name)).breaker) throw new NotFoundError(`queue ${name} has no circuit breaker`);
    const after = await this.updateQueue(name, { breakerControl: control }, actor);
    return (await this.breaker(name, after.breaker))!;
  }

  resume(name: string, actor?: AuditActor) {
    return this.updateQueue(name, { paused: false }, actor);
  }

  /**
   * This tenant's fairness settings (each queue's rate limit, per-group limits and aging; 0 for
   * unset), as `conveyor queues-export` writes them. Configuration only: no runtime state.
   */
  async exportQueueSettings(): Promise<QueueSettingsExport> {
    return settingsExport(this.tenant, await this.store.listQueues(), this.clock.now());
  }

  /**
   * Apply a settings export to this tenant's queues (docs/fairness.md, "Moving settings"). The file
   * is checked first (ValidationError naming the field), then every queue is written in one
   * transaction with one queue.update audit entry each: all of it, or (on any refusal) nothing.
   * Returns what changed in each queue, and which settings it overwrote.
   */
  async importQueueSettings(doc: unknown, actor: AuditActor = LIBRARY_ACTOR): Promise<QueueSettingsImportResult> {
    const updates = parseSettingsImport(doc);
    const now = this.clock.now();
    const results = updates.length === 0 ? [] : await this.store.updateQueues(updates, now, { actor, action: "queue.update", at: now });
    for (const r of results) this.publish(r.events);
    return { tenant: this.tenant, queues: results.map((r, i) => importedQueue(updates[i]!.name, r.before, r.after, updates[i]!.patch)) };
  }

  /**
   * One page of a queue's groups: for each, its jobs waiting and running, whether it is at its
   * group concurrency or rate limit now, and when it was last served (docs/fairness.md). At most
   * `limit` (default 50, at most 500); `cursor` is the previous page's nextCursor.
   */
  async listGroups(queue: string, page: { cursor?: string; limit?: number } = {}): Promise<Page<GroupStatus>> {
    if (!NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
    return this.store.listGroups(queue, { after: page.cursor, limit: page.limit, now: this.clock.now() });
  }

  async queueStats(name: string): Promise<QueueStats> {
    const settings = await this.queueSettings(name);
    return {
      ...settings,
      ...openState(settings, this.clock.now()),
      counts: await this.store.countJobs(name),
      oldestWaitingAt: await this.store.oldestWaiting(name),
    };
  }

  /** A queue's hours and whether it is open now (worked out from the clock, nothing stored). */
  async queueHours(name: string): Promise<QueueHoursView> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const settings = await this.queueSettings(name);
    const at = this.clock.now();
    return { queue: name, hours: settings.hours, paused: settings.paused, at, ...openState(settings, at) };
  }

  /** Remove a queue's hours (audited as queue.update, like any change of its settings). */
  async clearQueueHours(name: string, actor: AuditActor = LIBRARY_ACTOR): Promise<QueueHoursView> {
    await this.updateQueue(name, { hours: null }, actor);
    return this.queueHours(name);
  }

  /**
   * The next `count` (1 to MAX_PREVIEW_CHANGES; DEFAULT_PREVIEW_CHANGES if not given) openings and
   * closings of a queue's hours after `from` (default now), worked out with hoursAt in the hours'
   * time zone. The pause isn't part of it (`paused` says whether the queue is paused now).
   */
  async previewQueueHours(name: string, opts: { from?: number; count?: number } = {}): Promise<QueueHoursPreview> {
    const count = opts.count ?? DEFAULT_PREVIEW_CHANGES;
    if (!Number.isInteger(count) || count < 1 || count > MAX_PREVIEW_CHANGES) {
      throw new ValidationError(`count must be an integer from 1 to ${MAX_PREVIEW_CHANGES}`);
    }
    const from = opts.from ?? this.clock.now();
    if (!Number.isSafeInteger(from) || from < 0 || from > MAX_RUN_AT) throw new ValidationError("from must be a time between 1970-01-01 and 9999-12-31T23:59:59.999Z");
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const settings = await this.queueSettings(name);
    return {
      queue: name,
      timezone: settings.hours?.timezone ?? null,
      paused: settings.paused,
      from,
      open: hoursAt(settings.hours, from).open,
      changes: hoursChanges(settings.hours, from, count).map((c) => ({ ...c, iso: new Date(c.at).toISOString() })),
    };
  }

  async listQueues(): Promise<QueueStats[]> {
    const queues = await this.store.listQueues();
    return Promise.all(queues.map((q) => this.queueStats(q.name)));
  }

  /** Fails fast if a queue is paused; used by API producers that opt in. */
  async assertAccepting(queue: string): Promise<void> {
    const q = await this.queueSettings(queue);
    if (q.paused) throw new QueuePausedError(queue);
  }

  /**
   * Check a request. Returns it with its times (delayMs, runAt, timeoutMs, backoff, the deadline) rounded to
   * whole milliseconds, and its dependencies in normal form.
   */
  private validate(req: EnqueueRequest): { req: EnqueueRequest; deps: { jobId: string; onFailure: FailurePolicy }[] } {
    // A job joins a batch through enqueue (one job) or addToBatch, which check the batch.
    if (req.batchId !== undefined) throw new ValidationError("batchId is only accepted when enqueueing one job (or use addToBatch)");
    if (!req.queue || !NAME_PATTERN.test(req.queue)) throw new ValidationError("invalid queue name");
    if (!req.name || !NAME_PATTERN.test(req.name)) throw new ValidationError("invalid job name");
    if (req.priority !== undefined && (!Number.isInteger(req.priority) || Math.abs(req.priority) > MAX_PRIORITY)) {
      throw new ValidationError(`priority must be an integer between -${MAX_PRIORITY} and ${MAX_PRIORITY}`);
    }
    // Safe integers only: 1e300 is an integer too, but no database column can hold it.
    if (req.maxAttempts !== undefined && (!Number.isSafeInteger(req.maxAttempts) || req.maxAttempts < 1)) {
      throw new ValidationError("maxAttempts must be a positive integer");
    }
    const out: EnqueueRequest = { ...req };
    if (req.runAt !== undefined) {
      if (!Number.isFinite(req.runAt)) throw new ValidationError("runAt must be a finite timestamp (ms since epoch)");
      out.runAt = wholeMs(req.runAt);
      if (req.runAt < 0 || out.runAt > MAX_RUN_AT) throw new ValidationError(`runAt must be ${RUN_AT_RANGE}`);
    }
    if (req.delayMs !== undefined) out.delayMs = wholeDelay(req.delayMs, "delayMs");
    if (req.backoff) {
      const b: Record<string, unknown> = { ...req.backoff };
      for (const key of ["delayMs", "stepMs", "baseMs", "maxMs"]) {
        if (key in b) b[key] = wholeDelay(b[key], `backoff.${key}`);
      }
      out.backoff = b as unknown as EnqueueRequest["backoff"];
    }
    if (req.timeoutMs !== undefined) {
      out.timeoutMs = wholeDelay(req.timeoutMs, "timeoutMs");
      if (out.timeoutMs > MAX_TIMEOUT_MS) throw new ValidationError(`timeoutMs must be at most ${MAX_TIMEOUT_MS} (about 24.8 days)`);
    }
    // Whether an absolute deadline is later than now and the run time is checked with the job (newJob).
    Object.assign(out, checkDeadline(req));
    if (req.uniqueKey !== undefined && (req.uniqueKey.length === 0 || req.uniqueKey.length > 256)) {
      throw new ValidationError("uniqueKey must be 1-256 characters");
    }
    // PostgreSQL can't store NUL in text, so no backend accepts it.
    if (req.uniqueKey?.includes("\0")) throw new ValidationError("uniqueKey must not contain NUL characters");
    if (req.group !== undefined) {
      if (typeof req.group !== "string" || req.group.length > MAX_GROUP_LENGTH) throw new ValidationError(`group must be a string of at most ${MAX_GROUP_LENGTH} characters`);
      if (req.group.includes("\0")) throw new ValidationError("group must not contain NUL characters");
    }
    // null, like absent, is no group.
    if (req.concurrencyKey !== undefined && req.concurrencyKey !== null) checkConcurrencyKey(req.concurrencyKey);
    checkJsonSize(req.payload, "payload", this.config.maxPayloadBytes);
    // In the one form the store takes (sorted, no duplicates); none is the same as an empty list.
    // How many is the tenant's quota (maxLabelsPerJob: 429), checked where the job is stored.
    if (req.requiredLabels !== undefined) out.requiredLabels = normalizeLabels(req.requiredLabels, "requiredLabels", Number.POSITIVE_INFINITY);
    out.tags = jobTags(req.tags);
    return { req: out, deps: parseDependencies(req.dependsOn) };
  }
}

/** A batch's name: 1-256 characters, without NUL (no backend stores it). */
function checkBatchName(name: unknown): string {
  if (typeof name !== "string" || name.trim().length === 0 || name.length > 256) throw new ValidationError("batch name must be 1-256 characters");
  if (name.includes("\0")) throw new ValidationError("batch name must not contain NUL characters");
  return name;
}

/**
 * A deadline as given to enqueue or retry, checked and rounded to whole milliseconds: relative or
 * absolute, not both (unlike delayMs and runAt, where runAt wins: a deadline given twice is more
 * likely a mistake than a default being overridden). expireAfterMs 0 is allowed: no deadline.
 */
function checkDeadline(d: { expireAfterMs?: number; expiresAt?: number }): { expireAfterMs?: number; expiresAt?: number } {
  if (d.expireAfterMs !== undefined && d.expiresAt !== undefined) throw new ValidationError("give expireAfterMs or expiresAt, not both");
  if (d.expireAfterMs !== undefined) return { expireAfterMs: wholeDelay(d.expireAfterMs, "expireAfterMs") };
  if (d.expiresAt !== undefined) {
    if (typeof d.expiresAt !== "number" || !Number.isFinite(d.expiresAt)) throw new ValidationError("expiresAt must be a finite timestamp (ms since epoch)");
    const expiresAt = wholeMs(d.expiresAt);
    if (d.expiresAt < 0 || expiresAt > MAX_RUN_AT) throw new ValidationError(`expiresAt must be ${RUN_AT_RANGE}`);
    return { expiresAt };
  }
  return {};
}

/** A group's queue and key as every group call takes them: a valid queue name, and a valid key. */
function checkGroupOf(queue: string, concurrencyKey: string): void {
  if (typeof queue !== "string" || !NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
  checkConcurrencyKey(concurrencyKey);
}

function parseDependencies(raw: DependencyInput[] | undefined): { jobId: string; onFailure: FailurePolicy }[] {
  if (raw === undefined) return [];
  if (!Array.isArray(raw)) throw new ValidationError("dependsOn must be an array");
  if (raw.length > MAX_DEPENDENCIES) throw new ValidationError(`a job can have at most ${MAX_DEPENDENCIES} dependencies`);
  const seen = new Set<string>();
  return raw.map((entry) => {
    const dep = typeof entry === "string" ? { jobId: entry } : entry;
    if (typeof dep !== "object" || dep === null || typeof dep.jobId !== "string" || dep.jobId.length === 0) {
      throw new ValidationError("each dependency must be a job id or {jobId, onFailure}");
    }
    const onFailure = dep.onFailure ?? "fail";
    if (!FAILURE_POLICIES.includes(onFailure)) {
      throw new ValidationError(`onFailure must be one of ${FAILURE_POLICIES.join(", ")}`);
    }
    if (seen.has(dep.jobId)) throw new ValidationError(`dependency ${dep.jobId} is listed twice`);
    seen.add(dep.jobId);
    return { jobId: dep.jobId, onFailure };
  });
}

/**
 * Whether no line can be added to a job's log (attempt undefined) or to one attempt's: the job is
 * finished, or the attempt is over (a later one exists, or it is the latest and the job isn't
 * running). `attempts` were read before `job` (see Conveyor.jobLogs).
 */
function logOver(job: Job, attempt: number | undefined, attempts: JobLogAttempt[]): boolean {
  if (TERMINAL_STATES.includes(job.state)) return true;
  if (attempt === undefined) return false;
  const latest = attempts.reduce((n, a) => Math.max(n, a.attempt), 0);
  return attempt < latest || (attempt === latest && job.state !== "active");
}
