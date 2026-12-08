import { ConflictError, NotFoundError, QueuePausedError, QuotaExceededError, ValidationError } from "./errors.js";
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
  Job,
  LinkedJob,
  JobFilter,
  Page,
  QueueSettings,
  QueueStats,
} from "./types.js";
import { BATCH_STATES, FAILURE_POLICIES, LIBRARY_ACTOR, type AuditActor } from "./types.js";
import { assertUpToDate } from "../storage/migrate.js";
import type { InsertOptions, JobTransition, QueuePatch, SystemStore, TenantStore } from "../storage/store.js";
import { DEFAULT_TENANT, type TenantId } from "./tenant.js";
import { systemClock, type Clock } from "../util/clock.js";
import { jobId } from "../util/ids.js";
import { DEFAULT_BACKOFF } from "../util/backoff.js";
import { checkJsonSize, NAME_PATTERN } from "../util/validate.js";
import { normalizeTraceparent } from "../util/traceparent.js";
import type { Json } from "../util/json.js";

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

export { MAX_DEPENDENCIES, MAX_FLOW_JOBS } from "./flow.js";

/** Largest page of GET /v1/jobs/:id/dependencies. */
const MAX_DEPENDENCY_PAGE = 500;

/**
 * Latest run time a job can have: the last instant whose ISO-8601 form has a four-digit year
 * (the API renders times that way). Earliest is the Unix epoch.
 */
export const MAX_RUN_AT = Date.UTC(9999, 11, 31, 23, 59, 59, 999);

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
      options,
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
    return {
      tenantId: this.tenant,
      id: jobId(now),
      queue: req.queue,
      name: req.name,
      payload: req.payload ?? null,
      state: blocked ? "blocked" : runAt > now ? "delayed" : "waiting",
      priority: req.priority ?? 0,
      attempts: 0,
      maxAttempts: req.maxAttempts ?? queue.defaultMaxAttempts,
      backoff: req.backoff ?? DEFAULT_BACKOFF,
      timeoutMs: req.timeoutMs ?? 0,
      runAt,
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
      scheduleId: req.scheduleId ?? null,
      flowId: null,
      flowKey: null,
      terminatedBy: null,
      // Kept only if valid: an invalid traceparent is ignored, not an error.
      traceparent: normalizeTraceparent(req.traceparent),
      batchId: null,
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
      const job = { ...this.newJob(checked.get(key)!, queue, now, blocked.has(key)), flowId, flowKey: key };
      ids.set(key, job.id);
      jobs.push(job);
    }
    const dependencies: DependencyEdge[] = plan.edges.map((e) => ({
      childId: ids.get(e.childKey)!,
      parentId: "key" in e.parent ? ids.get(e.parent.key)! : e.parent.jobId,
      onFailure: e.onFailure,
    }));
    const { events } = await this.store.insertFlow({
      id: flowId,
      jobs,
      dependencies,
      events: jobs.map((job) => ({ jobId: job.id, type: "enqueued", data: { state: job.state, flowId }, at: now })),
    });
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
   * Re-run a dead or cancelled job from scratch. Checked and applied in one step: of two
   * concurrent retries, one requeues the job and the other gets a ConflictError. A job whose
   * unique key a newer unfinished job holds is refused (ConflictError) until that job finishes.
   * Dependents that were cancelled because it failed come back too, blocked until it finishes.
   */
  async retry(id: string): Promise<Job> {
    const res = await this.store.retryJob(id, this.clock.now());
    if (!res) {
      const job = await this.getJob(id);
      throw new ConflictError(`only dead or cancelled jobs can be retried (job is ${job.state})`);
    }
    this.publish(res.events);
    return res.job;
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
      createdAt: now,
      updatedAt: now,
    };
  }

  /**
   * Change some of a queue's settings. One store call (KB-28): the current settings are read,
   * patched, checked and written in one transaction, so a change made at the same moment by
   * another request or process is kept; only the given settings are written. queue.paused and
   * queue.resumed are published when `paused` was given and changed. The change is audited in the
   * same transaction (a pause or a resume on its own as such; anything else as an update).
   */
  async updateQueue(
    name: string,
    patch: QueuePatch,
    /** Who is making the change, for the audit log (default: code using the library). */
    actor: AuditActor = LIBRARY_ACTOR,
  ): Promise<QueueSettings> {
    if (!NAME_PATTERN.test(name)) throw new ValidationError("invalid queue name");
    const keys = Object.keys(patch).filter((k) => patch[k as keyof QueuePatch] !== undefined);
    const action = keys.length === 1 && keys[0] === "paused" ? (patch.paused ? "queue.pause" : "queue.resume") : "queue.update";
    const now = this.clock.now();
    const { after, events } = await this.store.updateQueue(name, patch, now, { actor, action, targetId: name, at: now });
    this.publish(events);
    return after;
  }

  pause(name: string, actor?: AuditActor) {
    return this.updateQueue(name, { paused: true }, actor);
  }

  resume(name: string, actor?: AuditActor) {
    return this.updateQueue(name, { paused: false }, actor);
  }

  async queueStats(name: string): Promise<QueueStats> {
    const settings = await this.queueSettings(name);
    return {
      ...settings,
      counts: await this.store.countJobs(name),
      oldestWaitingAt: await this.store.oldestWaiting(name),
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
   * Check a request. Returns it with its times (delayMs, runAt, timeoutMs, backoff) rounded to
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
    if (req.uniqueKey !== undefined && (req.uniqueKey.length === 0 || req.uniqueKey.length > 256)) {
      throw new ValidationError("uniqueKey must be 1-256 characters");
    }
    // PostgreSQL can't store NUL in text, so no backend accepts it.
    if (req.uniqueKey?.includes("\0")) throw new ValidationError("uniqueKey must not contain NUL characters");
    checkJsonSize(req.payload, "payload", this.config.maxPayloadBytes);
    return { req: out, deps: parseDependencies(req.dependsOn) };
  }
}

/** A batch's name: 1-256 characters, without NUL (no backend stores it). */
function checkBatchName(name: unknown): string {
  if (typeof name !== "string" || name.trim().length === 0 || name.length > 256) throw new ValidationError("batch name must be 1-256 characters");
  if (name.includes("\0")) throw new ValidationError("batch name must not contain NUL characters");
  return name;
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
