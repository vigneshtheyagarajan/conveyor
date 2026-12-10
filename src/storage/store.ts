import type {
  ApiToken,
  Batch,
  BatchCallback,
  BatchState,
  Dependency,
  DependencyEdge,
  Job,
  JobEvent,
  JobFilter,
  FlowOutcome,
  GroupLimit,
  GroupGauges,
  HeldBack,
  JobState,
  LinkedJob,
  Page,
  QueueCounts,
  QueueRetention,
  QueueSettings,
  ArchivedJob,
  ReplayFilter,
  Schedule,
  SystemToken,
  Webhook,
  WebhookDelivery,
  AuditAction,
  AuditEntry,
  AuditInput,
  GroupStatus,
  NewWorker,
  WorkerRecord,
  WorkerStatus,
  BulkAction,
  BulkFilter,
  BulkSkips,
  BreakerControl,
  BreakerSettings,
  BreakerState,
} from "../core/types.js";
import { JOB_STATES, type Unscoped } from "../core/types.js";
import type { RecordedEvent, WorkerReleaseReason } from "../core/events.js";
import type { MetricSample } from "../metrics/fold.js";
import type { RetryDeadline } from "./shared.js";
import type { QueueHoursInput } from "../core/hours.js";
import type { NewTenant, QuotaDefaults, Tenant, TenantId, TenantJobLogCaps, TenantQuotas, TenantStatus, TenantUsage } from "../core/tenant.js";
import type { MigrationStatus } from "./migrate.js";
import type { RetentionKey } from "./shared.js";
import type { Json } from "../util/json.js";
import type { JobLogAppendResult, JobLogAttempt, JobLogCaps, JobLogInput, JobLogPage, JobLogPruneLimits, JobLogPruneResult, JobLogQuery, JobLogSummary, JobLogUsage } from "../core/job-logs.js";

export interface ClaimParams {
  queues: string[];
  /**
   * The claiming worker. A job with requiredLabels is claimed only by a worker registered under
   * this id (in the claim's tenant) with every one of those labels, read from the registry in the
   * claim's own statement. An unregistered worker claims only jobs that require no labels.
   */
  workerId: string;
  leaseToken: string;
  leaseExpiresAt: number;
  now: number;
  /**
   * Queues to leave out of this claim (e.g. out of tokens of an extra per-process limiter). Rate
   * limits themselves need nothing here: claimNext enforces them.
   */
  exclude?: string[];
}

/** Columns of a schedule to change; everything else is left as it is. */
export type SchedulePatch = Partial<Omit<Schedule, "id" | "createdAt" | "tenantId">>;

export interface FireScheduleParams {
  scheduleId: string;
  /** The slot to fire, and the cron and timezone it came from, as read. */
  slot: number;
  cron: string;
  timezone: string;
  /** The slot after this one. */
  nextRunAt: number;
  now: number;
  /** The job to enqueue for the slot (in the schedule's tenant). */
  job: Unscoped<Job>;
}

/**
 * fired: the job was enqueued and the schedule moved to the next slot.
 * skipped: overlap is "skip" and a run is unfinished, so nothing was enqueued; the schedule still
 *   moved to the next slot.
 * stale: nothing changed. The slot was fired already (by another process), or the schedule was
 *   disabled, retimed or deleted since it was read.
 */
/** "quota": the slot is passed over (the schedule moves on) because the tenant is at a job quota. */
export type FireOutcome = "fired" | "skipped" | "stale" | "quota";

/** Options of the transitions that count an outcome for a circuit breaker (completeJob, scheduleRetry, markDead). */
export interface TransitionOptions {
  /**
   * The cap on a tenant's queue labels (config.metricsMaxQueues) for the probe outcome it may add to
   * conveyor_breaker_probes_total. Default DEFAULT_MAX_QUEUE_LABELS.
   */
  metricsMaxQueues?: number;
}

export interface MarkDeadOptions extends TransitionOptions {
  /**
   * The job failed for reasons of its own (UnrecoverableError, or a worker's `unrecoverable`): the
   * queue's circuit breaker doesn't count it.
   */
  unrecoverable?: boolean;
}

export interface ExpireLeaseParams {
  id: string;
  /** The lease as it was read. Nothing changes unless the job still has exactly this lease. */
  leaseToken: string | null;
  leaseExpiresAt: number;
  now: number;
  /** Stored as the job's last error. */
  error: string;
  /** When to retry (the job goes to delayed), or null: out of attempts, the job goes to dead. */
  retryAt: number | null;
  /** Data for the "lease_expired" event. */
  event: Json;
}

export interface NewJobEvent {
  jobId: string;
  type: string;
  data: Json | null;
  at: number;
}

/** A flow to insert: its jobs in dependency order, their edges and history entries. */
export interface NewFlow {
  id: string;
  /** Every job has `flowId` = `id` and a `flowKey` unique in the flow. */
  jobs: Unscoped<Job>[];
  dependencies: DependencyEdge[];
  events: NewJobEvent[];
}

/**
 * Every method that changes jobs or queues records its events (RecordedEvent) in the same
 * transaction as the change, and returns them in `events`, in the order they were recorded.
 * Callers publish exactly these on the EventBus once the call returned. A call that changed
 * nothing (refused, lost lease, rolled back) records none. Each event carries the tenant it is
 * about (the log's tenant_id).
 */
export interface Recorded {
  events: RecordedEvent[];
}

/** What cancelling a flow changed. */
export interface FlowCancellation extends Recorded {
  /** The flow's jobs that were unfinished, now cancelled. */
  jobs: JobTransition[];
  /** Jobs outside the flow that depend on them, settled by their policies. */
  dependents: JobTransition[];
  /** Verdicts recorded: this flow's flow.failed (unless it had one), and any other flow finished by the cascade. */
  flowOutcomes: FlowOutcome[];
}

/** One job's state change. */
export interface JobTransition {
  /** The job after the change. */
  job: Job;
  from: JobState;
  /** For a job leaving `blocked`: how long it was blocked, in ms. */
  blockedMs?: number;
  /**
   * For a change made because of another job (a dependent unblocked, cancelled or brought back
   * by a retry): that job's id. Null when nothing specific caused it (e.g. the reconcile sweep).
   */
  cause: string | null;
}

/** The result of a transition: the job it was asked for, and what happened to its dependents. */
/** What previewBulk found: nothing is changed. */
export interface BulkPreview {
  /** Matching jobs, counted up to the cap; with `more`, more than `count` (the cap) match. */
  count: number;
  more: boolean;
  /** The newest matching jobs. */
  sample: Job[];
}

/** The next jobs a bulk action would act on (bulkCandidates), as they were when matched. */
export interface BulkCandidates {
  /** Newest first, at most the limit asked for. */
  jobs: Job[];
  /** More jobs matched, below the last of these. */
  more: boolean;
}

export interface ApplyBulkParams {
  action: BulkAction;
  filter: BulkFilter;
  /** From bulkCandidates, in its order (newest first): each is acted on only if unchanged since. */
  candidates: Job[];
  /** Whether bulkCandidates found more than these. */
  moreMatched: boolean;
  /**
   * The most jobs the call may change: the candidates changed and the dependents changed with
   * them. The next candidate isn't started once this many have changed.
   */
  cap: number;
  now: number;
  /** Written once, with the outcome (counts) added to its details, in the call's transaction. */
  audit: AuditInput;
}

export interface BulkApplyResult extends Recorded {
  /** Candidates changed. */
  changed: number;
  /** Other jobs changed as their consequence (dependents cancelled, revived or released). */
  dependents: number;
  /** Candidates left alone, by reason. */
  skipped: BulkSkips;
  /** How many candidates were decided, from the first; the others are left for the next call. */
  processed: number;
  /** Why candidates were left: the cap was reached, or a retry would go past the tenant's job quota. */
  stoppedBy: "cap" | "quota" | null;
  /** More jobs may match: candidates left, or more matched than were taken. */
  more: boolean;
}

/** A change of a job's tags (addJobTags, removeJobTags). Empty `added` and `removed`: nothing changed, nothing recorded. */
export interface TagChangeResult extends Recorded {
  /** The job with its tags after the change. */
  job: Job;
  /** The tags the change added (the job didn't have them), in the order given. */
  added: string[];
  /** The tags the change removed (the job had them). */
  removed: string[];
}

export interface TransitionResult extends Recorded {
  job: Job;
  from: JobState;
  /** Dependents changed as a consequence, in the order they changed. */
  dependents: JobTransition[];
  /** Flow verdicts this transition recorded (at most one per flow, ever). */
  flowOutcomes: FlowOutcome[];
}

/** What the reconcile sweep changed. */
export interface ReconcileResult extends Recorded {
  jobs: JobTransition[];
  flowOutcomes: FlowOutcome[];
}

/** What insertJobs stored. */
export interface InsertResult extends Recorded {
  /**
   * For each job passed in, the job now holding its place: the job itself if it was inserted,
   * otherwise the unfinished job that holds its queue and unique key.
   */
  jobs: Job[];
  /** Jobs with dependencies that were settled in the insert's transaction (see insertJobs). */
  settled: JobTransition[];
}

/** What insertFlow stored: the jobs released at once (their dependencies had all completed). */
export interface InsertFlowResult extends Recorded {
  settled: JobTransition[];
}

/**
 * A batch to create (createBatch), with the jobs created with it. Every job has `batchId` = `id`
 * and no unique key; they are inserted like insertJobs' (their history and dependency edges too).
 */
export interface NewBatch {
  id: string;
  name: string;
  metadata: Json;
  /** Keep it open, so that addBatchJobs can add jobs until closeBatch. False: closed at once (running). */
  open: boolean;
  /** The job to enqueue each time it finishes (see BatchCallback); null or absent for none. */
  callback?: BatchCallback | null;
  createdAt: number;
  /** The deployment's defaults of the batch quotas, for a tenant that sets none of its own. */
  quotaDefaults?: QuotaDefaults;
  /** Written in the same transaction. */
  audit?: AuditInput;
  jobs: Unscoped<Job>[];
  events: NewJobEvent[];
  dependencies?: DependencyEdge[];
}

/** What createBatch or addBatchJobs stored. */
export interface BatchInsertResult extends Recorded {
  /** The batch as the transaction left it (its counts include the new jobs). */
  batch: Batch;
  /** The jobs inserted, as they are now (a job settled at once is returned settled). */
  jobs: Job[];
  /** Jobs with dependencies that were settled in the same transaction. */
  settled: JobTransition[];
}

/** Options of addBatchJobs. */
export interface BatchAddOptions {
  /** The deployment's defaults of the batch quotas (see NewBatch). */
  quotaDefaults?: QuotaDefaults;
}

/** Options of a whole-batch cancel or retry. */
export interface BatchOperation {
  /** The most jobs it may change (cancel or retry) itself; more, and it is refused, changing nothing. */
  limit: number;
  /** Written in the same transaction. */
  audit?: AuditInput;
}

/** What cancelBatch changed. */
export interface BatchCancellation extends Recorded {
  /** The batch as the transaction left it: finished, as cancelled. */
  batch: Batch;
  /** Its jobs that were unfinished, now cancelled. */
  jobs: JobTransition[];
  /** Jobs outside it that depend on them, settled by their policies. */
  dependents: JobTransition[];
  flowOutcomes: FlowOutcome[];
}

/** What retryBatch changed. */
export interface BatchRetry extends Recorded {
  /** The batch as the transaction left it (running again, unless it was still open). */
  batch: Batch;
  /** Its dead and cancelled jobs, now waiting (or blocked, on an unfinished dependency). */
  jobs: JobTransition[];
  /** Jobs brought back with them (cancelled because of them), as retryJob does. */
  dependents: JobTransition[];
}

/** A batch's state change made by a call (closeBatch). */
export interface BatchTransition {
  batch: Batch;
  from: BatchState;
}

/** Options of insertJobs. */
export interface InsertOptions {
  /**
   * The deployment's default maxLabelsPerJob (config.maxLabelsPerJob), for a tenant without its
   * own: a job requiring more labels than the tenant's limit is refused (QuotaExceededError),
   * and nothing of the call is stored.
   */
  defaults?: Partial<QuotaDefaults>;
  /**
   * The jobs are a manual run of this schedule (Scheduler.trigger): record schedule.fired for
   * each inserted job of it, in the same transaction.
   */
  firedSchedule?: string;
}

export interface WorkerSweepParams {
  now: number;
  /** A worker whose last heartbeat is more than this before `now` is stale (config.workerTimeoutMs). */
  timeoutMs: number;
  /** The most workers changed, and the most jobs released, by one call (one batch). */
  limit: number;
}

/** A job the worker sweep took from its worker, with what that changed. */
export interface WorkerRelease {
  /** The job after the release: waiting (attempts left) or dead. It keeps workerId: the worker it was taken from. */
  job: Job;
  from: JobState;
  /** The worker it was taken from. */
  workerId: string;
  /** worker_stale: the worker stopped sending heartbeats. drain_deadline: it was draining and didn't finish by its deadline. */
  reason: WorkerReleaseReason;
  /** For a job that died: its dependents settled, as any dead job's are. */
  dependents: JobTransition[];
  flowOutcomes: FlowOutcome[];
}

/** A worker as a registry change left it, and the event the change recorded (worker.registered, ...). */
export interface WorkerChange extends Recorded {
  worker: WorkerRecord;
}

/** How a registration is held to the tenant's quota, and audited (TenantStore.registerWorker). */
export interface WorkerRegisterOptions {
  /** The deployment's default maxWorkers (config.maxWorkers), for a tenant without its own. */
  defaults?: Partial<QuotaDefaults>;
  audit?: AuditInput;
}

/** Which workers findWorkers returns, and the page. */
export interface WorkerFilter {
  state?: WorkerStatus;
  /** Only workers that have this label. */
  label?: string;
  /** A worker id: the page starts after it (from nextCursor). */
  cursor?: string;
  limit?: number;
}

/** What one batch of the worker sweep did. */
export interface WorkerSweep extends Recorded {
  /** Workers this batch marked stale. */
  stale: WorkerRecord[];
  /** Draining workers this batch marked left: their jobs had all finished, or their deadline had passed. */
  left: WorkerRecord[];
  /** Jobs this batch took from stale or left workers (changed now or before), by id. */
  released: WorkerRelease[];
}

/** The job a claim leased. */
export interface ClaimResult extends Recorded {
  job: Job;
}

/** What one tenant's claims in this process ran into, since these counts were last taken. */
export interface ClaimCounts {
  /** Claims that got no job while a queue they named was out of rate-limit tokens, with jobs due. */
  throttled: number;
  /** Claims that passed over at least one group at its per-group limit, by the limit. */
  groupSkipped: { concurrency: number; rate: number };
}

/**
 * Counts of what this process's claims ran into, by tenant, kept in memory: counting them in the
 * database would be a write on every claim, and a throttled poll writes nothing at all. A
 * ClaimStatsFlusher adds them to metric_samples every few seconds and starts them again from 0
 * (docs/fairness.md, src/metrics/claim-stats.ts).
 */
export type ClaimStats = Map<TenantId, ClaimCounts>;

/** The delayed jobs promoteDelayed made waiting. */
export interface PromoteResult extends Recorded {
  jobs: Job[];
}

/** What an expiry sweep (expireOverdue) changed. */
export interface ExpireResult extends Recorded {
  /** The jobs it expired (each with the state it left: waiting or delayed), deadline first. */
  jobs: JobTransition[];
  /** Their dependents, settled by their policies (an expired dependency counts as failed). */
  dependents: JobTransition[];
  /** Verdicts of the flows those dependents finished. */
  flowOutcomes: FlowOutcome[];
}

export interface FireResult extends Recorded {
  outcome: FireOutcome;
}

/** The queue settings updateQueue can change. Only the given ones are written. */
export type QueuePatch = Partial<
  Pick<QueueSettings, "concurrency" | "rateLimitMax" | "rateLimitIntervalMs" | "defaultMaxAttempts" | "paused" | "groupConcurrency" | "groupRateLimitMax" | "groupRateLimitIntervalMs" | "agingMs" | "defaultExpireAfterMs">
> & {
  /**
   * The circuit breaker: settings to change (the others are kept; a queue without a breaker gets
   * DEFAULT_BREAKER's for those not given, and starts closed), or null to turn it off (its state
   * is deleted).
   */
  breaker?: Partial<BreakerSettings> | null;
  /**
   * An operator's action on the breaker, applied after `breaker`: `force_open` holds it open
   * (counting nothing) until `reset`; `reset` closes it with an empty window and the cool-down back
   * at its start. Refused (ValidationError) for a queue without a breaker.
   */
  breakerControl?: BreakerControl;
  /**
   * The queue's hours: replaces them as a whole (checked and normalized by parseQueueHours); null
   * removes them.
   */
  hours?: QueueHoursInput | null;
};

/** Options of updateQueue. */
export interface UpdateQueueOptions {
  /**
   * The most queues with a circuit breaker the tenant may have (config.breakerMaxQueues; default
   * DEFAULT_BREAKER_MAX_QUEUES). A patch that turns one on past it is refused with a ConflictError,
   * changing nothing. Counted in the same transaction, after the write (PostgreSQL: under the
   * tenant's row lock, so that two at once can't both take the last slot). Changing, forcing,
   * resetting or turning off an existing breaker is never refused by it.
   */
  breakerMaxQueues?: number;
}

/** The retention limits updateQueueRetention can change. undefined: leave it; null: fall back (QueueRetention). */
export type QueueRetentionPatch = Partial<QueueRetention>;

/** A queue's retention limits before and after updateQueueRetention (all null when none were stored). */
export interface QueueRetentionUpdate {
  before: QueueRetention;
  after: QueueRetention;
}

/** One replay batch's input (TenantStore.replayDeadJobs). */
export type ReplayParams = {
  queue: string;
  filter: ReplayFilter;
  /** Start after this one (the previous batch's `last`). */
  after?: RetentionKey;
  /** Jobs examined at most. */
  limit: number;
  now: number;
  /** Do it all, report it, then roll the transaction back: nothing changes (a replay's dry run). */
  dryRun?: boolean;
} & BatchAudit;

/**
 * A batch's audit entry, written in the batch's own transaction with what it did merged into its
 * details: so no committed batch is ever without its entry. Not written for a batch that examined
 * nothing, unless `auditIfEmpty` (a call's first batch: every call has an entry).
 */
export interface BatchAudit {
  audit?: AuditInput;
  auditIfEmpty?: boolean;
}

/** A purge's input (TenantStore.purgeDeadJobs): one transaction, all or nothing. */
export interface PurgeParams {
  queue: string;
  filter: ReplayFilter;
  /** The confirmed count: refused unless exactly this many would be deleted. */
  expect: number;
  /** Refused if more than this many would be deleted. */
  max: number;
  /** Written in the purge's transaction, its details with `deleted` and `kept` added. */
  audit?: AuditInput;
}

/** TenantStore.purgeArchive's input: as PurgeParams, for the entries archived before `archivedBefore`. */
export interface ArchivePurgeParams {
  queue: string;
  archivedBefore?: number;
  expect: number;
  max: number;
  audit?: AuditInput;
}

/** What a purge deleted, and (dead jobs) kept because an unfinished job depends on them. */
export interface PurgeDone {
  deleted: number;
  kept: number;
}

/** What one replay batch did. `events` are the retries' (published by the caller). */
export interface ReplayBatch extends Recorded {
  replayed: Job[];
  skipped: { jobId: string; error: string }[];
  /** Jobs examined: replayed, skipped for a refusal, or found no longer dead (not the one at the quota). */
  examined: number;
  /** The last job examined; undefined if none was. */
  last: RetentionKey | undefined;
  /** No more matching dead jobs after `last`. */
  exhausted: boolean;
  /** Stopped at the tenant's job quota: that job is in `skipped`, and `last` is the one before it. */
  quotaReached: boolean;
}

/** One queue's retention usage (TenantStore.retentionUsage). */
export interface QueueRetentionUsage {
  queue: string;
  counts: QueueCounts;
  archived: number;
  oldestFinishedAt: number | null;
  oldestDeadAt: number | null;
}

/** What a retention pass did: jobs deleted (archived ones included), and of those, archived. */
export interface RetentionResult {
  deleted: number;
  archived: number;
}

/**
 * The global retention, for queues that don't set their own (null in QueueRetention): ms after
 * finishing that a job of each state is deleted; 0 keeps them.
 */
export interface RetentionDefaults {
  completedMaxAgeMs: number;
  cancelledMaxAgeMs: number;
  deadMaxAgeMs: number;
}

/** A queue's settings before and after updateQueue (before: undefined if it had none stored). */
export interface QueueUpdate extends Recorded {
  before: QueueSettings | undefined;
  after: QueueSettings;
}

/** Which group limits listGroupLimits returns: one queue's (or every queue's), a page at a time. */
export interface GroupLimitFilter {
  queue?: string;
  cursor?: string;
  limit?: number;
}

/**
 * A group limit set by setGroupLimit: the one it replaced (undefined: the group had none) and the
 * one stored now, with the events recorded (group.limit_set).
 */
export interface GroupLimitUpdate extends Recorded {
  before: GroupLimit | undefined;
  after: GroupLimit;
}

/** What deleteGroupLimit removed (undefined: the group had no limit; nothing was recorded). */
export interface GroupLimitRemoval extends Recorded {
  removed: GroupLimit | undefined;
}

/** An event as read back from the log. `data` is its JSON (eventRow in shared.ts). */
export interface StoredEvent {
  tenantId: TenantId;
  id: number;
  position: number | null;
  uid: string;
  type: string;
  jobId: string | null;
  queue: string | null;
  flowId: string | null;
  orderKey: string;
  data: Json;
  traceparent: string | null;
  at: number;
}

/**
 * The schema version every backend's migrations end at. A version means the same logical schema
 * (tables, columns, constraints) in every backend, so a migration that changes it is added to each
 * backend's list in the same change, and this number goes up by one. `migrate()` returns it.
 */
export const SCHEMA_VERSION = 42;

/** A reader of the event log that keeps its place in the log (its cursor) in the database. */
export interface EventConsumer {
  /**
   * The tenant the consumer reads: it is handed only that tenant's events. "" for a consumer of
   * every tenant's (the metrics folder), which only the root store can register.
   */
  tenantId: TenantId | "";
  name: string;
  /** The position of the last event it has processed. */
  position: number;
  updatedAt: number;
}

/**
 * What a consumer writes along with moving its cursor: applied in the same transaction, so either
 * both happen or neither does (the webhook fan-out's deliveries, the metrics folder's increments).
 */
export interface ConsumerWrites {
  deliveries?: WebhookDelivery[];
  /** Increments of the folded metrics (src/metrics/fold.ts), each for the tenant of its event. */
  metrics?: MetricIncrements;
}

/** Increments to add to metric_samples, with the cap on distinct queue labels (capQueues). */
export interface MetricIncrements {
  samples: MetricSample[];
  maxQueues: number;
}

/**
 * What consumeEvents did. `consumed`: these events (possibly none: caught up) were handed to the
 * consumer, its writes stored and its cursor moved to `position`, in one transaction. `busy`:
 * another process holds the consumer's cursor right now (PostgreSQL; SQLite waits instead).
 */
export type ConsumeResult = { status: "consumed"; events: StoredEvent[]; position: number } | { status: "busy" };

/** The state of the event log, for gauges and warnings. */
export interface EventLogStats {
  /** Rows in the log. */
  rows: number;
  /** Rows still without a position (PostgreSQL, until sequenced). */
  unsequenced: number;
  /** When the oldest of those was written; null if none. */
  oldestUnsequencedAt: number | null;
  /** The last position given (0 if none ever was). */
  lastPosition: number;
  /** The lowest position still in the log; null if no sequenced row is left. */
  oldestPosition: number | null;
  /**
   * Each consumer with its backlog: the events it has not processed yet (sequenced after its
   * cursor, plus every unsequenced one), and when the oldest of them was written.
   */
  consumers: (EventConsumer & { backlog: number; oldestUnprocessedAt: number | null })[];
}

/** What pruneEvents deleted, and what is left. */
export interface PruneResult {
  /** Processed events older than the retention window that were deleted. */
  expired: number;
  /** Processed events deleted, although younger than the window, because the log was over its row cap. */
  trimmed: number;
  /** Rows left. */
  rows: number;
  /** Rows left above the cap: unprocessed events, which are never deleted. 0 if within it (or no cap). */
  overCap: number;
}

/** Called when another process may have written events (PostgreSQL NOTIFY; a hint only). */
export interface EventWatchHandlers {
  onEvents(): void;
  /** Hints may have been missed (the connection was lost and is back). */
  onReconnect?(): void;
}

export interface ClaimDeliveriesParams {
  now: number;
  limit: number;
  leaseMs: number;
  leaseToken: string;
  /** webhookMaxAttempts: a delivery with this many attempts is not claimed again. */
  maxAttempts: number;
}

/** The event consumer of a webhook: its cursor in the event log. */
export const webhookConsumer = (webhookId: string) => `webhook:${webhookId}`;

/** Called when another process may have made work available. */
export interface QueueWatchHandlers {
  /** Jobs may have become claimable in `queue` of `tenantId` (a hint to look, never data). */
  onWake(queue: string, tenantId: TenantId): void;
  /** Hints may have been missed (the connection was lost and is back): look once, everywhere. */
  onReconnect?(): void;
}

export interface QueueWatch {
  close(): Promise<void>;
}

/**
 * One tenant's view of the store. Every statement binds the tenant: rows of other tenants are
 * never read, changed or returned, and an id (job, flow, schedule, webhook, token) that belongs to
 * another tenant behaves exactly like one that doesn't exist. Rows handed in without a tenant
 * (Unscoped) are written in this one; a row whose tenantId is another tenant's is refused.
 *
 * job_events and webhook_deliveries have no tenant column: each belongs to its job or webhook (a
 * foreign key), whose tenant never changes, and the statements that read or write them reach them
 * through it.
 */
export interface TenantStore {
  readonly tenantId: TenantId;

  // jobs
  /**
   * Insert one job as it is, recording job.enqueued. The database refuses a second unfinished job
   * with the same queue and unique key.
   */
  insertJob(job: Unscoped<Job>, options?: InsertOptions): Promise<RecordedEvent[]>;
  /**
   * Insert jobs, their history entries and their dependency edges in one transaction: either
   * everything is stored or nothing is.
   *
   * Unique keys are checked in the same transaction: a job whose queue and unique key are held
   * by an unfinished job (stored earlier, or earlier in this batch) is not inserted, and its
   * events and dependency edges are dropped. `jobs` has, for each job, the job now holding its
   * place.
   *
   * A job with dependencies must be inserted as `blocked`; it is then settled against its
   * parents' current states in the same transaction (so it may leave `blocked` straight away, at
   * its `updatedAt`) and those changes are returned as `settled`. Throws a ValidationError if a
   * parent doesn't exist and a ConflictError if a `fail` parent is already dead or cancelled.
   */
  insertJobs(jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies?: DependencyEdge[], options?: InsertOptions): Promise<InsertResult>;
  /**
   * Insert a flow in one transaction, like insertJobs, after checking that it is one: every
   * job belongs to it, keys are unique, and `jobs` is in dependency order (each edge between
   * flow jobs points to an earlier job), which also rules out cycles. Nothing is stored if any
   * check fails. Returns the jobs released at once (their dependencies had all completed).
   */
  insertFlow(flow: NewFlow, options?: InsertOptions): Promise<InsertFlowResult>;
  /**
   * Cancel every unfinished job of a flow, and settle their dependents outside the flow, in
   * one transaction. Undefined if the flow has no jobs.
   */
  cancelFlow(flowId: string, now: number): Promise<FlowCancellation | undefined>;
  /** A flow's jobs, in insertion (dependency) order. */
  listFlowJobs(flowId: string): Promise<Job[]>;
  /** The dependencies of a flow's jobs (including ones outside the flow), by child then parent id. */
  listFlowDependencies(flowId: string): Promise<DependencyEdge[]>;
  getJob(id: string): Promise<Job | undefined>;
  /** A job's dependencies (the jobs it waits for), ordered by id. */
  listDependencies(jobId: string): Promise<Dependency[]>;
  /**
   * A job's dependencies with their jobs, ordered by id: all of them, or with `after` and
   * `limit` one page. `visibleOnly` leaves out what a running dependent doesn't see: `ignore`
   * dependencies that ended dead or cancelled (the rule of isVisibleToDependent in
   * core/dependencies.ts).
   */
  listDependencyJobs(jobId: string, opts?: { after?: string; limit?: number; visibleOnly?: boolean }): Promise<LinkedJob[]>;
  /** The jobs that depend on a job, newest first, paged like listJobs. */
  listDependentJobs(jobId: string, page: { cursor?: string; limit?: number }): Promise<Page<LinkedJob>>;
  listJobs(filter: JobFilter): Promise<Page<Job>>;
  countJobs(queue?: string): Promise<QueueCounts>;
  countActive(queue: string): Promise<number>;
  oldestWaiting(queue: string): Promise<number | null>;
  /**
   * A queue's groups (jobs without a group are not one here), in byte order of their names: those
   * with jobs waiting or running, and those served before. One page of at most `limit` (default
   * 50, at most MAX_PAGE) after the group `after`; nextCursor is the last group's name. The
   * limit flags are as a claim at `now` would see them. The work is bounded by the page: at most
   * limit + 1 groups are looked at from each source (one index probe each), then counted.
   */
  listGroups(queue: string, page: { after?: string; limit?: number; now: number }): Promise<Page<GroupStatus>>;
  /**
   * Lease the next job for a worker, atomically: picks the best waiting, due job in `queues`
   * (highest priority, then earliest run_at, then id), skipping paused queues, queues closed by their hours at `now` (after the pause), queues at
   * their concurrency limit and queues with a rate limit and less than one token at `now`,
   * activates it, counts the attempt, takes one token from its queue's bucket (if the queue has a
   * rate limit) and records a "claimed" event. Safe against concurrent claims from any number of
   * connections and processes: a job is leased to one worker at a time, a queue never exceeds its
   * concurrency limit, and its rate limit holds for all of them together (the buckets are in the
   * database: rate_limit_buckets, docs/fairness.md). A claim that leases nothing takes no token.
   *
   * A job whose deadline (expiresAt) is at or before `now` is never claimed: the statement that
   * picks the job and the one that activates it both check it, whether or not the expiry sweep
   * has run.
   *
   * Labels: a job with requiredLabels is passed over unless the worker (ClaimParams.workerId) is
   * registered in this tenant with all of them. The check is a condition of the statement that
   * picks the job, so a job the worker can't take is never leased, even for a moment. A job
   * without requiredLabels is picked exactly as before: the registry isn't read for it.
   *
   * A queue whose circuit breaker is open or forced open is skipped (claimLimit in shared.ts); a
   * half-open breaker's queue is limited to its `probes` active jobs (or its concurrency limit, if
   * lower). Jobs already running are not affected by a breaker opening.
   */
  claimNext(params: ClaimParams): Promise<ClaimResult | undefined>;

  // The worker registry. Each call makes one decision in one statement: a worker's row is never
  // read and then written, so two calls at once (a heartbeat and the sweep, say) can't undo each
  // other. A change of a worker's state records its event (worker.registered, worker.draining,
  // worker.resumed, worker.stale, worker.left) in the same transaction and returns it, for the
  // caller to publish, like job changes; heartbeats record none.
  /**
   * Register a worker, or register it again under the same id (after a restart, or once it was
   * found stale or left): its labels, queues and details are replaced, it is active, and its
   * heartbeat and registration time are `now`. Labels are stored sorted, duplicates dropped.
   * Throws a ValidationError, changing nothing, for an invalid id (1-200 characters, no NUL),
   * label, queue or detail. A worker that takes a new slot (it wasn't active or draining) is held
   * to the tenant's maxWorkers (its own, or `defaults.maxWorkers`), counted in the transaction:
   * over it, QuotaExceededError and nothing changes; one already active or draining is never
   * refused. `audit` is written with the change, in its transaction.
   */
  registerWorker(worker: NewWorker, now: number, opts?: WorkerRegisterOptions): Promise<WorkerChange>;
  /**
   * Record a worker's heartbeat at `now` (a heartbeat never moves it back in time) and return the
   * worker, whose state tells it whether to drain. Undefined, changing nothing, for a worker that
   * isn't registered, is stale or has left: it has to register again.
   */
  heartbeatWorker(id: string, now: number): Promise<WorkerRecord | undefined>;
  /**
   * active -> draining: the worker claims nothing more (the claim refuses it) and keeps its
   * running jobs. `deadline`: when the jobs it still runs then are handed over (sweepWorkers);
   * null or left out: none. A draining worker is returned as it is, with no event (its deadline
   * unchanged: resume it and drain again to change that). Undefined, changing nothing, for a
   * worker that isn't registered, is stale or has left.
   */
  drainWorker(id: string, now: number, opts?: { deadline?: number | null; audit?: AuditInput }): Promise<WorkerChange | undefined>;
  /**
   * draining -> active: back in service, its deadline cleared. An active worker is returned as it
   * is, with no event. Undefined, changing nothing, for a worker that isn't registered, is stale
   * or has left (it has to register again).
   */
  resumeWorker(id: string, now: number, opts?: { audit?: AuditInput }): Promise<WorkerChange | undefined>;
  /**
   * One batch of the worker sweep, in one transaction. Up to `limit` each: active or draining
   * workers whose last heartbeat is more than `timeoutMs` before `now` are marked stale; draining
   * workers (not stale) that have left are marked so: those past their drain deadline, and those
   * with no running job that have heartbeat since the drain began (so a live worker always hears
   * that it is draining before it is found gone); and running jobs of stale or left workers
   * (changed by this call or before) are taken back at once, without waiting for their leases. A
   * taken job's lease ends (its old holder's complete, fail, heartbeat and release change
   * nothing); the attempt its claim counted stays used: with attempts left it is waiting again,
   * from `now`; without, it is dead, and its dependents and flow are settled as for any dead job.
   * Each worker changed gets its event (worker.stale, worker.left); each taken job a history
   * entry, one event (job.released with its reason, or job.dead) and one audit entry
   * (job.stale_release or job.drain_handover, by the system), all in the same transaction.
   *
   * No row is read and then written: which workers change and which jobs are taken is decided by
   * the writes themselves (PostgreSQL: one statement, with the rows locked as they are picked,
   * skipping rows another transaction holds; SQLite: conditional updates in one write
   * transaction). A claim locks its worker's row (PostgreSQL), so a draining worker found with no
   * running job has none, and a heartbeat that commits first keeps its worker; rows in use by
   * another transaction are left for the next batch.
   */
  sweepWorkers(params: WorkerSweepParams): Promise<WorkerSweep>;
  getWorker(id: string): Promise<WorkerRecord | undefined>;
  /** This tenant's workers, every state, by id. */
  listWorkers(): Promise<WorkerRecord[]>;
  /**
   * A page of this tenant's workers, by id, optionally of one state (read through the index of
   * state and id: only the page) or with one label. A label is in no index, so a page with a label
   * filter looks at the next WORKER_LABEL_SCAN workers (of the state, if given) at most: it can be
   * short, even empty, and still have a nextCursor; the list is done when nextCursor is null.
   */
  findWorkers(filter: WorkerFilter): Promise<Page<WorkerRecord>>;
  /** The jobs a worker of this tenant is running (active, leased to its id), by id; at most MAX_PAGE. */
  listWorkerJobs(id: string): Promise<Job[]>;
  /**
   * This tenant's workers by state (every state, 0 for none). Active and draining are exact, read
   * through their index; stale and left, which pile up until retention removes them, are counted
   * through theirs up to GONE_WORKERS_COUNTED each (a bounded read whatever their number).
   */
  countWorkers(): Promise<Record<WorkerStatus, number>>;
  /**
   * Retention: remove up to `limit` stale or left workers that went so before `before` (any of
   * them, in no particular order) and hold no running job; returns their ids. A draining or active worker is never
   * removed. One conditional statement: a worker that registers again at the same moment is kept
   * (PostgreSQL: its row is locked; one held by another transaction is left for the next pass).
   * Their jobs are left as they are (they keep workerId), and nothing is recorded: no job
   * history, no event.
   */
  deleteOldWorkers(before: number, limit: number): Promise<string[]>;
  /**
   * How many of the `limit` newest labelled waiting jobs no active worker can run (the unroutable
   * jobs' count, bounded: read through the index of labelled waiting jobs, never the jobs table).
   */
  countUnroutableJobs(limit: number): Promise<number>;
  /**
   * Waiting jobs that no active worker can run: they require labels, and no active worker of this
   * tenant has all of them (draining, stale and left workers don't count). Newest first, paged by
   * `cursor` (a job id, from nextCursor). Bounded: each call examines at most UNROUTABLE_SCAN such
   * jobs (through an index of labelled waiting jobs, never the whole jobs table), so a page can
   * have fewer than `limit` items and still a nextCursor to go on from. A job in it is claimable
   * by a worker that registers with its labels, at once.
   */
  listUnroutableJobs(page: { cursor?: string; limit?: number }): Promise<Page<Job>>;

  // The lease calls below only change a job that is active *and* holds `leaseToken`. They return
  // false, changing nothing, when the lease is no longer held (expired and requeued, cancelled,
  // finished, or claimed again by another worker).
  extendLease(id: string, leaseToken: string, leaseExpiresAt: number, now: number): Promise<boolean>;
  updateProgress(id: string, leaseToken: string, progress: number, now: number): Promise<boolean>;

  // Circuit breakers (docs/circuit-breaker.md). completeJob counts a success, and scheduleRetry
  // and markDead (unless `unrecoverable`) a failure, for the job's queue's breaker if it has one,
  // in their own transaction; nothing else does (expireLease, releaseLease, cancelJob, retryJob).
  // A probe's outcome is also added to conveyor_breaker_probes_total in that transaction.
  // The breaker's state row is locked for that, after every job row the transition locks.

  // Transitions. Each one checks the state it expects (and, for a leased job, the lease token),
  // then writes the change, its history entry and the effect on dependents in one transaction.
  // It returns undefined, and changes nothing, if the job isn't in that state, doesn't hold that
  // lease, or doesn't exist. Implementations must make the dependent check atomic with the
  // change: two parents finishing at once, in different processes, must not both decide the
  // other is unfinished.

  /** active (holding `leaseToken`) -> completed. Unblocks dependents whose parents have all settled. */
  completeJob(id: string, leaseToken: string, result: Json | null, now: number, opts?: TransitionOptions): Promise<TransitionResult | undefined>;
  /** active (holding `leaseToken`) -> delayed until `runAt`, for another attempt. */
  scheduleRetry(id: string, leaseToken: string, error: string, runAt: number, now: number, opts?: TransitionOptions): Promise<TransitionResult | undefined>;
  /**
   * active (holding `leaseToken`) -> dead, and the dependents' failure policies applied. Every
   * path that ends a job as dead goes through the store's dead transition (the reaper too, in
   * expireLease), so propagation can't be skipped.
   */
  markDead(id: string, leaseToken: string, error: string, now: number, opts?: MarkDeadOptions): Promise<TransitionResult | undefined>;
  /**
   * End an expired lease and record a "lease_expired" event, but only if the job is still active
   * with the same lease token and expiry as when it was read. The job goes to delayed (retry),
   * or to dead, with its dependents settled, when `retryAt` is null. Undefined, changing
   * nothing, if a heartbeat renewed the lease, the job finished, failed or was cancelled, or
   * another reaper already ended the lease (and perhaps a new worker claimed the job).
   */
  expireLease(params: ExpireLeaseParams): Promise<TransitionResult | undefined>;
  /**
   * blocked | delayed | waiting | active -> cancelled, and the dependents' policies applied.
   * Undefined if the job doesn't exist or is not unfinished (the caller tells the two apart).
   */
  cancelJob(id: string, now: number): Promise<TransitionResult | undefined>;
  /**
   * dead | cancelled | expired -> waiting (or blocked, while a dependency is unfinished), attempts
   * reset. Dependents cancelled because of this job come back as blocked, transitively. The job's
   * deadline: `deadline` if given (none, when both are null), otherwise its own (retryDeadline in
   * shared.ts): a relative one counts again from when it becomes runnable; a past absolute one is a
   * ConflictError. Throws a ConflictError if one of the job's own `fail` dependencies is still dead,
   * cancelled or expired, if another unfinished job holds the job's queue and unique key, and a
   * QuotaExceededError at the tenant's maxUnfinishedJobs; a refused retry changes nothing.
   * Undefined if the job doesn't exist or is in another state. `audit` (given with a new deadline:
   * job.deadline) is written in the same transaction, with the job's deadline before and after.
   */
  retryJob(id: string, now: number, deadline?: RetryDeadline, audit?: AuditInput): Promise<TransitionResult | undefined>;
  /** active (holding `leaseToken`) -> waiting without counting the claim: attempts goes down by one (not below 0). */
  releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined>;
  /**
   * waiting | delayed -> expired, for up to `limit` of this tenant's jobs whose deadline
   * (expiresAt) is at or before `now`, earliest deadline first, found through an index (never a
   * scan of the table). In one transaction: each job's state, finished_at and history entry
   * ("expired"), its dependents settled by their policies, the verdicts that decides, and one
   * job.expired per job followed by the dependents' events. Jobs without a deadline, and jobs in
   * any other state (an active job claimed before its deadline runs on) are never touched.
   * PostgreSQL: a job another transaction holds (being claimed, cancelled) is skipped, not waited
   * for; the claim's own deadline check decides it. Nothing changes if the tenant is suspended.
   */
  expireOverdue(now: number, limit: number): Promise<ExpireResult>;
  /**
   * This tenant's waiting and delayed jobs whose deadline is at or before `now` (overdue, not swept
   * yet), by queue: what the claim refuses and the next sweep will expire. Read through
   * idx_jobs_expiring, which holds only jobs with a deadline, so it costs the overdue rows only.
   */
  countOverdue(now: number): Promise<Record<string, number>>;

  // Batches. A batch's counts and state are changed by the transitions of its jobs, in their own
  // transactions (recordEvents applies batchMovesFor, see shared.ts): the methods here only
  // create, fill, close and read batches. The transaction that finishes a batch (a job's
  // transition, or a close) also records its event (batch.completed, batch.failed or
  // batch.cancelled, once per finish) and inserts its callback job, and returns both in `events`.

  /**
   * Insert a batch and its jobs (their history and dependency edges) in one transaction: either
   * everything is stored or nothing is. Throws a ValidationError, storing nothing, if a job isn't
   * the batch's or has a unique key; dependencies are checked as in insertJobs. A batch that is
   * not open starts `running` (or finishes at once: it has no unfinished job).
   */
  createBatch(batch: NewBatch): Promise<BatchInsertResult>;
  /**
   * Add jobs to an open batch, in one transaction, like createBatch's. NotFoundError if there is
   * no such batch; ConflictError, storing nothing, if it is no longer open (a close that commits
   * first wins; one that commits later sees these jobs).
   */
  addBatchJobs(batchId: string, jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies?: DependencyEdge[], options?: BatchAddOptions): Promise<BatchInsertResult>;
  /**
   * open -> running: no more jobs can be added. A batch with no unfinished job finishes at once
   * (an empty one as completed), with its event and callback job in `events`. Undefined, changing
   * nothing, if there is no such batch or it is not open (the caller tells the two apart).
   */
  closeBatch(batchId: string, now: number, audit?: AuditInput): Promise<(BatchTransition & Recorded) | undefined>;
  /** This tenant's batches by state (rows of batches, never jobs), for the metrics' gauges. */
  countBatches(): Promise<Record<BatchState, number>>;
  /**
   * Cancel a batch as a whole, in one transaction: mark it cancelled (closing it, if open), cancel
   * every unfinished job of it (active ones lose their lease, as with cancelJob: their workers find
   * out at their next heartbeat), settle their dependents outside it, write `audit`, and finish the
   * batch as cancelled through the usual path (its batch.cancelled event and callback job).
   * Undefined if there is no such batch. Refused, changing nothing: a batch that has finished
   * (ConflictError); more than `limit` jobs to cancel (ValidationError); a job that refuses (its
   * update finds it changed, or fails: a ConflictError naming it).
   */
  cancelBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchCancellation | undefined>;
  /**
   * Retry a batch as a whole, in one transaction: each of its dead and cancelled jobs, in id order,
   * as retryJob would (back to waiting, or blocked; dependents it cancelled brought back), then
   * `audit` and one batch.retried event. A finished batch runs again (its cancel forgotten) and
   * finishes again later. Undefined if there is no such batch. Refused, changing nothing: no dead
   * or cancelled job (ConflictError); more than `limit` (ValidationError); a job retryJob would
   * refuse (a ConflictError naming it).
   */
  retryBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchRetry | undefined>;
  /** One row: the counts are stored, never computed from the jobs. */
  getBatch(batchId: string): Promise<Batch | undefined>;
  /** This tenant's batches, newest first (by id), paged like listJobs; only those in `state` if given. */
  listBatches(page: { cursor?: string; limit?: number; state?: BatchState }): Promise<Page<Batch>>;

  /**
   * Add tags to a job, in any state (running, finished and dead jobs too), atomically: the job's
   * tags are read and written in one transaction, with its history row (`tags_changed`), its
   * event (job.tags_changed) and `audit`, so no reader sees half of a change and a tag filter
   * sees the new tags once it commits. Tags the job has are left alone; the rest are appended in
   * the order given. Nothing changes (no history, event or audit entry) if the job has them all.
   * `tags` follow the enqueue rules (ValidationError otherwise), and so must the result (at most
   * MAX_TAGS). The job's state, lease and updatedAt are not touched (a blocked job's updatedAt is
   * when it became blocked). Undefined if the job doesn't exist (in this tenant).
   */
  addJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined>;
  /** Remove tags from a job, as addJobTags adds them: removing a tag it hasn't got changes nothing. */
  removeJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined>;

  // Bulk actions (docs/tags.md, "Bulk actions"). The filter is checked as listJobs checks it.

  /**
   * Reads only. How many jobs match `filter` (and are in a state `action` applies to, if given),
   * counted up to `cap` (then `more`: more than `cap` match), and the newest `sample` of them.
   * Counting reads at most cap + 1 matches, through the same indexes as listJobs.
   */
  previewBulk(action: BulkAction | null, filter: BulkFilter, opts: { cap: number; sample: number }): Promise<BulkPreview>;
  /** Reads only. The next `limit` jobs (ids below `cursor`, newest first) `action` would act on. */
  bulkCandidates(action: BulkAction, filter: BulkFilter, cursor: string | undefined, limit: number): Promise<BulkCandidates>;
  /**
   * Act on candidates, in one transaction, deciding each at the moment it is applied: a job is
   * acted on only if it is unchanged since it was matched (unchangedSince), still matches the
   * filter, and is in a state the action applies to; otherwise it is skipped as `changed`.
   * - cancel: as cancelJob (its dependents settled, flow verdicts recorded, its lease ended).
   * - retry: as retryJob; refusals are skipped (`unique_key`, `dependency`); a retry that would
   *   go past the tenant's job quota is undone, and the call stops there (`stoppedBy: "quota"`).
   * - delete: the job and its history, unless an unfinished job depends on it (`dependents`) or,
   *   with an enqueue rate quota, it was created within the quota's window (`rate_window`).
   * Each job's events are recorded as its single action records them (delete records none, as
   * retention doesn't). One audit entry, with the counts, whatever happened.
   */
  applyBulk(params: ApplyBulkParams): Promise<BulkApplyResult>;

  // Flow verdicts. Every transition that finishes a flow job (or cancels a flow) records the
  // flow's verdict, if it decides one, in its own transaction. The primary key on the flow id
  // makes a second verdict impossible, however many processes race. The verdict is also an event
  // in the event log, and delivered to webhooks from there.

  getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined>;

  // job events
  appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void>;
  listJobEvents(jobId: string): Promise<JobEvent[]>;

  // queues
  getQueue(name: string): Promise<QueueSettings | undefined>;
  /**
   * Several queues' settings, as updateQueue each, in one transaction: every update is checked and
   * written, or, if any is refused, none is (and no audit entry or event is written). With `audit`,
   * one entry per queue (its targetId the queue's name, its changes what changed).
   */
  updateQueues(updates: { name: string; patch: QueuePatch }[], now: number, audit?: Omit<AuditInput, "targetId" | "changes">): Promise<QueueUpdate[]>;
  /**
   * Change a queue's settings in one transaction: read the current ones (the defaults if none are
   * stored) under a lock, apply `patch`, check the result (mergeQueueSettings in shared.ts, so
   * checks that compare settings see the current values), write only the patched columns, and the
   * audit entry (its `changes` name every setting that changed, the default deadline's included). queue.paused or queue.resumed is recorded when `paused` is patched and changes.
   * Throws a ValidationError, changing nothing, for settings that don't make sense.
   */
  updateQueue(name: string, patch: QueuePatch, now: number, audit?: AuditInput, opts?: UpdateQueueOptions): Promise<QueueUpdate>;
  listQueues(): Promise<QueueSettings[]>;
  /** A queue's own retention limits (all null when it has none: everything falls back). */
  getQueueRetention(name: string): Promise<QueueRetention>;
  /**
   * Change a queue's retention limits like updateQueue changes its settings: in one transaction,
   * under the same locks, only the patched columns, with the audit entry; a queue with no stored
   * settings gets the default ones. Records no events. Throws a ValidationError, changing
   * nothing, for limits that don't make sense (mergeQueueRetention in shared.ts).
   */
  updateQueueRetention(name: string, patch: QueueRetentionPatch, now: number, audit?: AuditInput): Promise<QueueRetentionUpdate>;
  /**
   * A queue's archived jobs, newest archived first ((archivedAt, id) descending), at most `limit`
   * (default 50, at most MAX_PAGE) after `cursor` (the previous page's nextCursor).
   */
  listArchivedJobs(queue: string, page: { cursor?: string; limit?: number; archivedBefore?: number }): Promise<Page<ArchivedJob>>;
  /**
   * Put an archived job back as it was (its state, every field, its dependency edges) and remove
   * it from the archive, in one transaction, with the audit entry. One thing changes: its
   * finishedAt (and updatedAt) become `now`, so retention measures it from the restore and doesn't
   * take it again at the next pass. NotFoundError if this tenant has no archived job with the id.
   * ConflictError, changing nothing, if a job with the same id exists, a job of its queue has its
   * unique key (in any state), a job of its flow has its flow key, or its flow has no jobs left
   * and its result (verdict) was deleted (restoring it could record a second one). Records no events.
   */
  restoreArchivedJob(id: string, now: number, audit?: AuditInput): Promise<Job>;
  /**
   * Dead jobs of `queue` that match `filter`, after `after` in replay order (all if undefined): how
   * many, and the first `sample` ids. Changes nothing (a replay's dry run).
   */
  findDeadJobs(queue: string, filter: ReplayFilter, after: RetentionKey | undefined, sample: number): Promise<{ matched: number; jobIds: string[] }>;
  /**
   * One batch of a replay, in one transaction: the first `limit` dead jobs of `queue` matching
   * `filter` after `after`, in replay order (when they died: (finishedAt, id)), each retried as retryJob would (attempts reset,
   * dead state cleared, id, payload and history kept; the dependents its death cancelled come
   * back). Each job under its own savepoint: one that retry refuses (its unique key is held, a
   * dependency is gone or failed) is skipped with the reason and stays dead; at the tenant's job
   * quota the batch stops there. A job that is no longer dead when its turn comes is left alone.
   * Batches of one queue never run at the same time (SQLite: the write lock; PostgreSQL: an
   * advisory lock per tenant and queue), so no job is replayed twice.
   */
  replayDeadJobs(params: ReplayParams): Promise<ReplayBatch>;
  /**
   * Dead jobs of `queue` matching `filter` after `after` (death order): how many a purge would
   * delete (`matched`), and how many it would keep because an unfinished job depends on them.
   */
  countPurgeable(queue: string, filter: ReplayFilter, after: RetentionKey | undefined): Promise<{ matched: number; kept: number }>;
  /**
   * A confirmed purge, in one transaction: all or nothing. Counts, under the queue's purge lock,
   * what would be deleted (countPurgeable's matched: dead jobs of `queue` matching `filter`, but
   * not those an unfinished job depends on); refuses with a ConflictError, deleting nothing, if
   * it isn't exactly `expect`, or is more than `max`. Then deletes them (with their history) and
   * checks it deleted exactly that many: if one changed meanwhile (retried, replayed), it throws a
   * ConflictError and nothing is deleted. Purges of one queue never run at the same time, nor with
   * a retention pass on it (SQLite: the write lock; PostgreSQL: an advisory lock per tenant and
   * queue, which a pass only tries, and then leaves the queue for its next run).
   */
  purgeDeadJobs(params: PurgeParams): Promise<PurgeDone>;
  /** Archived jobs of `queue` (archived before `archivedBefore`, if given) after `after` (oldest archived first). */
  countArchive(queue: string, archivedBefore: number | undefined, after: RetentionKey | undefined): Promise<number>;
  /** purgeDeadJobs for the archive: the entries archived before `archivedBefore` (all if not given), all or nothing. */
  purgeArchive(params: ArchivePurgeParams): Promise<PurgeDone>;
  /**
   * Put archived jobs (as listArchivedJobs gives them, e.g. read back from an export) into this
   * tenant's archive, in one transaction. Each must be this tenant's (else a ValidationError,
   * nothing written). One whose id is archived already (by any tenant) or is a live job of this
   * tenant is skipped. `audit` is written in the same transaction, its details with `imported`,
   * `skipped` and `queues` added.
   */
  importArchivedJobs(items: ArchivedJob[], audit?: AuditInput): Promise<{ imported: string[]; skipped: { jobId: string; reason: string }[] }>;
  /**
   * A queue's (or, without one, each queue's of this tenant) retention usage: jobs by state, the
   * archive's size, and when the oldest finished (completed or cancelled) and the oldest dead job
   * finished. Counted through the job and archive indexes; the oldest ones are one index seek each.
   */
  retentionUsage(queue: string | undefined): Promise<QueueRetentionUsage[]>;

  // concurrency groups (docs/concurrency-groups.md). A limit is stored per queue and concurrency
  // key; a group without one is unlimited. Claims read them (claimNext).
  /**
   * Store a group's limit, replacing the one it had (its createdAt is kept), in one transaction with
   * its audit entry (with the limit before and after) and group.limit_set; on PostgreSQL under the
   * group's lock, exclusively (see claimNext), with a wake-up of the queue's workers when the limit
   * was raised. Throws a ValidationError, storing nothing, for an invalid queue name, concurrency
   * key or limit (checkGroupLimit in shared.ts).
   */
  setGroupLimit(queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate>;
  getGroupLimit(queue: string, concurrencyKey: string): Promise<GroupLimit | undefined>;
  /**
   * Group limits, one queue's or (no queue) every queue's, in queue then key order (byte order), a
   * page at a time: after `cursor`, at most `limit` (50 by default, 1 to 500). The cursor is opaque
   * (the last limit's queue and key); a malformed one is a ValidationError.
   */
  listGroupLimits(filter?: GroupLimitFilter): Promise<Page<GroupLimit>>;
  /**
   * What a queue's full groups hold back: each group with a limit whose running jobs are at (or
   * above) it, with its waiting jobs counted up to `countCap` (10,000 by default, 1 to 100,000), at
   * most `limit` groups (50 by default, 1 to 500) in key order. Read through the groups' indexes
   * only: the queue's running jobs with a key, the limits of their groups, and the waiting jobs of
   * the full groups returned (up to the cap each); never every waiting job of the queue.
   */
  heldGroups(queue: string, opts?: { limit?: number; countCap?: number }): Promise<HeldBack>;
  /**
   * The tenant's groups with a limit, for the metrics: at most `limit` (1 to 1000), the full ones
   * first (from the tenant's running jobs with a key), then the others in queue and key order
   * (through the limits' key), each with its running jobs and its waiting jobs counted up to
   * `countCap` (1 to 100,000). Reads the running jobs with a key, at most about 2 × `limit` limits,
   * and the chosen groups' waiting jobs up to the cap: never every waiting job of a queue.
   */
  groupGauges(opts: { limit: number; countCap: number }): Promise<GroupGauges>;
  /** How many of a group's jobs are running (active) now. */
  countGroupActive(queue: string, concurrencyKey: string): Promise<number>;
  /**
   * Where a waiting job stands in its queue: how many waiting, due jobs a claim would take before
   * it (claim order: priority, then run_at, then id), reading the claim index in that order and
   * stopping after `cap` + 1 entries. `capped`: at least `cap` are ahead (or, for a job that isn't
   * waiting and due, `ahead` is how many due jobs there are, up to the cap).
   */
  waitingAhead(job: Pick<Job, "id" | "queue">, now: number, cap: number): Promise<{ ahead: number; capped: boolean }>;
  /**
   * Remove a group's limit (the group is then unlimited), with its audit entry and
   * group.limit_removed, and a wake-up of the queue's workers, in one transaction. If it had none,
   * nothing is written or recorded (removed: undefined).
   */
  deleteGroupLimit(queue: string, concurrencyKey: string, now: number, audit?: AuditInput): Promise<GroupLimitRemoval>;
  /**
   * The stored state of a queue's circuit breaker; undefined when none is stored (no breaker, or
   * one that has counted nothing since it was imported: it is closed).
   */
  getBreaker(queue: string): Promise<BreakerState | undefined>;

  // schedules
  /** Throws a ConflictError if another schedule has the name (the unique constraint decides, so two creates at once can't both succeed). */
  /** QuotaExceededError at the tenant's maxSchedules. */
  insertSchedule(schedule: Unscoped<Schedule>, audit?: AuditInput): Promise<void>;
  /** Change only the given columns. Returns false if there is no such schedule; a ConflictError for a name another schedule has. */
  updateSchedule(id: string, patch: SchedulePatch, audit?: AuditInput): Promise<boolean>;
  /**
   * Fire one slot of a schedule, atomically: only if the schedule is still enabled, on this slot
   * and on the same cron and timezone (so the slot fires once however many schedulers run);
   * then, unless overlap is "skip" and a run from the schedule is unfinished, insert the job
   * with its "enqueued" event; and move the schedule to `nextRunAt`.
   */
  fireSchedule(params: FireScheduleParams): Promise<FireResult>;
  getSchedule(id: string): Promise<Schedule | undefined>;
  getScheduleByName(name: string): Promise<Schedule | undefined>;
  listSchedules(): Promise<Schedule[]>;
  deleteSchedule(id: string, audit?: AuditInput): Promise<boolean>;

  // webhooks
  /**
   * QuotaExceededError at the tenant's maxWebhooks. Also inserts, in the same transaction, the
   * webhook's event consumer (webhookConsumer(id)) after the last position given: it is sent only
   * events after its creation.
   */
  insertWebhook(webhook: Unscoped<Webhook>, audit?: AuditInput): Promise<void>;
  listWebhooks(): Promise<Webhook[]>;
  getWebhook(id: string): Promise<Webhook | undefined>;
  /** Delete a webhook, its deliveries and its event consumer (its events are no longer kept for it). */
  deleteWebhook(id: string, audit?: AuditInput): Promise<boolean>;
  /**
   * Replace a webhook's secret in one statement: the current secret becomes the previous one,
   * valid (used for signing too) until `previousExpiresAt`; null drops it at once. Returns the
   * webhook as changed, or undefined if there is no such webhook.
   */
  rotateWebhookSecret(id: string, secret: string, previousExpiresAt: number | null, audit?: AuditInput): Promise<Webhook | undefined>;
  insertDelivery(delivery: WebhookDelivery): Promise<void>;
  /**
   * @deprecated Writes a delivery without checking its lease. Conveyor no longer uses it: a
   * delivery's outcome is recorded with finishDelivery (fenced by its lease token).
   */
  updateDelivery(delivery: WebhookDelivery): Promise<void>;
  listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]>;
  /** One delivery of one of this tenant's webhooks. */
  getDelivery(webhookId: string, deliveryId: string): Promise<WebhookDelivery | undefined>;
  /**
   * Record an attempt's outcome (status, code, error, next attempt) and end the lease, only if
   * the delivery still holds `leaseToken` (and its webhook is this tenant's): false, changing
   * nothing, for a sender whose lease expired and was taken over (fencing). `metrics` (the
   * delivery's latency) are added in the same transaction, only if the outcome was recorded.
   */
  finishDelivery(delivery: WebhookDelivery, leaseToken: string, metrics?: MetricIncrements): Promise<boolean>;

  // event log, this tenant's events only
  /**
   * This tenant's sequenced events with a position after `after` (default 0), by position, at most
   * `limit`: a plain read from an explicit position (for a stream), which moves no cursor.
   */
  listEvents(opts?: { after?: number; limit?: number }): Promise<StoredEvent[]>;
  /** The last position given in the event log, whatever tenant's event it was (0 if none). */
  lastEventPosition(): Promise<number>;
  /**
   * Create this tenant's consumer cursor unless it exists (an existing one is returned as it is).
   * A new one starts before the oldest event still in the log (`start`) or after the last one
   * given (`end`). From then on, events it has not processed are never deleted by pruneEvents.
   */
  registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer>;
  /** This tenant's consumers. */
  listConsumers(): Promise<EventConsumer[]>;
  /** Remove one of this tenant's consumers: its events are no longer kept for it. False if there was none. */
  deleteConsumer(name: string): Promise<boolean>;
  /**
   * consumeEvents (see SystemStore) for one of this tenant's consumers: handed this tenant's events
   * only. Throws a NotFoundError for a consumer that was never registered (or is another tenant's).
   */
  consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult>;
  /** The folded metrics' stored samples (metric_samples) of this tenant. */
  listMetricSamples(): Promise<MetricSample[]>;
  /** This tenant's deliveries by status, for metrics. */
  countDeliveries(): Promise<Record<string, number>>;

  // tokens
  /** QuotaExceededError at the tenant's maxTokens (usable tokens). */
  insertToken(token: Unscoped<ApiToken>, audit?: AuditInput): Promise<void>;
  listTokens(): Promise<ApiToken[]>;
  revokeToken(id: string, now: number, audit?: AuditInput): Promise<boolean>;
  touchToken(id: string, now: number): Promise<void>;
  /**
   * Replace token `id` with `replacement`, in one transaction: only if `id` is still usable (not
   * revoked, not expired at `now`, not already replaced), mark it replaced by the new token, bring
   * its expiry forward to `expiresAt` (never later than it was), and insert the replacement.
   * False, changing nothing, otherwise; of two rotations of one token at once, one succeeds.
   */
  rotateToken(id: string, replacement: Unscoped<ApiToken>, expiresAt: number, now: number, audit?: AuditInput): Promise<boolean>;

  // job logs (docs/job-logs.md): a job's lines belong to its job, and are reached only through it
  /**
   * Append lines to the log of the attempt holding `leaseToken`: only while the job is active and
   * holds that lease (undefined otherwise, storing nothing, like the lease calls). The first
   * append of a lease starts a new log attempt (JobLogAttempt.attempt). Lines are stored in the
   * order given, each with the next seq of the job. Each line is checked against every cap, in
   * the statement that stores it, against what is stored at that moment (earlier lines of the
   * same call included): one that would pass a cap is dropped, counted on the attempt, and the
   * next line is checked on its own. Concurrent appends to one job take turns (the job's row is
   * locked), and so do a tenant's appends at the tenant cap's counter. `droppedBefore`: lines the
   * caller dropped itself (the worker's writer: its buffer was full, a write failed, the attempt
   * was full), added to the attempt's dropped count in the same transaction; not included in the
   * result's `dropped`. Throws a ValidationError, storing nothing, for a malformed line or caps,
   * or more than JOB_LOG_MAX_BATCH lines.
   */
  appendJobLogs(jobId: string, leaseToken: string, lines: JobLogInput[], caps: JobLogCaps, droppedBefore?: number): Promise<JobLogAppendResult | undefined>;
  /** A page of a job's lines by seq, optionally one attempt's and from a level up. Undefined if there is no such job. */
  listJobLogs(jobId: string, query?: JobLogQuery): Promise<JobLogPage | undefined>;
  /** The attempts of a job that wrote to its log, in order, with their counts. Undefined if there is no such job. */
  listJobLogAttempts(jobId: string): Promise<JobLogAttempt[] | undefined>;
  /**
   * The job's log at a glance: its attempts with their counters (per level too), the times of its
   * first and last line, and its tenant's usage. Reads the counters and two lines by key, never
   * every line. Undefined if there is no such job.
   */
  jobLogSummary(jobId: string): Promise<JobLogSummary | undefined>;
  /**
   * Retention of log lines, not of jobs (docs/job-logs.md, "Retention"): remove the lines of this
   * tenant's finished jobs (completed, dead or cancelled) that finished before `before`, and mark
   * their attempts pruned at `now`. The jobs stay, and so do the attempts' counters; the tenant
   * gets their bytes back. One bounded batch: at most `limits.jobs` finished jobs looked at, in
   * finish order from where the last batch stopped, and their lines up to `limits.lines` (at least
   * one job's). The jobs are locked and their state re-checked first, so a job retried meanwhile
   * is left alone (and pruning can't meet an append: only a running job is appended to).
   */
  pruneJobLogs(before: number, now: number, limits: JobLogPruneLimits): Promise<JobLogPruneResult>;
  /**
   * The tenant's job log counters, for /metrics: lines and bytes kept, and over its whole life
   * lines dropped, lines pruned and jobs that hit a cap. One row (kept by triggers); no line read.
   */
  jobLogUsage(): Promise<JobLogUsage>;

  // usage and audit
  /**
   * The tenant's counts against its quotas: unfinished jobs, schedules, webhooks, usable tokens,
   * and jobs created in the 60 seconds before `now`. Each is counted through an index.
   */
  usage(now: number): Promise<TenantUsage>;
  /** This tenant's audit log, newest first. The cursor is an entry's id. */
  listAudit(page: { cursor?: string; limit?: number }): Promise<Page<AuditEntry>>;
}

/**
 * What is not one tenant's: the schema, the connection, tenant views, and the sweeps that the
 * maintenance tasks, the scheduler and the webhook dispatcher run across every tenant. Every row a
 * sweep returns carries its tenantId, and the write that follows is made through
 * forTenant(row.tenantId).
 */
export interface SystemStore {
  /**
   * True where positions are given when events are inserted (SQLite's single writer); false
   * where sequenceEvents must give them after commit (PostgreSQL), so a sequencer has to run.
   */
  readonly positionsOnInsert: boolean;
  /** What this process's claims ran into (every tenant's views count here), not yet flushed. */
  readonly claimStats: ClaimStats;
  /** Add increments to metric_samples (each for its tenant), in one transaction (ClaimStatsFlusher). */
  addMetricSamples(samples: MetricSample[]): Promise<void>;
  /**
   * Optional: be told as soon as another process (or connection) has written events, so a
   * sequencer needn't wait for its next poll. Undefined where the backend can't (or LISTEN is off).
   */
  watchEvents?(handlers: EventWatchHandlers): Promise<QueueWatch | undefined>;
  /**
   * Optional: a sequencer in this process started (true) or stopped (false). While one runs, the
   * process's own commits nudge it in-process, so a store that nudges sequencers elsewhere after
   * writing events (PostgreSQL's NOTIFY) can leave that out: only processes without a sequencer
   * need to tell the others.
   */
  sequencerRunning?(running: boolean): void;
  /**
   * The view of one tenant. No query is made here (this is synchronous); every call of the view
   * first checks that the tenant exists and is active, and throws TenantUnavailableError if not,
   * before any of its SQL runs. The check is cached per process for a short time (see
   * storage/tenant-gate.ts), so it costs one lookup per tenant per interval, not one per call.
   */
  forTenant(tenantId: TenantId): TenantStore;

  // Tenants.
  /** Create a tenant. ConflictError if one with this id exists. */
  insertTenant(tenant: NewTenant, audit?: AuditInput): Promise<void>;
  getTenant(id: TenantId): Promise<Tenant | undefined>;
  listTenants(): Promise<Tenant[]>;
  /**
   * Suspend a tenant (its views refuse every call, and the sweeps leave its rows alone) or make it
   * active again. False if there is no such tenant. Takes effect at once in this process, and
   * within the view check's cache time in others.
   */
  setTenantStatus(id: TenantId, status: TenantStatus, now: number, audit?: AuditInput): Promise<boolean>;
  /**
   * Change a tenant's status and/or quotas (given quotas replace those keys only; null clears
   * one), with their audit entries, in one transaction. Undefined if there is no such tenant.
   */
  updateTenant(id: TenantId, patch: { status?: TenantStatus; quotas?: Partial<TenantQuotas> }, now: number, audit?: AuditInput[]): Promise<Tenant | undefined>;
  /**
   * Set a tenant's own job log caps (the given ones; null: back to the server's setting), checked
   * together with those it keeps, whatever its status. If they changed, tenant.log_caps is recorded
   * and `audit` written, in the same transaction; publish the returned events. Undefined if there
   * is no such tenant.
   */
  setTenantJobLogCaps(id: TenantId, caps: Partial<TenantJobLogCaps>, now: number, audit?: AuditInput): Promise<{ tenant: Tenant; events: RecordedEvent[] } | undefined>;
  /** A tenant's counts against its quotas, whatever its status (TenantStore.usage of any tenant). */
  tenantUsage(id: TenantId, now: number): Promise<TenantUsage>;

  // A tenant's concurrency group limits, whatever its status (for system tokens and the CLI): the
  // TenantStore methods of the same names, run in that tenant (see TenantStore).
  /** TenantStore.setGroupLimit in tenant `id`. Throws a NotFoundError if there is no such tenant. */
  setGroupLimit(id: TenantId, queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate>;
  getGroupLimit(id: TenantId, queue: string, concurrencyKey: string): Promise<GroupLimit | undefined>;
  listGroupLimits(id: TenantId, filter?: GroupLimitFilter): Promise<Page<GroupLimit>>;
  deleteGroupLimit(id: TenantId, queue: string, concurrencyKey: string, now: number, audit?: AuditInput): Promise<GroupLimitRemoval>;
  /** The audit log, newest first: one tenant's, or every tenant's. The cursor is an entry's id. */
  listAudit(filter: { tenantId?: TenantId; action?: AuditAction; cursor?: string; limit?: number }): Promise<Page<AuditEntry>>;
  /** Retention: delete at most `limit` audit entries older than `ts` (oldest first). */
  deleteAuditBefore(ts: number, limit: number): Promise<number>;
  /** Throws TenantUnavailableError unless the tenant exists and is active (the views' check, cached). */
  assertTenant(id: TenantId): Promise<void>;

  // The event log, across tenants. Positions are global: one order for every tenant's events, and
  // a reader that has seen position p has seen every event before it. Tenant views read the same
  // log filtered to their tenant.
  /**
   * Give unsequenced events their positions, up to `limit`, in the order they committed; returns
   * how many. PostgreSQL only: SQLite's single writer assigns positions on insert (returns 0).
   * Positions never go back and are never reused.
   */
  sequenceEvents(limit: number): Promise<number>;
  /** Sequenced events of every tenant with a position after `after` (default 0), by position, at most `limit`. */
  listEvents(opts?: { after?: number; limit?: number }): Promise<StoredEvent[]>;
  /** The last position given in the event log (0 if none). */
  lastEventPosition(): Promise<number>;
  /**
   * Create a system consumer's cursor (tenant ""; it reads every tenant's events) unless it
   * exists. A new one starts before the oldest event still in the log (`start`) or after the last
   * one given (`end`).
   */
  registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer>;
  /** Every consumer, tenants' and system ones (see EventConsumer.tenantId). */
  listConsumers(): Promise<EventConsumer[]>;
  /** Remove a system consumer's cursor. False if there was none. */
  deleteConsumer(name: string): Promise<boolean>;
  /**
   * Hand the next events after the consumer's cursor (up to `limit`, by position) to `handle`,
   * store what it returns and move the cursor past them, in one transaction: a range of the log is
   * processed once, however many processes consume under the same name. The cursor row is locked
   * (PostgreSQL: FOR UPDATE SKIP LOCKED, so another process finds it `busy`; SQLite: BEGIN
   * IMMEDIATE, so it waits its turn and then gets the next range). `handle` must be synchronous
   * and have no effects outside what it returns: if it throws, nothing is stored and the cursor
   * stays. Throws a NotFoundError for a consumer that was never registered. A tenant's consumer
   * (TenantStore.consumeEvents) is handed only its tenant's events, and its cursor moves past the
   * other tenants' events too when it has caught up, so it never rescans them.
   */
  consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult>;
  /** Counts for gauges and warnings (see EventLogStats). */
  eventLogStats(): Promise<EventLogStats>;
  /**
   * Retention for the event log. Deletes, oldest first and up to `limit` rows, events that are
   * both processed (at or below every consumer's cursor, of any tenant; with no consumer
   * registered, any sequenced event) and written before `before`. Then, if more than `maxRows`
   * rows are left (0: no cap), deletes processed events oldest first regardless of age until the
   * cap is met. Never deletes an unprocessed or unsequenced event. Positions are never reused:
   * PostgreSQL's counter (event_sequence) isn't touched; SQLite's trigger saves the newest
   * position in it before that row goes.
   */
  pruneEvents(before: number, limit: number, maxRows: number): Promise<PruneResult>;

  // Webhook delivery, across tenants (the sweeps of the dispatcher).
  /** Every webhook of every active tenant (a suspended tenant's are left alone), oldest first. */
  listAllWebhooks(): Promise<Webhook[]>;
  /**
   * Lease up to `limit` deliveries that are due: pending, `nextAttemptAt` reached, not leased (or
   * their lease expired), of an enabled webhook of an active tenant, and not behind an earlier
   * pending delivery of the same webhook with the same orderKey (lower seq). Each gets
   * `leaseToken`, a lease until now + leaseMs, and one more attempt (counted now, so an attempt
   * cut short by a crash counts). Deliveries with no attempts left whose lease expired (their
   * sender died on the last attempt) go to dead. PostgreSQL: FOR UPDATE SKIP LOCKED; SQLite: one
   * write transaction. Each comes with its webhook's tenant; record its outcome through that
   * tenant's view (finishDelivery).
   */
  claimDeliveries(params: ClaimDeliveriesParams): Promise<TenantDelivery[]>;
  /** The folded metrics' stored samples of every tenant (each with its tenantId). */
  listMetricSamples(): Promise<MetricSample[]>;
  /** Deliveries by status, across tenants, for metrics. */
  countDeliveries(): Promise<Record<string, number>>;
  /**
   * Optional: be told as soon as another process (or connection) makes jobs claimable, so idle
   * workers needn't wait for their next poll. Undefined (or resolving to undefined) where the
   * backend can't: workers then find work by polling, as with SQLite.
   */
  watchQueues?(handlers: QueueWatchHandlers): Promise<QueueWatch | undefined>;
  /** Bring the schema up to date (see storage/migrate.ts) and return its version. */
  migrate(): Promise<number>;
  /** Where the schema stands (applied, pending, refused), changing nothing. */
  migrationStatus(): Promise<MigrationStatus>;
  close(): Promise<void>;

  // Sweeps, across tenants. Only active tenants' rows: a suspended tenant's jobs are left as they
  // are (no lease is ended, nothing is promoted, deleted or fired, no verdict or delivery is sent)
  // until it is active again.
  /** Active jobs whose lease expired before `now`, oldest expiry first; end each with forTenant(job.tenantId).expireLease(). */
  findExpiredLeases(now: number, limit: number): Promise<Job[]>;
  /**
   * Delayed jobs whose run time has come -> waiting. Fair between tenants: each tenant with due
   * jobs gets an equal share of `limit` (tenantShare), oldest first within it, so
   * one tenant's backlog can't keep another's due jobs waiting for later passes.
   */
  promoteDelayed(now: number, limit: number): Promise<PromoteResult>;
  /**
   * The expiry sweep: TenantStore.expireOverdue across active tenants, in one transaction. Fair
   * between tenants like promoteDelayed: each active tenant with overdue jobs gets an equal share
   * of `limit` (tenantShare). The tenants are read from the registry (listTenants); every job
   * statement is its tenant's, and checks again that the tenant is active.
   */
  expireOverdue(now: number, limit: number): Promise<ExpireResult>;
  /**
   * Deletes completed, cancelled and expired jobs finished before `ts`, except those with a dependent that
   * is unfinished, and those of an unfinished (open or running) batch. Dead jobs are kept. Then
   * deletes finished batches finished before `ts` that have no job left. Fair between tenants, like
   * promoteDelayed.
   *
   * @deprecated The global rule only: it ignores queues' own retention limits. Conveyor's
   * janitor uses deleteExpiredJobs.
   */
  deleteFinishedBefore(ts: number, limit: number): Promise<number>;
  /**
   * One retention pass (docs/retention.md): deletes finished jobs past their queue's limits (its
   * QueueRetention, or `defaults` where it sets none), by age and by count, oldest first, except
   * those with an unfinished dependent. Fair between tenants like promoteDelayed: each active
   * tenant with jobs to delete gets tenantShare(limit, n) of them. Safe to run from several
   * processes at once: a job is deleted, and counted, by one pass only. Also deletes flow verdicts
   * whose flow has no jobs left, once older than defaults.completedMaxAgeMs (when that is set).
   *
   * In a queue with archive on, each job is copied into the archive (with its reason) in the same
   * transaction that deletes it: it is live or archived, never both and never neither. A job whose
   * id is already in the archive (the store was given ids that repeat) is left live.
   */
  deleteExpiredJobs(now: number, defaults: RetentionDefaults, limit: number): Promise<RetentionResult>;
  /**
   * Safety net: settle up to `limit` blocked jobs whose parents no longer keep them blocked.
   * The transitions above already do this, so in normal operation it finds nothing.
   */
  reconcileBlocked(now: number, limit: number): Promise<ReconcileResult>;
  findDueSchedules(now: number, limit: number): Promise<Schedule[]>;
  /**
   * @deprecated Deliveries still to be (re)tried, soonest `nextAttemptAt` first, ignoring leases
   * and the per-job order. Conveyor no longer uses it: senders take deliveries with
   * claimDeliveries.
   */
  findPendingDeliveries(limit: number): Promise<TenantDelivery[]>;
  /** The token with this hash, in whichever tenant it is (the caller checks it may use it). */
  findTokenByHash(hash: string): Promise<ApiToken | undefined>;
  /**
   * Whatever credential has this hash, in one lookup: a tenant's token with its tenant's status
   * (null: the tenant doesn't exist), or a system token. The caller checks it may be used.
   */
  findCredential(hash: string): Promise<Credential | undefined>;

  // System-admin tokens (they belong to no tenant).
  insertSystemToken(token: SystemToken): Promise<void>;
  listSystemTokens(): Promise<SystemToken[]>;
  /** False if there is no such token or it is already revoked. */
  revokeSystemToken(id: string, now: number): Promise<boolean>;
  touchSystemToken(id: string, now: number): Promise<void>;
}

/** A credential found by its hash (see SystemStore.findCredential). */
export type Credential = { kind: "tenant"; token: ApiToken; tenantStatus: TenantStatus | null } | { kind: "system"; token: SystemToken };

/**
 * Each tenant's share of a promotion or retention pass of `limit` rows, split between the
 * `tenants` tenants that have rows to handle: equal, and at least one. A pass so handles at most
 * max(limit, tenants) rows, and with one tenant exactly what it did before tenants: `limit`.
 */
export function tenantShare(limit: number, tenants: number): number {
  return Math.max(1, Math.ceil(limit / Math.max(1, tenants)));
}

/** A delivery returned by a sweep, with the tenant of its webhook. */
export type TenantDelivery = WebhookDelivery & { tenantId: TenantId };

/** The root store a backend implements. */
export type Store = SystemStore;

export function emptyCounts(): QueueCounts {
  return Object.fromEntries(JOB_STATES.map((s) => [s, 0])) as QueueCounts;
}
