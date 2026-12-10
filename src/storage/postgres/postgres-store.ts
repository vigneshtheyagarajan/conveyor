// The PostgreSQL Store.
//
// SQLite gives SqliteStore a single writer: a BEGIN IMMEDIATE transaction can read, decide and
// write with nothing changing in between. PostgreSQL runs transactions at the same time, under
// READ COMMITTED (each statement sees what was committed when it started), so every place that
// reads and then writes based on what it read takes a lock first:
//
// - Transitions change the job with one UPDATE whose WHERE repeats the precondition (state, lease
//   token); PostgreSQL re-checks it against the latest row if another transaction changed it.
//   Transitions that read a job before deciding (cancel, retry) read it FOR UPDATE.
// - Claims take a per-queue advisory lock: exclusive for a queue with a concurrency limit, or with
//   a half-open circuit breaker (the count of active jobs and the claim must not interleave),
//   shared otherwise. Changing a queue's settings takes it exclusively, so once a pause has
//   returned no claim that read the queue as running can still commit. (A breaker opening takes no
//   advisory lock: a claim that read it closed just before can still take one job.) The job
//   itself is picked with FOR NO KEY UPDATE SKIP LOCKED.
// - Job logs (appendJobLogs): the job's row FOR NO KEY UPDATE with the lease in the WHERE, so
//   appends to one job take turns and a lease that ended (completed, failed, reaped, cancelled,
//   deleted) can't write any more; then the tenant's usage row (job_log_usage), so two appends of
//   one tenant can't both take its last room. The caps are decided by the INSERT, in a new
//   statement, against the counters the triggers keep (docs/job-logs.md).
// - The promoter and retention repeat their conditions outside the subquery that picks rows,
//   and lock the rows they pick.
// - Unique keys: an advisory lock per (queue, key) first (see lockKey), then INSERT ... ON
//   CONFLICT DO NOTHING against the partial unique index, and the holder is read in a new
//   statement (which sees it once the conflicting insert committed).
// - Dependencies (the lost wakeup): a transition updates its own job first, then locks each
//   blocked dependent FOR UPDATE and reads the dependent's parents in a new statement. Of two
//   parents finishing at once, the transaction that locks the dependent second waits for the first
//   to commit and then sees both parents finished. A transaction that adds dependencies (an
//   insert, a retry) locks the existing parents FOR SHARE before reading their states: a parent
//   finishing at the same time either commits first (and is seen) or waits for the insert (and
//   then sees the new edge).
// - Flow verdicts take an advisory lock per flow before reading the flow's states, for the same
//   reason. The primary key on flow_events stays as the last line of defence.
// - Schedules: the schedule row is locked FOR UPDATE with the slot in the WHERE clause: a second
//   scheduler waits, then finds the slot moved on.
// - Queue settings (updateQueue): the queue's advisory lock exclusively, then its row FOR UPDATE;
//   only the patched columns are written. A change to the circuit breaker then locks its state row.
// - Circuit breakers: a transition that counts an outcome locks the breaker's state row FOR UPDATE
//   after every job row it changed, then reads the settings in a new statement (so a change of
//   them it waited for is seen), decides (decideBreaker) and writes, all in its own transaction.
//   The state row is the last lock either takes; claims never lock it.
// - Batches: a transition moves its jobs' batches' counts in recordEvents, as the transaction's
//   last writes before its events: one relative UPDATE per batch, in (tenant, batch id) order,
//   which takes the batch row's lock until commit. Transactions moving one batch queue on that
//   lock, and each adds to the counts the one before it committed (READ COMMITTED re-reads the row
//   after the wait), so no move is lost; the finish is decided on the row the transaction holds,
//   so it is made once. A batch is locked after every job row, and batches in id order, so batch
//   locks can't be part of a deadlock. addBatchJobs checks that the batch is open under the same
//   lock, after inserting its jobs (a close that committed first wins). cancelBatch locks the
//   batch's unfinished jobs first (FOR UPDATE, in id order), then the batch. retryBatch is the one
//   exception: it locks the batch first (see it), then each job as retryJob does.
// - Concurrency groups: a queue with group limits is claimed under its exclusive lock (as one with a
//   concurrency limit is), so the claim's count of a group's running jobs and its activation of one
//   can't be split by another claim. A claim's selection passes over the jobs of full groups (see
//   groupRoom). Setting or removing a limit takes the queue's lock exclusively too.
// - Events: every change writes its events through its own transaction's client (recordEvents
//   refuses anything else), after the rows it changed, each with its tenant's id. Positions are
//   given after commit, by sequenceEvents, one round at a time under an advisory lock (see its
//   comment), in one global order for every tenant.
// - Bulk actions (applyBulk) take every lock a batch may need up front, before changing anything:
//   the tenant's row (a retry under a job quota), every job row the batch may touch in one
//   statement in id order, then unique keys, then flows. Locked job by job, as single actions
//   lock, two batches over overlapping jobs deadlocked (bulk-lock-order.test.ts).
//
// Lock order, so that concurrent transitions can't deadlock: a transaction locks parents before
// children, and several rows of one kind in id order. Jobs get ids that increase with creation
// time and a dependent is created after its dependencies, so "parents first" is "lower ids
// first". Unique-key locks are taken first by inserts but after the job's row by a retry, so a
// retry and an insert of a job with the same key that depends on the retried job can deadlock.
// A deadlock PostgreSQL detects (that one, or a cascade through rows created out of order)
// rolls the transaction back and Db.transaction runs it again.
import { createHash, randomUUID } from "node:crypto";
import { ConflictError, NotFoundError, QuotaExceededError, ValidationError } from "../../core/errors.js";
import { domainEventTenant, type DomainEvent, type RecordedEvent } from "../../core/events.js";
import { capQueues, DEFAULT_MAX_QUEUE_LABELS, labelledSamples, METRICS, probeSample, type MetricSample } from "../../metrics/fold.js";
import { queueHoursText } from "../../core/hours.js";
import { DEFAULT_BREAKER_MAX_QUEUES } from "../../core/breaker.js";
import type {
  ApiToken,
  Batch,
  BatchOutcome,
  BatchState,
  Dependency,
  DependencyEdge,
  FailurePolicy,
  FlowOutcome,
  GroupStatus,
  GroupLimit,
  GroupGauges,
  HeldBack,
  Job,
  JobEvent,
  JobFilter,
  JobState,
  LinkedJob,
  Page,
  QueueCounts,
  QueueRetention,
  QueueSettings,
  BreakerChange,
  BreakerState,
  StoredBreakerState,
  FinishedGroupState,
  ArchivedJob,
  ArchiveReason,
  ReplayFilter,
  Schedule,
  Unscoped,
  Webhook,
  WebhookDelivery,
  SystemToken,
  AuditAction,
  AuditEntry,
  AuditInput,
  NewWorker,
  WorkerRecord,
} from "../../core/types.js";
import { BATCH_STATES, FINISHED_BATCH_STATES, MAX_TAG_CHANGES_PER_JOB, SYSTEM_ACTOR, UNFINISHED_STATES, WORKER_STATES, type BulkAction, type BulkFilter, type BulkSkipReason, type WorkerStatus } from "../../core/types.js";
import { checkRegistryWorkerId } from "../../util/validate.js";
import type { Json } from "../../util/json.js";
import { jobId } from "../../util/ids.js";
import { isDone, migrationStatus, runMigrations, type Migration, type MigrationState, type MigrationStatus } from "../migrate.js";
import {
  nothingToRetry,
  batchJobRefused,
  batchOperationTooLarge,
  batchCallbackJob,
  batchFinishEvents,
  callbackHistory,
  batchMovesFor,
  checkBatchJobs,
  checkUnbatched,
  nextBatchState,
  toBatch,
  checkClaim,
  checkFlow,
  checkStorable,
  countClaim,
  newClaimSeen,
  newClaimStats,
  type ClaimSeen,
  queueChanges,
  bestCandidate,
  byteOrder,
  groupPage,
  firstOpenGroup,
  groupLimitsOf,
  toGroupHead,
  type ClaimCandidate,
  type GroupHeadRow,
  type GroupLimits,
  requiredLabelsColumn,
  staleBefore,
  toWorker,
  byWorkerId,
  sweepBatch,
  effectiveQuota,
  checkLabelQuota,
  releaseHistory,
  releaseReason,
  RELEASE_RECORDS,
  AFTER_EVERY_ID,
  UNROUTABLE_SCAN,
  WORKER_LABEL_SCAN,
  labelScanPage,
  GONE_WORKERS_COUNTED,
  unroutablePage,
  drainDeadline,
  workerRegistration,
  storableJob,
  checkTagList,
  BULK_ACTION_STATES,
  bulkAudit,
  tooManyTagChanges,
  bulkMetrics,
  bulkStates,
  checkBulkLimit,
  checkPreview,
  matchesFilter,
  noSkips,
  RetryConflict,
  asConflict,
  unchangedSince,
  type CheckedJobFilter,
  checkJobFilter,
  planTagChange,
  storedTags,
  tagArms,
  decideChild,
  decideFlowVerdict,
  decideRelease,
  defaultQueue,
  dependencyAlreadyFailed,
  EventOutsideTransactionError,
  eventRow,
  eventsFor,
  mergeQueueRetention,
  mergeQueueSettings,
  RETENTION_COLUMNS,
  retentionBound,
  retentionLimits,
  retentionPatchedKeys,
  toQueueRetention,
  type RetentionKey,
  retentionColumnValue,
  ARCHIVED_JOB_COLUMNS,
  archivedJobValues,
  JOB_ROW_COLUMNS,
  archiveReason,
  toArchivedJob,
  archiveCursor,
  archiveCursorOf,
  archivedJobNotFound,
  restoreIdTaken,
  restoreKeyTaken,
  restoreFlowKeyTaken,
  restoreFlowGone,
  CleanupTally,
  archiveOutSamples,
  batchEntry,
  purgeChanged,
  purgeTooLarge,
  purgeCountChanged,
  IMPORT_SKIP,
  jobRowValues,
  openByStoredHours,
  patchedKeys,
  QUEUE_COLUMNS,
  BREAKER_COLUMNS,
  BREAKER_STATE_COLUMNS,
  breakerAfterUpdate,
  breakerLimitReached,
  breakerColumnValues,
  breakerStateValues,
  claimLimit,
  closedBreaker,
  breakerDecision,
  toBreakerSettings,
  toBreakerState,
  type BreakerOutcome,
  toConsumer,
  toStoredEvent,
  checkSynchronous,
  type Transition,
  dependencyNotFound,
  errorText,
  FAILED_STATES,
  EXPIRABLE_STATES,
  FINISHED_RETAINED_STATES,
  RETRYABLE_STATES,
  retryDeadline,
  retriedExpiresAt,
  retryAudit,
  deadlineUsageOf,
  type RetryDeadline,
  MAX_PAGE,
  retryFailedDependency,
  retryKeyHeld,
  retryMissingDependencies,
  SCHEDULE_COLUMNS,
  toDelivery,
  toFlowOutcome,
  toJob,
  toJobEvent,
  toParentState,
  toQueue,
  toGroupLimit,
  checkGroupLimit,
  checkStorableScheduleKey,
  groupLimitDetail,
  groupLimitFrees,
  groupLimitCursor,
  parseGroupLimitCursor,
  heldBounds,
  toHeldGroup,
  gaugeBounds,
  toGroupGauge,
  positionIn,
  toSchedule,
  toToken,
  toSystemToken,
  toCredential,
  toWebhook,
  checkStorableTagFilter,
  checkOwnTenant,
  toTenant,
  type ParentState,
  QUOTA_SELECT,
  QUOTA_COLUMNS,
  toQuotas,
  limitedQuotas,
  overQuota,
  ENQUEUE_RATE_WINDOW_MS,
  toAuditEntry,
  auditCursor,
  checkQuotas,
  checkJobLogAppend,
  jobLogQuery,
  leaseKey,
  toJobLogAttempt,
  jobLogPageOf,
  checkJobLogPruneLimits,
  pruneBatch,
  JOB_LOG_CAP_SELECT,
  toTenantJobLogCaps,
  toJobLogUsage,
} from "../shared.js";
import {
  emptyCounts,
  type QueueRetentionPatch,
  type QueueRetentionUpdate,
  type RetentionDefaults,
  type RetentionResult,
  type QueueRetentionUsage,
  type ReplayBatch,
  type ReplayParams,
  type PurgeParams,
  type ArchivePurgeParams,
  type PurgeDone,
  type BatchInsertResult,
  type BatchTransition,
  type BatchCancellation,
  type BatchAddOptions,
  type BatchOperation,
  type BatchRetry,
  type NewBatch,
  type Recorded,
  type ClaimDeliveriesParams,
  type ClaimParams,
  type ClaimResult,
  type ClaimStats,
  type ConsumeResult,
  type ConsumerWrites,
  type EventConsumer,
  type EventLogStats,
  type EventWatchHandlers,
  type MetricIncrements,
  type PruneResult,
  type ExpireLeaseParams,
  type FireResult,
  type FireScheduleParams,
  type FlowCancellation,
  type InsertFlowResult,
  type InsertOptions,
  type InsertResult,
  type MarkDeadOptions,
  type TransitionOptions,
  type UpdateQueueOptions,
  type PromoteResult,
  type ExpireResult,
  tenantShare,
  type QueuePatch,
  type QueueUpdate,
  type StoredEvent,
  type JobTransition,
  type NewFlow,
  type NewJobEvent,
  type QueueWatch,
  type QueueWatchHandlers,
  type ReconcileResult,
  type SchedulePatch,
  type SystemStore,
  type TenantDelivery,
  type TenantStore,
  type TagChangeResult,
  type ApplyBulkParams,
  type BulkApplyResult,
  type BulkCandidates,
  type BulkPreview,
  type TransitionResult,
  type GroupLimitUpdate,
  type GroupLimitRemoval,
  type GroupLimitFilter,
  webhookConsumer,
  Credential,
  type WorkerChange,
  type WorkerFilter,
  type WorkerRegisterOptions,
  type WorkerRelease,
  type WorkerSweep,
  type WorkerSweepParams,
} from "../store.js";
import { DEFAULT_TENANT, effectiveQuotas, isTenantId, JOB_LOG_CAP_NAMES, NO_JOB_LOG_CAPS, NO_QUOTAS, QUOTA_NAMES, USAGE_COUNT_CAP, type NewTenant, type QuotaDefaults, type QuotaName, type Tenant, type TenantId, type TenantJobLogCaps, type TenantQuotas, type TenantStatus, type TenantUsage } from "../../core/tenant.js";
import { TenantGate } from "../tenant-gate.js";
import {
  JOB_LOG_LINE_OVERHEAD_BYTES,
  type JobLogAppendResult,
  type JobLogAttempt,
  type JobLogCaps,
  type JobLogInput,
  type JobLogPage,
  type JobLogPruneLimits,
  type JobLogPruneResult,
  type JobLogQuery,
  type JobLogSummary,
  type JobLogUsage,
  checkTenantJobLogCaps,
} from "../../core/job-logs.js";
import { checkSchemaName, isOpenTransaction, quoteIdent, sqlState, type Db, type Listener, type Queryable, type Row } from "./db.js";
import { PG_MIGRATIONS, PG_SCHEMA_MIGRATIONS, withSchema } from "./migrations.js";

export interface PostgresStoreOptions {
  db: Db;
  /** The schema that holds Conveyor's tables ("conveyor" by default). Created by migrate(). */
  schema?: string;
  /**
   * Tell idle workers in other processes about new work with LISTEN/NOTIFY (true by default). Off,
   * they find it by polling. (A pooler in transaction mode, say, can't keep a LISTEN.)
   */
  listen?: boolean;
  /** How long a tenant seen active is trusted before its views check it again (ms; see tenant-gate.ts). */
  tenantCheckMs?: number;
}

/**
 * The notification channel of a schema. Channel names are identifiers (63 bytes at most); a
 * long schema name is shortened, with a hash so that two schemas never share a channel.
 */
export function channelOf(schema: string): string {
  const name = `conveyor_${schema}`;
  return name.length <= 63 ? name : `conveyor_${schema.slice(0, 40)}_${createHash("sha256").update(schema).digest("hex").slice(0, 12)}`;
}

export const DEFAULT_SCHEMA = "conveyor";

/**
 * A wake-up notification's payload: "<tenant>:<queue>". Tenant ids have no ":", so the first one
 * separates the two (queue names may contain ":").
 */
export function wakePayload(tenantId: TenantId, queue: string): string {
  return `${tenantId}:${queue}`;
}

/** The tenant and queue of a payload (a bare queue name, from a release before tenants, is the default tenant's). */
export function parseWakePayload(payload: string): { tenantId: TenantId; queue: string } {
  const i = payload.indexOf(":");
  const tenant = i > 0 ? payload.slice(0, i) : "";
  if (!isTenantId(tenant)) return { tenantId: DEFAULT_TENANT, queue: payload };
  return { tenantId: tenant, queue: payload.slice(i + 1) };
}

/**
 * The payload of the notification a transaction that wrote events sends (on the schema's channel,
 * with the queues' wake-ups): it can't be a wake-up's "<tenant>:<queue>", which has a ":".
 */
export const EVENTS_NUDGE = "*events";

/** Rows an INSERT writes as a VALUES list (a parameter per value) before it uses arrays instead. */
const MAX_VALUES_ROWS = 50;

/** Jobs inserted by one multi-row statement at most (each takes a parameter per column). */
const MAX_ROWS_PER_INSERT = 100;

const UNFINISHED_SQL = UNFINISHED_STATES.map((s) => `'${s}'`).join(", ");
const FAILED_SQL = FAILED_STATES.map((s) => `'${s}'`).join(", ");
/** The states idx_jobs_expiring covers, written as its WHERE is, so that the planner can use it. */
const EXPIRABLE_SQL = EXPIRABLE_STATES.map((s) => `'${s}'`).join(", ");
/** The finished states retention deletes (idx_jobs_finished's WHERE). */
const RETAINED_SQL = FINISHED_RETAINED_STATES.map((s) => `'${s}'`).join(", ");
const UNIQUE_INDEX = "idx_jobs_unique_unfinished";
/**
 * A claim's rate limits: whether queue q has one, and the tokens in its bucket at $2 (now),
 * refilled from its settings (b: its rate_limit_buckets row; none is a full bucket). NULL for a
 * queue without a rate limit (CASE, so the division never sees an interval of 0). Elapsed time
 * is never negative, so a clock behind refilled_at adds nothing. See docs/fairness.md.
 * Only claims that name a rate-limited queue read buckets: the join and this expression cost
 * about 0.4 ms more to plan, and every statement is planned (no named prepared statements).
 */
const RATE_LIMITED = "q.rate_limit_max > 0 AND q.rate_limit_interval_ms > 0";
const BUCKET_TOKENS = `CASE WHEN NOT (${RATE_LIMITED}) THEN NULL
     WHEN b.tokens IS NULL THEN q.rate_limit_max::double precision
     ELSE least(q.rate_limit_max, b.tokens + greatest(0, $2 - b.refilled_at)::double precision * q.rate_limit_max / q.rate_limit_interval_ms) END`;

// A savepoint inside the caller's transaction: transaction control, kept out of the tenant view's
// own SQL (as BEGIN and COMMIT are, in Db.transaction). One statement each, on the transaction's client.
async function savepointStart(tx: Queryable): Promise<void> {
  await tx.query("SAVEPOINT conveyor_step");
}
async function savepointRelease(tx: Queryable): Promise<void> {
  await tx.query("RELEASE SAVEPOINT conveyor_step");
}
async function savepointRollback(tx: Queryable): Promise<void> {
  await tx.query("ROLLBACK TO SAVEPOINT conveyor_step");
}

/**
 * A job `j` that an unfinished job depends on (retention and purges keep it): from the job's own
 * edges (idx_job_deps_parent), each dependent's state by its primary key, in a scalar subquery,
 * which the planner can't turn into a join. Written as a join, without statistics (a table just
 * filled, before ANALYZE) the planner walked every unfinished job of the tenant for each
 * candidate: 16 s for a pass of 1000 with 2000 waiting jobs (bench/retention.ts, PGlite).
 */
const heldSql = (t: { deps: string; jobs: string }) =>
  `EXISTS (SELECT 1 FROM ${t.deps} d
            WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id
              AND (SELECT c.state FROM ${t.jobs} c WHERE c.id = d.child_id AND c.tenant_id = d.tenant_id) IN (${UNFINISHED_SQL}))`;

/** Carries a dry run's result out of its transaction, which is then rolled back. */
class DryRunDone extends Error {
  constructor(readonly result: unknown) {
    super("dry run");
  }
}

/** A statement failed because another job took a unique key in the meantime (see retryJob). */
const isKeyTaken = (err: unknown) => sqlState(err) === "23505" && (err as { constraint?: string }).constraint === UNIQUE_INDEX;
/** The unique constraint on schedules.name (PostgreSQL's default name for an inline UNIQUE). */
const SCHEDULE_NAME_KEY = "schedules_tenant_id_name_key";
/** Conflict target of the partial unique index on unfinished jobs' keys. */
const ON_KEY_CONFLICT = `ON CONFLICT (tenant_id, queue, unique_key) WHERE unique_key IS NOT NULL AND state IN (${UNFINISHED_SQL}) DO NOTHING`;

const JOB_COLUMNS = [
  "id", "queue", "name", "payload", "state", "priority", "attempts", "max_attempts", "backoff", "timeout_ms",
  "run_at", "created_at", "updated_at", "started_at", "finished_at", "worker_id", "lease_token",
  "lease_expires_at", "progress", "result", "last_error", "unique_key", "schedule_id", "flow_id", "flow_key",
  "terminated_by", "tenant_id", "traceparent", "group_key", "batch_id", "required_labels", "expires_at", "expire_after_ms", "concurrency_key", "tags",
] as const; // prettier-ignore

/** job_archive's job columns: JOB_COLUMNS without the deadline's (an archived job is finished), spelled out so the SQL audit sees tenant_id. */
const ARCHIVE_JOB_COLUMNS = [
  "id", "queue", "name", "payload", "state", "priority", "attempts", "max_attempts", "backoff", "timeout_ms",
  "run_at", "created_at", "updated_at", "started_at", "finished_at", "worker_id", "lease_token",
  "lease_expires_at", "progress", "result", "last_error", "unique_key", "schedule_id", "flow_id", "flow_key",
  "terminated_by", "tenant_id", "traceparent", "group_key", "batch_id", "required_labels", "tags",
] as const; // prettier-ignore

function jobValues(job: Unscoped<Job>, tenantId: TenantId): unknown[] {
  return [
    job.id,
    job.queue,
    job.name,
    JSON.stringify(job.payload ?? null),
    job.state,
    job.priority,
    job.attempts,
    job.maxAttempts,
    job.backoff ? JSON.stringify(job.backoff) : null,
    job.timeoutMs,
    job.runAt,
    job.createdAt,
    job.updatedAt,
    job.startedAt,
    job.finishedAt,
    job.workerId,
    job.leaseToken,
    job.leaseExpiresAt,
    job.progress,
    job.result === null || job.result === undefined ? null : JSON.stringify(job.result),
    job.lastError,
    job.uniqueKey,
    job.scheduleId,
    job.flowId ?? null,
    job.flowKey ?? null,
    job.terminatedBy ?? null,
    tenantId,
    job.traceparent ?? null,
    job.group ?? "",
    job.batchId ?? null,
    requiredLabelsColumn(job),
    job.expiresAt ?? null,
    job.expireAfterMs ?? null,
    job.concurrencyKey ?? null,
    storedTags(job),
  ];
}

/** The tenant's maxLabelsPerJob (quotas as read in the insert's transaction), for jobs that require labels. */
function labelQuota(jobs: Pick<Job, "requiredLabels">[], quotas: TenantQuotas, options: InsertOptions): void {
  if (jobs.some((j) => j.requiredLabels !== undefined)) checkLabelQuota(jobs, quotas, options.defaults);
}

/** A transition's result before its events are recorded. */
type Changed = Omit<TransitionResult, "events">;

/** A row of a job's history (job_events). */
type HistoryRow = NewJobEvent;

/** What a transaction writes with its events, in the same statement (recordEvents). */
interface Tail {
  history?: HistoryRow[];
  /** Wake-up notification payloads (wakePayload): work became claimable. */
  wake?: Iterable<string>;
  /** The history rows' jobs are checked to be of this tenant (not for jobs inserted by the same statement). */
  checkTenant?: TenantId;
}

/** What queuesToWake needs to know about a job that left active, when a RETURNING already read it. */
interface WakeInfo {
  /** Its queue's concurrency limit (0: none). */
  concurrency: number;
  /** Whether its concurrency group has a limit. */
  groupLimited: boolean;
}

/** WakeInfo from a row returned with queueConcurrencySql. */
const wakeInfo = (row: Row): WakeInfo => ({ concurrency: Number(row.queue_concurrency), groupLimited: row.group_limited === true });

const placeholders = (n: number, from = 1) => Array.from({ length: n }, (_, i) => `$${i + from}`).join(", ");


/** What a claim reads of a breaker's state (see claimLimit). */
type BreakerGateRow = { state: StoredBreakerState; openUntil: number | null };

/** Qualified table names. */
type Tables = Record<
  | "jobs"
  | "queues"
  | "events"
  | "schedules"
  | "webhooks"
  | "deliveries"
  | "tokens"
  | "deps"
  | "archive"
  | "flowEvents"
  | "migrations"
  | "tenants"
  | "systemTokens"
  | "audit"
  | "auditRetention"
  | "log"
  | "sequence"
  | "consumers"
  | "metrics"
  | "breakers"
  | "buckets"
  | "groups"
  | "batches"
  | "workers"
  | "groupLimits"
  | "logs"
  | "logAttempts"
  | "logUsage",
  string
>;

/**
 * The PostgreSQL store: the schema, the pool, LISTEN, and the sweeps across tenants (see
 * SystemStore). Everything else is done through a tenant's view, forTenant(id).
 */
function validJson(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

export class PostgresStore implements SystemStore {
  /** Transactions commit in any order: positions are given after commit (sequenceEvents). */
  readonly positionsOnInsert = false;
  get claimStats(): ClaimStats {
    return this.ctx.claimStats;
  }

  async addMetricSamples(samples: MetricSample[]): Promise<void> {
    if (samples.length === 0) return;
    await this.db.transaction((tx) => this.log.addMetricSamples(tx, { samples, maxQueues: Number.MAX_SAFE_INTEGER }));
  }
  readonly db: Db;
  readonly schema: string;
  /** Qualified table names. */
  private readonly t: Tables;
  private readonly views = new Map<TenantId, PostgresTenantStore>();
  private readonly gate: TenantGate;
  private readonly q: string;
  /** The LISTEN/NOTIFY channel of this schema. */
  readonly channel: string;
  private readonly listenEnabled: boolean;
  /** One listener connection for every watcher in this process, while there are any. */
  private listener?: Promise<Listener | undefined>;
  private watchers = new Set<QueueWatchHandlers>();
  private eventWatchers = new Set<EventWatchHandlers>();
  private readonly ctx: PgContext;
  private readonly log: PgEventLog;

  constructor(options: PostgresStoreOptions) {
    this.db = options.db;
    this.schema = checkSchemaName(options.schema ?? DEFAULT_SCHEMA);
    this.channel = channelOf(this.schema);
    this.listenEnabled = options.listen ?? true;
    this.gate = new TenantGate((id) => this.tenantStatus(id), options.tenantCheckMs);
    const q = (this.q = quoteIdent(this.schema));
    this.t = {
      jobs: `${q}.jobs`,
      queues: `${q}.queues`,
      events: `${q}.job_events`,
      schedules: `${q}.schedules`,
      webhooks: `${q}.webhooks`,
      deliveries: `${q}.webhook_deliveries`,
      tokens: `${q}.api_tokens`,
      deps: `${q}.job_dependencies`,
      archive: `${q}.job_archive`,
      flowEvents: `${q}.flow_events`,
      migrations: `${q}.schema_migrations`,
      tenants: `${q}.tenants`,
      systemTokens: `${q}.system_tokens`,
      audit: `${q}.audit_log`,
      auditRetention: `${q}.audit_retention`,
      log: `${q}.events`,
      sequence: `${q}.event_sequence`,
      consumers: `${q}.event_consumers`,
      metrics: `${q}.metric_samples`,
      breakers: `${q}.queue_breakers`,
      buckets: `${q}.rate_limit_buckets`,
      groups: `${q}.job_groups`,
      batches: `${q}.batches`,
      workers: `${q}.workers`,
      groupLimits: `${q}.group_limits`,
      logs: `${q}.job_logs`,
      logAttempts: `${q}.job_log_attempts`,
      logUsage: `${q}.job_log_usage`,
    };
    this.ctx = { db: this.db, schema: this.schema, channel: this.channel, t: this.t, state: { localSequencers: 0 }, claimStats: newClaimStats() };
    this.log = new PgEventLog(this.ctx);
  }

  /** The tenant's view; every call first passes the gate (the tenant exists and is active). */
  forTenant(id: TenantId): TenantStore {
    return this.gate.view(id, () => this.view(id));
  }

  /** The ungated view, for the sweeps' own transactions (which only pick active tenants' rows). */
  private view(id: TenantId): PostgresTenantStore {
    if (!isTenantId(id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(id)}`);
    let v = this.views.get(id);
    if (!v) this.views.set(id, (v = new PostgresTenantStore(this.ctx, this.log, id)));
    return v;
  }


  // ---------------------------------------------------------------------------------------------
  // Tenants

  private async tenantStatus(id: TenantId): Promise<TenantStatus | undefined> {
    const row = (await this.db.query<{ status: TenantStatus }>(`SELECT status FROM ${this.t.tenants} WHERE id = $1`, [id])).rows[0];
    return row?.status;
  }

  async insertTenant(t: NewTenant, audit?: AuditInput): Promise<void> {
    if (!isTenantId(t.id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(t.id)}`);
    const quotas: TenantQuotas = { ...NO_QUOTAS, ...t.quotas };
    checkQuotas(quotas);
    const caps: TenantJobLogCaps = { ...NO_JOB_LOG_CAPS, ...t.jobLogCaps };
    checkTenantJobLogCaps(caps);
    try {
      await this.db.transaction(async (tx) => {
        await tx.query(
          `INSERT INTO ${this.t.tenants} (id, name, status, created_at, updated_at, ${QUOTA_SELECT}, ${JOB_LOG_CAP_SELECT}) VALUES ($1, $2, $3, $4, $5, ${[...QUOTA_NAMES, ...JOB_LOG_CAP_NAMES].map((_, i) => "$" + (i + 6)).join(", ")})`,
          [t.id, t.name, t.status, t.createdAt, t.updatedAt, ...QUOTA_NAMES.map((q) => quotas[q]), ...JOB_LOG_CAP_NAMES.map((c) => caps[c])],
        );
        if (audit) await this.writeAudit(tx, t.id, audit);
      });
    } catch (err) {
      if (sqlState(err) === "23505") throw new ConflictError(`tenant ${t.id} already exists`);
      throw err;
    }
  }

  async getTenant(id: TenantId): Promise<Tenant | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.tenants} WHERE id = $1`, [id])).rows[0];
    return row ? toTenant(row) : undefined;
  }

  async listTenants(): Promise<Tenant[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.tenants} ORDER BY id`)).rows.map(toTenant);
  }

  async setTenantStatus(id: TenantId, status: TenantStatus, now: number, audit?: AuditInput): Promise<boolean> {
    return (await this.updateTenant(id, { status }, now, audit ? [audit] : [])) !== undefined;
  }

  async updateTenant(id: TenantId, patch: { status?: TenantStatus; quotas?: Partial<TenantQuotas> }, now: number, audit: AuditInput[] = []): Promise<Tenant | undefined> {
    const quotas = patch.quotas ?? {};
    checkQuotas(quotas);
    // One statement whatever is changed: each quota column is set only if the patch names it.
    const row = await this.db.transaction(async (tx) => {
      const updated = (
        await tx.query(
          `UPDATE ${this.t.tenants} SET status = COALESCE($1, status),
                  ${QUOTA_NAMES.map((q, i) => `${QUOTA_COLUMNS[q]} = CASE WHEN $${2 * i + 2} THEN $${2 * i + 3}::bigint ELSE ${QUOTA_COLUMNS[q]} END`).join(",\n                  ")},
                  updated_at = $${2 * QUOTA_NAMES.length + 2}
            WHERE id = $${2 * QUOTA_NAMES.length + 3} RETURNING *`,
          [patch.status ?? null, ...QUOTA_NAMES.flatMap((q) => [q in quotas, quotas[q] ?? null]), now, id],
        )
      ).rows[0];
      if (updated) for (const a of audit) await this.writeAudit(tx, id, a);
      return updated;
    });
    this.gate.forget(id);
    return row ? toTenant(row) : undefined;
  }

  async setTenantJobLogCaps(id: TenantId, caps: Partial<TenantJobLogCaps>, now: number, audit?: AuditInput): Promise<{ tenant: Tenant; events: RecordedEvent[] } | undefined> {
    // Through the tenant's own (ungated: a suspended tenant's caps can be set too) view, whose
    // statements are all the tenant's; the audit entry only if the caps changed.
    const res = await this.db.transaction(async (tx) => {
      const done = await this.view(id).writeJobLogCaps(tx, caps, now);
      if (done && done.events.length > 0 && audit) await this.writeAudit(tx, id, audit);
      return done;
    });
    return res && { tenant: toTenant(res.row), events: res.events };
  }

  async tenantUsage(id: TenantId, now: number): Promise<TenantUsage> {
    return this.view(id).usage(now);
  }

  // A tenant's group limits, whatever its status: its ungated view's, like tenantUsage. No SQL of
  // its own here, so every statement stays in the view, bound to the tenant.

  async setGroupLimit(id: TenantId, queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate> {
    const view = this.view(id);
    // Tenants are never deleted, so one that exists now still does when the limit is written.
    if ((await this.tenantStatus(id)) === undefined) throw new NotFoundError(`tenant ${id} not found`);
    return view.setGroupLimit(queue, concurrencyKey, limit, now, audit);
  }

  async getGroupLimit(id: TenantId, queue: string, concurrencyKey: string): Promise<GroupLimit | undefined> {
    return this.view(id).getGroupLimit(queue, concurrencyKey);
  }

  async listGroupLimits(id: TenantId, filter?: GroupLimitFilter): Promise<Page<GroupLimit>> {
    return this.view(id).listGroupLimits(filter);
  }

  async deleteGroupLimit(id: TenantId, queue: string, concurrencyKey: string, now: number, audit?: AuditInput): Promise<GroupLimitRemoval> {
    return this.view(id).deleteGroupLimit(queue, concurrencyKey, now, audit);
  }

  /** An audit entry about a tenant (its creation, status or quotas), in the caller's transaction. */
  private async writeAudit(tx: Queryable, tenant: TenantId, a: AuditInput): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.audit} (tenant_id, actor_kind, token_id, action, target_id, at, request_id, details) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
      [tenant, a.actor.kind, a.actor.tokenId, a.action, a.targetId, a.at, a.actor.requestId, a.details === undefined ? null : JSON.stringify(a.details)],
    );
  }

  async listAudit(filter: { tenantId?: TenantId; action?: AuditAction; cursor?: string; limit?: number }): Promise<Page<AuditEntry>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const rows = (
      await this.db.query(`SELECT * FROM ${this.t.audit} WHERE ($1::text IS NULL OR tenant_id = $1) AND ($4::text IS NULL OR action = $4) AND id < $2 ORDER BY id DESC LIMIT $3`, [
        filter.tenantId ?? null,
        auditCursor(filter.cursor) ?? Number.MAX_SAFE_INTEGER,
        limit + 1,
        filter.action ?? null,
      ])
    ).rows;
    const items = rows.slice(0, limit).map(toAuditEntry);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }

  /**
   * The retention sweep: moves the retention cutoff forward to `ts` (never back), which is what lets
   * the database's guard allow the delete, then deletes at most `limit` entries older than it.
   */
  async deleteAuditBefore(ts: number, limit: number): Promise<number> {
    return this.db.transaction(async (tx) => {
      await tx.query(`UPDATE ${this.t.auditRetention} SET cutoff = GREATEST(cutoff, $1) WHERE id = 1`, [ts]);
      return (await tx.query(`DELETE FROM ${this.t.audit} WHERE id IN (SELECT id FROM ${this.t.audit} WHERE at < $1 ORDER BY at, id LIMIT $2)`, [ts, limit])).rowCount;
    });
  }

  async assertTenant(id: TenantId): Promise<void> {
    return this.gate.check(id);
  }

  // ---------------------------------------------------------------------------------------------
  // Schema

  /**
   * Bring the schema up to date with the shared runner. Each step runs in a transaction holding
   * an advisory lock for this schema, so processes starting together take turns; the first one
   * creates the schema.
   */
  async migrate(): Promise<number> {
    return runMigrations(
      {
        readState: () => this.migrationState(this.db),
        step: (plan) =>
          this.db.transaction(async (tx) => {
            // A migration may run longer than the statement_timeout normal work gets (building an
            // index on a big table); waiting for its locks is limited separately.
            await tx.query("SET LOCAL statement_timeout = 0");
            await tx.query("SET LOCAL lock_timeout = '30s'");
            await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:migrate'), hashtext($1))", [this.schema]);
            const exists = (await tx.query<{ ok: boolean }>("SELECT to_regnamespace($1) IS NOT NULL AS ok", [this.q])).rows[0]!.ok;
            if (!exists) await tx.exec(`CREATE SCHEMA ${this.q}`);
            const p = plan(await this.migrationState(tx));
            if (isDone(p)) return p;
            await tx.exec(withSchema(PG_SCHEMA_MIGRATIONS, this.q));
            for (const m of p.record) await this.recordMigration(tx, m, null);
            if (p.apply) {
              await tx.exec(withSchema(p.apply.sql, this.q));
              await this.recordMigration(tx, p.apply, Date.now());
            }
            return p;
          }),
      },
      PG_MIGRATIONS,
    );
  }

  /** The state in one statement (one snapshot): the version is the highest migration recorded. */
  private async migrationState(q: Queryable): Promise<MigrationState> {
    const table = (await q.query<{ t: string | null }>("SELECT to_regclass($1)::text AS t", [this.t.migrations])).rows[0]!.t;
    if (table === null) return { version: 0, recorded: [] };
    const rows = (
      await q.query<{ version: number; name: string; checksum: string; applied_at: number | null }>(
        `SELECT version, name, checksum, applied_at FROM ${this.t.migrations} ORDER BY version`,
      )
    ).rows;
    return {
      version: rows.at(-1)?.version ?? 0,
      recorded: rows.map((r) => ({ version: r.version, checksum: r.checksum, name: r.name, appliedAt: r.applied_at })),
    };
  }

  /** Whether the schema exists yet (migrate() creates it). */
  async schemaExists(): Promise<boolean> {
    return (await this.db.query("SELECT 1 FROM pg_namespace WHERE nspname = $1", [this.schema])).rows.length > 0;
  }

  /** Where the schema stands; the pending migrations' SQL is shown as it would run, in this schema. */
  async migrationStatus(): Promise<MigrationStatus> {
    const status = migrationStatus(PG_MIGRATIONS, await this.migrationState(this.db));
    return { ...status, pending: status.pending.map((m) => ({ ...m, sql: withSchema(m.sql, this.q) })) };
  }

  private async recordMigration(tx: Queryable, m: Migration, appliedAt: number | null): Promise<void> {
    await tx.query(`INSERT INTO ${this.t.migrations} (version, name, checksum, applied_at) VALUES ($1, $2, $3, $4)`, [
      m.version,
      m.name,
      m.checksum,
      appliedAt,
    ]);
  }

  async close(): Promise<void> {
    this.watchers.clear();
    this.eventWatchers.clear();
    await this.stopListening();
    await this.db.close();
  }

  // ---------------------------------------------------------------------------------------------
  // Wake-ups (LISTEN/NOTIFY)

  /**
   * Watch for work made available by other connections: every operation that can make a job
   * claimable notifies the schema's channel with the job's queue, in its own transaction, so the
   * notification is delivered when, and only if, it commits. Undefined if LISTEN is off or the
   * database can't (PGlite).
   */
  async watchQueues(handlers: QueueWatchHandlers): Promise<QueueWatch | undefined> {
    if (!this.listenEnabled || !this.db.listen) return undefined;
    this.watchers.add(handlers);
    await this.listen();
    return {
      close: async () => {
        this.watchers.delete(handlers);
        await this.stopListeningIfUnused();
      },
    };
  }

  /**
   * Be told when another connection has committed events (EVENTS_NUDGE), for the sequencer. On
   * the same listener connection as queue wake-ups.
   */
  async watchEvents(handlers: EventWatchHandlers): Promise<QueueWatch | undefined> {
    if (!this.listenEnabled || !this.db.listen) return undefined;
    this.eventWatchers.add(handlers);
    await this.listen();
    return {
      close: async () => {
        this.eventWatchers.delete(handlers);
        await this.stopListeningIfUnused();
      },
    };
  }

  sequencerRunning(running: boolean): void {
    this.ctx.state.localSequencers = Math.max(0, this.ctx.state.localSequencers + (running ? 1 : -1));
  }

  /** The one listener connection of this store, started by the first watcher. */
  private async listen(): Promise<void> {
    this.listener ??= this.db
      .listen!(this.channel, {
        onNotify: (payload) => {
          if (payload === EVENTS_NUDGE) {
            for (const w of this.eventWatchers) w.onEvents();
            return;
          }
          const { tenantId, queue } = parseWakePayload(payload);
          for (const w of this.watchers) w.onWake(queue, tenantId);
        },
        onReconnect: () => {
          for (const w of this.watchers) w.onReconnect?.();
          for (const w of this.eventWatchers) w.onReconnect?.();
        },
      })
      .catch(() => undefined);
    await this.listener;
  }

  private async stopListeningIfUnused(): Promise<void> {
    if (this.watchers.size === 0 && this.eventWatchers.size === 0) await this.stopListening();
  }

  private async stopListening(): Promise<void> {
    const listener = this.listener;
    this.listener = undefined;
    await (await listener)?.close();
  }

  // ---------------------------------------------------------------------------------------------
  // Sweeps, across tenants: each row carries its tenant, and writes that follow go through its view.

  /**
   * Find blocked jobs whose parents (in their own tenant) no longer keep them blocked, then settle
   * each through its tenant's view, all in one transaction.
   */
  async reconcileBlocked(now: number, limit: number): Promise<ReconcileResult> {
    return this.db.transaction(async (tx) => {
      const rows = (
        await tx.query<{ tenant_id: TenantId; id: string }>(
          `SELECT j.tenant_id, j.id FROM ${this.t.jobs} j JOIN ${this.t.tenants} t ON t.id = j.tenant_id AND t.status = 'active'
            WHERE j.state = 'blocked' AND (
             NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
                          WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id AND p.state IN (${UNFINISHED_SQL}))
             OR EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
                         WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id AND d.on_failure = 'fail' AND p.state IN (${FAILED_SQL}))
             OR EXISTS (SELECT 1 FROM ${this.t.deps} d
                         WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id
                           AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} p WHERE p.id = d.parent_id AND p.tenant_id = d.tenant_id)))
           ORDER BY j.id LIMIT $1`,
          [limit],
        )
      ).rows;
      const byTenant = new Map<TenantId, string[]>();
      for (const r of rows) byTenant.set(r.tenant_id, [...(byTenant.get(r.tenant_id) ?? []), r.id]);
      const result: Omit<ReconcileResult, "events"> = { jobs: [], flowOutcomes: [] };
      for (const [tenant, ids] of byTenant) {
        const settled = await this.view(tenant).settleBlocked(tx, ids, now);
        result.jobs.push(...settled.jobs);
        result.flowOutcomes.push(...settled.flowOutcomes);
      }
      return { ...result, events: await this.log.recordEvents(tx, { kind: "reconcile", jobs: result.jobs, flowOutcomes: result.flowOutcomes, at: now }) };
    });
  }

  async findExpiredLeases(now: number, limit: number): Promise<Job[]> {
    const rows = (
      await this.db.query(
        `SELECT j.* FROM ${this.t.jobs} j JOIN ${this.t.tenants} t ON t.id = j.tenant_id AND t.status = 'active'
          WHERE j.state = 'active' AND j.lease_expires_at < $1 ORDER BY j.lease_expires_at, j.id LIMIT $2`,
        [now, limit],
      )
    ).rows;
    return rows.map(toJob);
  }

  /**
   * The rows are picked in a CTE: a locking CTE runs once. (As `id IN (subquery ... LIMIT n FOR
   * UPDATE)`, the planner may rescan the subquery for every row, and each rescan skips the rows
   * already updated and finds new ones, so every delayed job is promoted whatever the limit.)
   * The condition is repeated outside it: a row that another transaction changed since it was
   * picked (promoted and claimed, say) is re-checked against its latest version, and left alone.
   * Rows another promoter holds are skipped, not waited for. Fair between tenants: each active
   * tenant with due jobs gets its share (tenantShare) of `limit`, picked per tenant (LATERAL).
   */
  async promoteDelayed(now: number, limit: number): Promise<PromoteResult> {
    return this.db.transaction(async (tx) => {
      const jobs = (
        await tx.query(
          `WITH due AS (
             SELECT t.id FROM ${this.t.tenants} t
              WHERE t.status = 'active'
                AND EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = t.id AND j.state = 'delayed' AND j.run_at <= $1)),
           share AS (SELECT GREATEST(1, CEIL($2::numeric / GREATEST(count(*), 1)))::int AS n FROM due),
           picked AS (
             SELECT p.id FROM due CROSS JOIN share CROSS JOIN LATERAL (
               SELECT j.id FROM ${this.t.jobs} j
                WHERE j.tenant_id = due.id AND j.state = 'delayed' AND j.run_at <= $1
                ORDER BY j.run_at, j.id LIMIT share.n FOR UPDATE SKIP LOCKED) p)
           UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1
             FROM picked WHERE j.id = picked.id AND j.state = 'delayed' AND j.run_at <= $1
           RETURNING j.*`,
          [now, limit],
        )
      ).rows
        .map(toJob)
        .sort((a, b) => a.runAt - b.runAt || (a.id < b.id ? -1 : 1));
      // A notification per tenant and queue that got jobs, delivered when this commits.
      const wake = [...new Set(jobs.map((j) => wakePayload(j.tenantId, j.queue)))];
      return { jobs, events: await this.log.recordEvents(tx, { kind: "promote", jobs, at: now }, { wake }) };
    });
  }

  /**
   * The expiry sweep across active tenants, in one transaction, a fair share each (see
   * SystemStore.expireOverdue). The tenants come from the registry's read (listTenants), made
   * before the transaction (nothing but the transaction's own work is awaited in it); every
   * statement in it is one tenant's (its view's), and checks again that the tenant is active.
   */
  async expireOverdue(now: number, limit: number): Promise<ExpireResult> {
    const tenants = (await this.listTenants()).filter((t) => t.status === "active").map((t) => t.id);
    return this.db.transaction(async (tx) => {
      // (Called as this.view(id).helper(tx): the form the transaction audit follows into the helper.)
      const due: TenantId[] = [];
      for (const id of tenants) if (await this.view(id).hasOverdue(tx, now)) due.push(id);
      const share = tenantShare(limit, due.length);
      const result: Omit<ExpireResult, "events"> = { jobs: [], dependents: [], flowOutcomes: [] };
      const wake: string[] = [];
      for (const id of due) {
        const r = await this.view(id).expireDue(tx, now, share);
        result.jobs.push(...r.jobs);
        result.dependents.push(...r.dependents);
        result.flowOutcomes.push(...r.flowOutcomes);
        wake.push(...r.wake);
      }
      result.jobs.sort((a, b) => a.job.expiresAt! - b.job.expiresAt! || (a.job.id < b.job.id ? -1 : 1));
      return { ...result, events: await this.log.recordEvents(tx, { kind: "expire", ...result, at: now }, { wake }) };
    });
  }

  /**
   * Retention: completed, cancelled and expired jobs finished before `ts`, except those with an unfinished
   * dependent. The candidates are locked first, then deleted by a second statement that checks
   * for dependents again: it sees a dependent whose insert committed while this waited for the lock
   * (one statement would check against what it saw when it started, and delete the job anyway).
   */
  async deleteFinishedBefore(ts: number, limit: number): Promise<number> {
    // A job of an unfinished (open or running) batch is kept, however old: checked when picked and
    // again by the delete (which sees a batch reopened by a retry that committed meanwhile).
    const noUnfinishedDependent = `NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
                                                WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id AND c.state IN (${UNFINISHED_SQL}))
                                   AND (j.batch_id IS NULL OR NOT EXISTS (SELECT 1 FROM ${this.t.batches} b WHERE b.id = j.batch_id AND b.tenant_id = j.tenant_id AND b.state IN ('open', 'running')))`;
    // (j.batch_id IS NULL OR ...: as an anti-join against batches, which is often empty, the planner
    // expects almost no row to pass and scans every finished job instead of reading the first few by index.)
    const deleted = await this.db.transaction(async (tx) => {
      // Fair between tenants, like promoteDelayed: each active tenant with expired jobs gets its share.
      const ids = (
        await tx.query<{ id: string }>(
          `WITH due AS (
             SELECT t.id FROM ${this.t.tenants} t
              WHERE t.status = 'active'
                AND EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = t.id AND j.state IN (${RETAINED_SQL}) AND j.finished_at < $1)),
           share AS (SELECT GREATEST(1, CEIL($2::numeric / GREATEST(count(*), 1)))::int AS n FROM due)
           SELECT p.id FROM due CROSS JOIN share CROSS JOIN LATERAL (
             SELECT j.id FROM ${this.t.jobs} j
              WHERE j.tenant_id = due.id AND j.state IN (${RETAINED_SQL}) AND j.finished_at < $1 AND ${noUnfinishedDependent}
              ORDER BY j.finished_at, j.id LIMIT share.n FOR UPDATE OF j SKIP LOCKED) p`,
          [ts, limit],
        )
      ).rows.map((r) => r.id);
      const deleted = ids.length === 0 ? 0 : (await tx.query(`DELETE FROM ${this.t.jobs} j WHERE j.id = ANY($1::text[]) AND ${noUnfinishedDependent}`, [ids])).rowCount;
      // A verdict goes once its flow has no jobs left (see SqliteStore).
      await tx.query(
        `DELETE FROM ${this.t.flowEvents} f WHERE f.at < $1
            AND f.tenant_id IN (SELECT id FROM ${this.t.tenants} WHERE status = 'active')
            AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.flow_id = f.flow_id AND j.tenant_id = f.tenant_id)`,
        [ts],
      );
      return deleted;
    });
    await this.deleteFinishedBatches(ts, limit);
    return deleted;
  }

  /**
   * Finished batches finished before \`ts\` with no job left, live or archived (retention): each
   * active tenant that has some, through its own view (every statement of it bound to the
   * tenant), a fair share of \`limit\` each, each tenant in a transaction of its own.
   */
  private async deleteFinishedBatches(ts: number, limit: number): Promise<void> {
    const due: TenantId[] = [];
    for (const t of await this.listTenants()) if (t.status === "active" && (await this.view(t.id).hasFinishedBatchesBefore(ts))) due.push(t.id);
    const share = tenantShare(limit, due.length);
    for (const id of due) await this.view(id).deleteFinishedBatchesBefore(ts, share);
  }

  /**
   * One retention pass (docs/retention.md), in one transaction. The rows are picked without
   * locks, then locked FOR UPDATE SKIP LOCKED with their state and finished_at checked again (a
   * job retried meanwhile no longer matches), then deleted by a later statement that checks for
   * unfinished dependents again (as deleteFinishedBefore). A pass running at the same time skips
   * the rows this one holds, and no longer finds the ones it deleted: each job is deleted, and
   * counted, once.
   */
  async deleteExpiredJobs(now: number, defaults: RetentionDefaults, limit: number): Promise<RetentionResult> {
    const result = await this.expireJobs(now, defaults, limit);
    // Then the finished batches the global window has passed, with no job left (as deleteFinishedBefore).
    if (defaults.completedMaxAgeMs > 0) await this.deleteFinishedBatches(now - defaults.completedMaxAgeMs, limit);
    return result;
  }

  private async expireJobs(now: number, defaults: RetentionDefaults, limit: number): Promise<RetentionResult> {
    // A job of an unfinished (open or running) batch is kept too, however old.
    const noUnfinishedDependent = `NOT (${heldSql(this.t)}
      OR EXISTS (SELECT 1 FROM ${this.t.batches} b WHERE b.id = j.batch_id AND b.tenant_id = j.tenant_id AND b.state IN ('open', 'running')))`;
    return this.db.transaction(async (tx) => {
      // Each (tenant, queue, state) group of finished jobs in an active tenant, with its queue's
      // limits: a loose scan of idx_jobs_retention, one seek per group.
      const rows = (
        await tx.query(
          `WITH RECURSIVE g AS (
             (SELECT j.tenant_id, j.queue, j.state FROM ${this.t.jobs} j
               WHERE j.state IN ('completed', 'cancelled', 'dead', 'expired') ORDER BY j.tenant_id, j.queue, j.state LIMIT 1)
             UNION ALL
             SELECT n.tenant_id, n.queue, n.state FROM g CROSS JOIN LATERAL (
               SELECT j.tenant_id, j.queue, j.state FROM ${this.t.jobs} j
                WHERE j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.tenant_id, j.queue, j.state) > (g.tenant_id, g.queue, g.state)
                ORDER BY j.tenant_id, j.queue, j.state LIMIT 1) n)
           SELECT g.tenant_id, g.queue, g.state, q.completed_max_age_ms, q.cancelled_max_age_ms, q.dead_max_age_ms,
                  q.completed_max_count, q.cancelled_max_count, q.dead_max_count, q.archive
             FROM g JOIN ${this.t.tenants} t ON t.id = g.tenant_id AND t.status = 'active'
             LEFT JOIN ${this.t.queues} q ON q.tenant_id = g.tenant_id AND q.name = g.queue`,
        )
      ).rows;
      const groups = rows
        .map((r) => {
          const settings = toQueueRetention(r);
          return { tenant: String(r.tenant_id), queue: String(r.queue), state: r.state as FinishedGroupState, limits: retentionLimits(r.state as FinishedGroupState, settings, defaults), archive: settings.archive };
        })
        .filter((g) => g.limits.maxAgeMs > 0 || g.limits.maxCount !== null);
      if (groups.length === 0) {
        await this.deleteVerdicts(tx, now, defaults);
        return { deleted: 0, archived: 0 };
      }
      // For groups with a count limit, the maxCount-th newest job: older ones are over it.
      const capped = groups.map((g, i) => ({ ...g, i })).filter((g) => g.limits.maxCount !== null);
      const nth = new Map<number, RetentionKey>();
      if (capped.length > 0) {
        const res = await tx.query(
          `SELECT g.i, b.finished_at, b.id
             FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::int[]) AS g(tenant_id, queue, state, n, i)
             CROSS JOIN LATERAL (
               SELECT j.finished_at, j.id FROM ${this.t.jobs} j
                WHERE j.tenant_id = g.tenant_id COLLATE "C" AND j.queue = g.queue COLLATE "C" AND j.state = g.state COLLATE "C"
                  AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND j.finished_at IS NOT NULL
                ORDER BY j.finished_at DESC, j.id DESC OFFSET g.n - 1 LIMIT 1) b`,
          [capped.map((g) => g.tenant), capped.map((g) => g.queue), capped.map((g) => g.state), capped.map((g) => g.limits.maxCount), capped.map((g) => g.i)],
        );
        for (const r of res.rows) nth.set(Number(r.i), { finishedAt: Number(r.finished_at), id: String(r.id) });
      }
      const candidatesByBound = groups.flatMap((g, i) => {
        const bound = retentionBound(now, g.limits, nth.get(i));
        return bound ? [{ ...g, bound }] : [];
      });
      // A queue being purged is left for the next pass: the purge holds the queue's purge lock,
      // and this pass only tries it (so neither waits for the other). Held until this commits, so a
      // purge of the queue that starts meanwhile waits for this pass, then counts what it left.
      const pairs = [...new Map(candidatesByBound.map((g) => [`${g.tenant}\u0001${g.queue}`, g])).values()];
      const free = new Set(
        pairs.length === 0
          ? []
          : (
              await tx.query<{ tenant: string; queue: string }>(
                `SELECT u.tenant, u.queue FROM unnest($1::text[], $2::text[]) AS u(tenant, queue)
                  WHERE pg_try_advisory_xact_lock(hashtext('conveyor:purge'), hashtext($3 || chr(1) || u.tenant || chr(1) || u.queue))`,
                [pairs.map((g) => g.tenant), pairs.map((g) => g.queue), this.schema],
              )
            ).rows.map((r) => `${r.tenant}\u0001${r.queue}`),
      );
      const bounded = candidatesByBound.filter((g) => free.has(`${g.tenant}\u0001${g.queue}`));
      let deleted = 0;
      let archived = 0;
      if (bounded.length > 0) {
        // Fair between tenants, like promoteDelayed: each tenant with something to delete gets its
        // share, its oldest first across its groups.
        // The literal state list lets the planner use the partial idx_jobs_retention; LATERAL ...
        // LIMIT 1 keeps the check for something to delete a probe per group (as an EXISTS, it
        // can be planned as a semi-join over every finished job).
        const groupJobs = `j.tenant_id = due.tenant_id AND j.queue = due.queue AND j.state = due.state AND j.state IN ('completed', 'cancelled', 'dead', 'expired')
                           AND (j.finished_at, j.id) < (due.bf, due.bid)`;
        const locked = (
          await tx.query<{ id: string; tenant_id: string; queue: string; state: FinishedGroupState; finished_at: string | number }>(
            `WITH g AS (
               SELECT u.tenant_id COLLATE "C" AS tenant_id, u.queue COLLATE "C" AS queue, u.state COLLATE "C" AS state, u.bf, u.bid COLLATE "C" AS bid
                 FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::text[]) AS u(tenant_id, queue, state, bf, bid)),
             due AS (
               SELECT due.* FROM g due CROSS JOIN LATERAL (
                 SELECT 1 FROM ${this.t.jobs} j WHERE ${groupJobs} AND ${noUnfinishedDependent} LIMIT 1) x),
             share AS (SELECT GREATEST(1, CEIL($6::numeric / GREATEST(count(DISTINCT tenant_id), 1)))::int AS n FROM due),
             cand AS (
               SELECT due.tenant_id AS t, c.id, c.state, c.finished_at FROM due CROSS JOIN share CROSS JOIN LATERAL (
                 SELECT j.id, j.state, j.finished_at FROM ${this.t.jobs} j
                  WHERE ${groupJobs} AND ${noUnfinishedDependent}
                  ORDER BY j.finished_at, j.id LIMIT share.n) c),
             ranked AS (
               SELECT x.id, x.state, x.finished_at FROM share CROSS JOIN (
                 SELECT cand.*, row_number() OVER (PARTITION BY cand.t ORDER BY cand.finished_at, cand.id) AS r FROM cand) x
                WHERE x.r <= share.n)
             SELECT j.id, j.tenant_id, j.queue, j.state, j.finished_at FROM ${this.t.jobs} j JOIN ranked r ON r.id = j.id
              WHERE j.state = r.state AND j.finished_at = r.finished_at
              FOR UPDATE OF j SKIP LOCKED`,
            [
              bounded.map((g) => g.tenant),
              bounded.map((g) => g.queue),
              bounded.map((g) => g.state),
              bounded.map((g) => g.bound.finishedAt),
              bounded.map((g) => g.bound.id),
              limit,
            ],
          )
        ).rows;
        // In queues with archive on, each job is copied with its reason; the rest are just deleted.
        const groupOf = new Map(bounded.map((g) => [`${g.tenant}\u0001${g.queue}\u0001${g.state}`, g]));
        const plain: string[] = [];
        const toArchive: { id: string; reason: ArchiveReason }[] = [];
        for (const r of locked) {
          const g = groupOf.get(`${r.tenant_id}\u0001${r.queue}\u0001${r.state}`)!;
          if (g.archive && r.state !== "expired") toArchive.push({ id: r.id, reason: archiveReason(now, g.limits, Number(r.finished_at)) });
          else plain.push(r.id);
        }
        if (locked.length > 0) {
          // One statement, after the lock (so it sees dependents committed meanwhile, as
          // deleteFinishedBefore): the copies, then the delete of what was copied and of the plain
          // ones. A copy whose id is in the archive already is skipped, and its job stays.
          const res = await tx.query<{ id: string; tenant_id: string; queue: string; state: FinishedGroupState; archived: boolean }>(
            `WITH arch AS (
               INSERT INTO ${this.t.archive} (${ARCHIVED_JOB_COLUMNS}, dependencies, archived_at, archive_reason)
               SELECT ${ARCHIVED_JOB_COLUMNS.split(", ").map((c) => `j.${c}`).join(", ")},
                      COALESCE((SELECT json_agg(json_build_object('parentId', d.parent_id, 'onFailure', d.on_failure) ORDER BY d.parent_id)::text
                                  FROM ${this.t.deps} d WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id), '[]'),
                      $3, a.reason
                 FROM ${this.t.jobs} j JOIN unnest($1::text[], $2::text[]) AS a(id, reason) ON j.id = a.id COLLATE "C"
                WHERE ${noUnfinishedDependent}
               ON CONFLICT (id) DO NOTHING
               RETURNING id),
             gone AS (
               DELETE FROM ${this.t.jobs} j
                WHERE (j.id = ANY($4::text[]) AND ${noUnfinishedDependent}) OR j.id IN (SELECT id FROM arch)
               RETURNING j.id, j.tenant_id, j.queue, j.state)
             SELECT gone.*, gone.id IN (SELECT id FROM arch) AS archived FROM gone`,
            [toArchive.map((a) => a.id), toArchive.map((a) => a.reason), now, plain],
          );
          // Exactly what this statement deleted (and archived): the pass's trail, per tenant.
          const tallies = new Map<string, CleanupTally>();
          for (const r of res.rows) {
            if (!tallies.has(r.tenant_id)) tallies.set(r.tenant_id, new CleanupTally());
            tallies.get(r.tenant_id)!.add(r.queue, r.state, r.archived);
          }
          deleted = res.rows.length;
          archived = res.rows.filter((r) => r.archived).length;
          for (const [tenant, tally] of [...tallies].sort(([a], [b]) => (a < b ? -1 : 1))) {
            await this.writeAudit(tx, tenant as TenantId, tally.audit(now));
            await this.log.addMetricSamples(tx, { samples: tally.samples(tenant as TenantId), maxQueues: 0 });
          }
        }
      }
      await this.deleteVerdicts(tx, now, defaults);
      return { deleted, archived };
    });
  }

  /**
   * Flow verdicts as in deleteFinishedBefore, by the global window (kept while it is off). Locked
   * first (SKIP LOCKED: a restore holding one keeps it), then deleted by a later statement that
   * checks again that the flow has no jobs: it sees a job a restore committed meanwhile.
   */
  private async deleteVerdicts(tx: Queryable, now: number, defaults: RetentionDefaults): Promise<void> {
    if (defaults.completedMaxAgeMs <= 0) return;
    const noJobs = `NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.flow_id = f.flow_id AND j.tenant_id = f.tenant_id)`;
    const flows = (
      await tx.query<{ flow_id: string }>(
        `SELECT f.flow_id FROM ${this.t.flowEvents} f WHERE f.at < $1
            AND f.tenant_id IN (SELECT id FROM ${this.t.tenants} WHERE status = 'active') AND ${noJobs}
          FOR UPDATE OF f SKIP LOCKED`,
        [now - defaults.completedMaxAgeMs],
      )
    ).rows.map((r) => r.flow_id);
    if (flows.length > 0) await tx.query(`DELETE FROM ${this.t.flowEvents} f WHERE f.flow_id = ANY($1::text[]) AND ${noJobs}`, [flows]);
  }

  async findDueSchedules(now: number, limit: number): Promise<Schedule[]> {
    return (
      await this.db.query(
        `SELECT s.* FROM ${this.t.schedules} s JOIN ${this.t.tenants} t ON t.id = s.tenant_id AND t.status = 'active'
          WHERE s.enabled AND s.next_run_at <= $1 ORDER BY s.next_run_at, s.id LIMIT $2`,
        [now, limit],
      )
    ).rows.map(toSchedule);
  }
  async findPendingDeliveries(limit: number): Promise<TenantDelivery[]> {
    // NULLS FIRST: SQLite's order, where NULL sorts before any number.
    return (
      await this.db.query(
        `SELECT d.*, w.tenant_id FROM ${this.t.deliveries} d JOIN ${this.t.webhooks} w ON w.id = d.webhook_id
           JOIN ${this.t.tenants} t ON t.id = w.tenant_id AND t.status = 'active'
          WHERE d.status = 'pending' ORDER BY d.next_attempt_at NULLS FIRST, d.created_at, d.id LIMIT $1`,
        [limit],
      )
    ).rows.map((r) => ({ ...toDelivery(r), tenantId: r.tenant_id as TenantId }));
  }

  // ---------------------------------------------------------------------------------------------
  // The event log, across tenants

  /**
   * Give committed events their positions, in id order, up to `limit`. Identity values are drawn
   * when a row is inserted, but transactions commit in any order, so a reader going by id could
   * pass an id whose transaction commits later, and never see it. Positions are given here
   * instead, after commit, one round at a time (an advisory lock; a round that finds it held does
   * nothing), and each round commits before the next can start: positions become visible in
   * order, so a reader that has seen position p has seen every position before it. One order for
   * every tenant's events.
   *
   * A job's events stay in order: each is written while its transaction holds the job's row, so
   * the earlier one had committed (and was visible) before the later one was written; they are
   * given positions in the same round, in id order, or the earlier one in an earlier round.
   */
  async sequenceEvents(limit: number): Promise<number> {
    return this.db.transaction(async (tx) => {
      const lock = await tx.query<{ ok: boolean }>("SELECT pg_try_advisory_xact_lock(hashtext('conveyor:sequence'), hashtext($1)) AS ok", [this.schema]);
      if (!lock.rows[0]!.ok) return 0;
      // One statement, after the lock (so its snapshot sees every round that committed before):
      // pick the committed rows without a position, in id order; move the counter by their number
      // (not at all for none); number them from where it was.
      const res = await tx.query<{ n: number }>(
        `WITH picked AS (
           SELECT id, row_number() OVER (ORDER BY id) AS n FROM (
             SELECT id FROM ${this.t.log} WHERE position IS NULL ORDER BY id LIMIT $1) p),
         total AS (SELECT count(*) AS c FROM picked),
         bumped AS (
           INSERT INTO ${this.t.sequence} (id, last_position) SELECT 1, c FROM total WHERE c > 0
             ON CONFLICT (id) DO UPDATE SET last_position = ${this.t.sequence}.last_position + excluded.last_position
           RETURNING last_position),
         numbered AS (
           UPDATE ${this.t.log} e SET position = b.last_position - t.c + p.n
             FROM picked p, bumped b, total t
            WHERE e.id = p.id AND e.position IS NULL
           RETURNING 1)
         SELECT count(*) AS n FROM numbered`,
        [limit],
      );
      return Number(res.rows[0]!.n);
    });
  }

  async listEvents(opts: { after?: number; limit?: number } = {}): Promise<StoredEvent[]> {
    return this.log.listEvents(undefined, opts);
  }

  async lastEventPosition(): Promise<number> {
    return this.log.lastPosition();
  }

  async registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    return this.log.registerConsumer("", name, from, now);
  }

  async listConsumers(): Promise<EventConsumer[]> {
    return this.log.listConsumers(undefined);
  }

  async deleteConsumer(name: string): Promise<boolean> {
    return (await this.db.query(`DELETE FROM ${this.t.consumers} WHERE tenant_id = '' AND name = $1`, [name])).rowCount > 0;
  }

  async consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.log.consumeEvents("", name, limit, handle, now);
  }

  async eventLogStats(): Promise<EventLogStats> {
    // One statement for the totals, one for the consumers: each a consistent snapshot.
    const totals = (
      await this.db.query<{ n: number; unsequenced: number; oldest: number | null; last: number; oldest_unsequenced_at: number | null }>(
        `SELECT (SELECT count(*) FROM ${this.t.log}) AS n,
                (SELECT count(*) FROM ${this.t.log} WHERE position IS NULL) AS unsequenced,
                (SELECT min(position) FROM ${this.t.log}) AS oldest,
                ${this.log.lastPositionSql} AS last,
                (SELECT at FROM ${this.t.log} WHERE position IS NULL ORDER BY id LIMIT 1) AS oldest_unsequenced_at`,
      )
    ).rows[0]!;
    const consumers = (
      await this.db.query<Row & { first_at: number | null }>(
        `SELECT c.*, (SELECT at FROM ${this.t.log} e WHERE e.position > c.position ORDER BY e.position LIMIT 1) AS first_at
           FROM ${this.t.consumers} c ORDER BY c.tenant_id, c.name`,
      )
    ).rows.map((r) => {
      const c = toConsumer(r);
      const times = [r.first_at, totals.oldest_unsequenced_at].filter((t): t is number => t !== null && t !== undefined).map(Number);
      return { ...c, backlog: Math.max(0, Number(totals.last) - c.position) + Number(totals.unsequenced), oldestUnprocessedAt: times.length ? Math.min(...times) : null };
    });
    return {
      rows: Number(totals.n),
      unsequenced: Number(totals.unsequenced),
      oldestUnsequencedAt: totals.oldest_unsequenced_at === null ? null : Number(totals.oldest_unsequenced_at),
      lastPosition: Number(totals.last),
      oldestPosition: totals.oldest === null ? null : Number(totals.oldest),
      consumers,
    };
  }

  /**
   * Each DELETE reads the lowest cursor (of any tenant's consumer) in its own statement: a cursor
   * moving meanwhile only moves up, so what it read is never too high, and an unprocessed event is
   * never deleted. Unsequenced rows (position NULL) are never candidates. Rows are picked in a CTE
   * (once) and locked SKIP LOCKED, so two pruners don't wait on each other.
   */
  async pruneEvents(before: number, limit: number, maxRows: number): Promise<PruneResult> {
    const processed = `position IS NOT NULL AND position <= COALESCE((SELECT min(position) FROM ${this.t.consumers}), 9223372036854775807)`;
    const expired = (
      await this.db.query(
        `WITH picked AS (SELECT id FROM ${this.t.log} WHERE ${processed} AND at < $1 ORDER BY position LIMIT $2 FOR UPDATE SKIP LOCKED)
         DELETE FROM ${this.t.log} e USING picked WHERE e.id = picked.id`,
        [before, limit],
      )
    ).rowCount;
    let rows = Number((await this.db.query<{ n: number }>(`SELECT count(*) AS n FROM ${this.t.log}`)).rows[0]!.n);
    let trimmed = 0;
    if (maxRows > 0 && rows > maxRows) {
      trimmed = (
        await this.db.query(
          `WITH picked AS (SELECT id FROM ${this.t.log} WHERE ${processed} ORDER BY position LIMIT $1 FOR UPDATE SKIP LOCKED)
           DELETE FROM ${this.t.log} e USING picked WHERE e.id = picked.id`,
          [Math.min(rows - maxRows, limit)],
        )
      ).rowCount;
      rows -= trimmed;
    }
    return { expired, trimmed, rows, overCap: maxRows > 0 ? Math.max(0, rows - maxRows) : 0 };
  }

  async listAllWebhooks(): Promise<Webhook[]> {
    return (
      await this.db.query(`SELECT w.* FROM ${this.t.webhooks} w JOIN ${this.t.tenants} t ON t.id = w.tenant_id AND t.status = 'active' ORDER BY w.created_at, w.id`)
    ).rows.map(toWebhook);
  }

  /**
   * The due deliveries are picked FOR UPDATE SKIP LOCKED in a CTE (once), and the UPDATE repeats
   * the lease condition: a delivery another claim is taking is skipped, not waited for, and one
   * that another claim leased meanwhile is left alone. The ordering check reads pending rows in the
   * statement's snapshot: an earlier delivery being sent is still pending, so the later one waits.
   * Only enabled webhooks of active tenants.
   */
  async claimDeliveries(p: ClaimDeliveriesParams): Promise<TenantDelivery[]> {
    await this.db.query(
      `UPDATE ${this.t.deliveries} SET status = 'dead', next_attempt_at = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1,
              last_error = COALESCE(last_error, 'the sender of the last attempt lost its lease')
        WHERE status = 'pending' AND attempts >= $2 AND lease_expires_at IS NOT NULL AND lease_expires_at < $1
          AND webhook_id IN (SELECT w.id FROM ${this.t.webhooks} w JOIN ${this.t.tenants} t ON t.id = w.tenant_id AND t.status = 'active')`,
      [p.now, p.maxAttempts],
    );
    const free = "(d.lease_expires_at IS NULL OR d.lease_expires_at < $1)";
    const rows = (
      await this.db.query(
        `WITH picked AS (
           SELECT d.id, w.tenant_id FROM ${this.t.deliveries} d
             JOIN ${this.t.webhooks} w ON w.id = d.webhook_id AND w.enabled
             JOIN ${this.t.tenants} t ON t.id = w.tenant_id AND t.status = 'active'
            WHERE d.status = 'pending' AND COALESCE(d.next_attempt_at, 0) <= $1 AND ${free} AND d.attempts < $2
              AND (d.order_key IS NULL OR NOT EXISTS (
                SELECT 1 FROM ${this.t.deliveries} e
                 WHERE e.webhook_id = d.webhook_id AND e.order_key = d.order_key AND e.seq < d.seq AND e.status = 'pending'))
            ORDER BY COALESCE(d.next_attempt_at, 0), d.seq NULLS FIRST, d.id
            LIMIT $3
            FOR UPDATE OF d SKIP LOCKED)
         UPDATE ${this.t.deliveries} d SET lease_token = $4, lease_expires_at = $5, attempts = d.attempts + 1, updated_at = $1
           FROM picked WHERE d.id = picked.id AND d.status = 'pending' AND ${free}
         RETURNING d.*, picked.tenant_id`,
        [p.now, p.maxAttempts, p.limit, p.leaseToken, p.now + p.leaseMs],
      )
    ).rows.map((r) => ({ ...toDelivery(r), tenantId: r.tenant_id as TenantId }));
    return rows.sort((a, b) => (a.nextAttemptAt ?? 0) - (b.nextAttemptAt ?? 0) || (a.seq ?? 0) - (b.seq ?? 0) || (a.id < b.id ? -1 : 1));
  }

  async listMetricSamples(): Promise<MetricSample[]> {
    return this.log.listMetricSamples(undefined);
  }

  async countDeliveries(): Promise<Record<string, number>> {
    const rows = (await this.db.query<{ status: string; n: number }>(`SELECT status, count(*) AS n FROM ${this.t.deliveries} GROUP BY status`)).rows;
    return Object.fromEntries(rows.map((r) => [r.status, Number(r.n)]));
  }

  async findTokenByHash(hash: string): Promise<ApiToken | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.tokens} WHERE hash = $1`, [hash])).rows[0];
    return row ? toToken(row) : undefined;
  }

  async findCredential(hash: string): Promise<Credential | undefined> {
    // One statement: a tenant token with its tenant's status (NULL: no such tenant), or a system token.
    const row = (
      await this.db.query(
        `SELECT 'tenant' AS kind, k.id, k.name, k.hash, k.scopes, k.created_at, k.last_used_at, k.revoked_at, k.expires_at, k.replaced_by, k.tenant_id, t.status AS tenant_status
           FROM ${this.t.tokens} k LEFT JOIN ${this.t.tenants} t ON t.id = k.tenant_id WHERE k.hash = $1
         UNION ALL
         SELECT 'system', s.id, s.name, s.hash, NULL, s.created_at, s.last_used_at, s.revoked_at, s.expires_at, NULL, NULL, NULL
           FROM ${this.t.systemTokens} s WHERE s.hash = $1`,
        [hash],
      )
    ).rows[0];
    return row ? toCredential(row) : undefined;
  }

  async insertSystemToken(token: SystemToken): Promise<void> {
    await this.db.query(
      `INSERT INTO ${this.t.systemTokens} (id, name, hash, created_at, last_used_at, revoked_at, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [token.id, token.name, token.hash, token.createdAt, token.lastUsedAt, token.revokedAt, token.expiresAt],
    );
  }

  async listSystemTokens(): Promise<SystemToken[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.systemTokens} ORDER BY created_at, id`)).rows.map(toSystemToken);
  }

  async revokeSystemToken(id: string, now: number): Promise<boolean> {
    return (await this.db.query(`UPDATE ${this.t.systemTokens} SET revoked_at = $1 WHERE id = $2 AND revoked_at IS NULL`, [now, id])).rowCount > 0;
  }

  async touchSystemToken(id: string, now: number): Promise<void> {
    await this.db.query(`UPDATE ${this.t.systemTokens} SET last_used_at = $1 WHERE id = $2`, [now, id]);
  }
}

/** What a tenant view shares with its store. */
interface PgContext {
  db: Db;
  schema: string;
  channel: string;
  t: Tables;
  /** Shared mutable state of the store: sequencers running in this process (see sequencerRunning). */
  state: { localSequencers: number };
  /** What this process's claims ran into (SystemStore.claimStats), counted by every tenant's view. */
  claimStats: ClaimStats;
}

/**
 * The event log's statements, shared by the store and every tenant view: writing a change's events
 * (recordEvents), reading them back (a tenant's, or every tenant's), consumers' cursors, and the
 * folded metric samples. Every event, consumer and sample row carries its tenant.
 */
class PgEventLog {
  private readonly db: Db;
  private readonly t: Tables;

  constructor(private readonly ctx: PgContext) {
    this.db = ctx.db;
    this.t = ctx.t;
  }

  /** The last position given, as a SQL expression: 0 before any event. */
  get lastPositionSql(): string {
    return `COALESCE((SELECT last_position FROM ${this.t.sequence} WHERE id = 1), 0)`;
  }

  async lastPosition(): Promise<number> {
    return Number((await this.db.query<{ p: number }>(`SELECT ${this.lastPositionSql} AS p`)).rows[0]!.p);
  }

  /**
   * Write a transition's events (eventsFor) to the log through `tx`, which must be the client of
   * the transaction that made the change, still open: anything else is refused. They get ids in
   * their order, and no position: sequenceEvents gives positions once they have committed.
   *
   * One statement, the transaction's last, also carries what the transaction still had to write
   * (`tail`): the changed job's history rows and the wake-ups (NOTIFY) for queues with new work, so
   * that recording the events costs no round trip of its own. A transition with nothing to
   * record, write or notify sends nothing.
   */
  async recordEvents(tx: Queryable, t: Transition, tail: Tail = {}): Promise<RecordedEvent[]> {
    if (!isOpenTransaction(tx)) throw new EventOutsideTransactionError();
    // The batches' counts move with the jobs, before the events: one place for every transition,
    // and the transaction's last locks (see the header). Nothing at all for jobs of no batch. A
    // batch this finishes adds its event and its callback job's, after the transition's own.
    const finishes: DomainEvent[] = [];
    for (const m of batchMovesFor(t)) finishes.push(...(await this.moveBatch(tx, m.tenantId, m.batchId, m.delta, m.at)));
    // A close, or a cancel, may finish a batch no job move settled (none had to move): settled here.
    // (After moves that finished it, its state is no longer the one read: the update matches nothing.)
    if (t.kind === "batch-closed" || t.kind === "cancel-batch") finishes.push(...(await this.settleBatch(tx, t.batch.tenantId, t.batch, t.at)).events);
    const events = [...eventsFor(t), ...finishes];
    const history = tail.history ?? [];
    // Unless this process runs a sequencer of its own (which its own commits nudge in-process),
    // a nudge to sequencers elsewhere: NOTIFY, delivered when this transaction commits.
    // PostgreSQL wakes every listening connection for each notifying commit, so processes that
    // sequence their own events don't send it. The queues' wake-ups are sent either way, and so
    // are those of callback jobs a finish enqueued.
    const wake = [...(tail.wake ?? [])];
    for (const e of finishes) if (e.type === "job.enqueued") wake.push(wakePayload(e.job.tenantId, e.job.queue));
    const notify = [...new Set(wake)];
    if (events.length > 0 && this.ctx.state.localSequencers === 0) notify.push(EVENTS_NUDGE);
    if (events.length === 0 && history.length === 0 && notify.length === 0) return [];

    const rows = events.map(eventRow);
    const tenants = events.map(domainEventTenant);
    const uids = events.map(() => randomUUID());
    const params: unknown[] = [];
    const param = (v: unknown) => `$${params.push(v)}`;
    // Plain VALUES lists for the usual few rows: this statement runs in nearly every transaction,
    // and a VALUES insert plans in a fraction of the time unnest() with ORDINALITY took (measured:
    // ~0.2 ms against ~0.7 ms planning and running). Large batches use the arrays (one parameter
    // per column, however many rows).
    const ctes: string[] = [];
    if (history.length > 0) ctes.push(`history AS (${this.historySql(history, params, tail.checkTenant)})`);
    if (events.length > 0) {
      const values =
        events.length <= MAX_VALUES_ROWS
          ? `VALUES ${rows
              .map((r, i) => `(${[uids[i], r.type, r.jobId, r.queue, r.flowId, r.orderKey, r.data, r.at, r.traceparent, tenants[i]].map(param).join(", ")})`)
              .join(", ")}`
          : `SELECT uid, type, job_id, queue, flow_id, order_key, data, at, traceparent, tenant_id
               FROM unnest(${param(uids)}::text[], ${param(rows.map((r) => r.type))}::text[], ${param(rows.map((r) => r.jobId))}::text[],
                           ${param(rows.map((r) => r.queue))}::text[], ${param(rows.map((r) => r.flowId))}::text[], ${param(rows.map((r) => r.orderKey))}::text[],
                           ${param(rows.map((r) => r.data))}::text[], ${param(rows.map((r) => r.at))}::bigint[], ${param(rows.map((r) => r.traceparent))}::text[],
                           ${param(tenants)}::text[])
                    WITH ORDINALITY AS e(uid, type, job_id, queue, flow_id, order_key, data, at, traceparent, tenant_id, n)
              ORDER BY n`;
      ctes.push(`inserted AS (INSERT INTO ${this.t.log} (uid, type, job_id, queue, flow_id, order_key, data, at, traceparent, tenant_id) ${values} RETURNING id, uid)`);
    }
    // What the statement returns: the events' ids, then (a row of nulls) the NOTIFYs, which run
    // only if the query reads them. Data-modifying CTEs always run.
    const selects: string[] = [];
    if (events.length > 0) selects.push("SELECT id, uid FROM inserted");
    if (notify.length > 0) {
      const channel = param(this.ctx.channel);
      selects.push(`SELECT NULL, NULL FROM (VALUES ${notify.map((n) => `(pg_notify(${channel}, ${param(n)}))`).join(", ")}) AS nudge(done)`);
    }
    let sql: string;
    if (selects.length > 0) sql = `${ctes.length > 0 ? `WITH ${ctes.join(",\n")}\n` : ""}${selects.join("\nUNION ALL\n")}`;
    else sql = this.historySql(history, params, tail.checkTenant); // history alone
    const res = await tx.query<{ id: number | null; uid: string | null }>(sql, params);
    const ids = new Map(res.rows.filter((r) => r.uid !== null).map((r) => [r.uid!, Number(r.id)]));
    return events.map((e, i) => ({ ...e, id: ids.get(uids[i]!)!, tenantId: tenants[i]!, uid: uids[i]!, position: null, traceparent: rows[i]!.traceparent }));
  }

  /**
   * Add a transition's moves to one batch's counts (relative, so that transactions queued on the
   * row's lock each add to what the one before committed), then move the batch to the state they
   * call for (settleBatch), on the row this transaction now holds.
   */
  private async moveBatch(tx: Queryable, tenant: TenantId, batchId: string, d: Record<JobState, number>, now: number): Promise<DomainEvent[]> {
    const row = (
      await tx.query(
        `UPDATE ${this.t.batches} SET jobs_blocked = jobs_blocked + $1, jobs_delayed = jobs_delayed + $2, jobs_waiting = jobs_waiting + $3,
                jobs_active = jobs_active + $4, jobs_completed = jobs_completed + $5, jobs_dead = jobs_dead + $6,
                jobs_cancelled = jobs_cancelled + $7, jobs_expired = jobs_expired + $8, updated_at = GREATEST(updated_at, $9)
          WHERE tenant_id = $10 AND id = $11 RETURNING *`,
        [d.blocked, d.delayed, d.waiting, d.active, d.completed, d.dead, d.cancelled, d.expired, now, tenant, batchId],
      )
    ).rows[0];
    // The job's foreign key makes this impossible; a count moved nowhere must not pass silently.
    if (!row) throw new Error(`batch ${batchId} not found`);
    return (await this.settleBatch(tx, tenant, toBatch(row), now)).events;
  }

  /**
   * Move a batch to the state its counts call for (nextBatchState), if it isn't in it: finished
   * once closed with no unfinished job, running again when a finished one's job is retried. The
   * caller's transaction holds the row (it has just updated it, or, for a close, locked it), so
   * the state it read is current; the update repeats it in its WHERE clause all the same. A finish
   * inserts the callback job (if the batch has one) and returns the finish's events
   * (batchFinishEvents): one finish, one event and one callback, in the finishing transaction.
   */
  private async settleBatch(tx: Queryable, tenant: TenantId, batch: Batch, now: number): Promise<{ batch: Batch; events: DomainEvent[] }> {
    const next = nextBatchState(batch.state, batch.counts, batch.cancelledAt !== null);
    if (next === undefined) return { batch, events: [] };
    // Running again (a retry) forgets the cancel: the next finish is decided by the jobs.
    const row = (
      await tx.query(
        `UPDATE ${this.t.batches} SET state = $1, finished_at = $2, cancelled_at = CASE WHEN $1 = 'running' THEN NULL ELSE cancelled_at END,
                updated_at = GREATEST(updated_at, $3)
          WHERE tenant_id = $4 AND id = $5 AND state = $6 RETURNING *`,
        [next, next === "running" ? null : now, now, tenant, batch.id, batch.state],
      )
    ).rows[0];
    if (!row) return { batch, events: [] };
    const after = toBatch(row);
    if (next === "running") return { batch: after, events: [] };
    const callback = after.callback ? await this.insertCallbackJob(tx, tenant, batchCallbackJob(after, next as BatchOutcome, jobId(now), now)) : null;
    return { batch: after, events: batchFinishEvents(after, callback, now) };
  }

  /** A batch's callback job (batchCallbackJob) and its history row, in the finishing transaction. No quota applies. */
  private async insertCallbackJob(tx: Queryable, tenant: TenantId, job: Job): Promise<Job> {
    const row = (
      await tx.query(
        `INSERT INTO ${this.t.jobs} (id, queue, name, payload, state, max_attempts, backoff, run_at, created_at, updated_at, tenant_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING *`,
        [job.id, job.queue, job.name, JSON.stringify(job.payload), job.state, job.maxAttempts, job.backoff ? JSON.stringify(job.backoff) : null, job.runAt, job.createdAt, job.updatedAt, tenant],
      )
    ).rows[0]!;
    await tx.query(`INSERT INTO ${this.t.events} (job_id, type, data, at) SELECT j.id, $1, $2, $3 FROM ${this.t.jobs} j WHERE j.id = $4 AND j.tenant_id = $5`, [
      "enqueued",
      JSON.stringify(callbackHistory(job)),
      job.createdAt,
      job.id,
      tenant,
    ]);
    return toJob(row);
  }

  /**
   * An INSERT of history rows, in order, its parameters appended to `params`. With `tenant`, a row
   * is written only if its job is that tenant's (job_events has no tenant column: this is what
   * keeps a path from attaching history to another tenant's job); a job not found is an error.
   */
  historySql(history: HistoryRow[], params: unknown[], tenant?: TenantId): string {
    // With a tenant, each row looks its job up by primary key (LATERAL ... LIMIT 1, which the
    // planner can't turn into a hash join over every job): a batch's cost doesn't grow with the table.
    const param = (v: unknown) => `$${params.push(v)}`;
    const data = (h: HistoryRow) => (h.data === null ? null : JSON.stringify(h.data));
    if (history.length <= MAX_VALUES_ROWS) {
      const values = history.map((h) => `(${[h.jobId, h.type, data(h), h.at].map(param).join(", ")})`).join(", ");
      if (tenant === undefined) return `INSERT INTO ${this.t.events} (job_id, type, data, at) VALUES ${values}`;
      return `INSERT INTO ${this.t.events} (job_id, type, data, at)
        SELECT j.id, h.type::text, h.data::text, h.at::bigint FROM (VALUES ${values}) AS h(job_id, type, data, at)
          CROSS JOIN LATERAL (SELECT j.id FROM ${this.t.jobs} j WHERE j.id = h.job_id AND j.tenant_id = ${param(tenant)} LIMIT 1) j`;
    }
    const from = `unnest(${param(history.map((h) => h.jobId))}::text[], ${param(history.map((h) => h.type))}::text[],
                    ${param(history.map(data))}::text[], ${param(history.map((h) => h.at))}::bigint[])
             WITH ORDINALITY AS h(job_id, type, data, at, n)`;
    if (tenant === undefined) return `INSERT INTO ${this.t.events} (job_id, type, data, at) SELECT job_id, type, data, at FROM ${from} ORDER BY n`;
    return `INSERT INTO ${this.t.events} (job_id, type, data, at)
      SELECT j.id, h.type, h.data, h.at FROM ${from}
        CROSS JOIN LATERAL (SELECT j.id FROM ${this.t.jobs} j WHERE j.id = h.job_id AND j.tenant_id = ${param(tenant)} LIMIT 1) j ORDER BY h.n`;
  }

  /** Events after a position, by position: one tenant's, or (undefined) every tenant's. */
  async listEvents(tenant: TenantId | undefined, opts: { after?: number; limit?: number }): Promise<StoredEvent[]> {
    const after = opts.after ?? 0;
    const limit = opts.limit ?? null;
    const res =
      tenant === undefined
        ? await this.db.query(`SELECT * FROM ${this.t.log} WHERE position > $1 ORDER BY position LIMIT $2`, [after, limit])
        : await this.db.query(`SELECT * FROM ${this.t.log} WHERE position > $1 AND tenant_id = $3 ORDER BY position LIMIT $2`, [after, limit, tenant]);
    return res.rows.map(toStoredEvent);
  }

  /** A consumer's cursor, created unless it exists. `tenant` "" is a system consumer (every tenant's events). */
  async registerConsumer(tenant: TenantId | "", name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    // "end": after the last position given. Events committed but not yet sequenced get later
    // positions, so the consumer still sees them.
    const position = from === "end" ? this.lastPositionSql : `COALESCE((SELECT min(position) - 1 FROM ${this.t.log}), ${this.lastPositionSql})`;
    const row = (
      await this.db.query(
        `WITH created AS (
           INSERT INTO ${this.t.consumers} (tenant_id, name, position, updated_at) VALUES ($1, $2, ${position}, $3)
           ON CONFLICT (tenant_id, name) DO NOTHING RETURNING *)
         SELECT * FROM created UNION ALL SELECT * FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2 AND NOT EXISTS (SELECT 1 FROM created)`,
        [tenant, name, now],
      )
    ).rows[0];
    // Registered at the same moment by another connection: the insert waited for it and did
    // nothing, and this statement's snapshot predates its row. Read it now.
    return toConsumer(row ?? (await this.db.query(`SELECT * FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2`, [tenant, name])).rows[0]!);
  }

  /** One tenant's consumers, or (undefined) all of them. */
  async listConsumers(tenant: TenantId | "" | undefined): Promise<EventConsumer[]> {
    const res =
      tenant === undefined
        ? await this.db.query(`SELECT * FROM ${this.t.consumers} ORDER BY tenant_id, name`)
        : await this.db.query(`SELECT * FROM ${this.t.consumers} WHERE tenant_id = $1 ORDER BY name`, [tenant]);
    return res.rows.map(toConsumer);
  }

  /**
   * The cursor row is locked FOR UPDATE SKIP LOCKED: a second process consuming under the same
   * name at the same moment doesn't wait, it finds the consumer busy. The events are read after
   * the lock, in a new statement, so they start after the cursor the previous batch committed;
   * positions become visible in order (sequenceEvents), so no event can appear behind the cursor.
   *
   * A tenant's consumer is handed its tenant's events only. The last position given is read first
   * and the events are read up to it: once the consumer has caught up (or fallen a whole batch
   * behind) its cursor moves to that position, past the other tenants' events, so it never reads
   * them again (every position up to it is visible, so nothing of its tenant's is skipped).
   */
  async consumeEvents(tenant: TenantId | "", name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.db.transaction(async (tx): Promise<ConsumeResult> => {
      const row = (
        await tx.query<{ position: number }>(`SELECT position FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2 FOR UPDATE SKIP LOCKED`, [tenant, name])
      ).rows[0];
      if (!row) {
        const exists = (await tx.query(`SELECT 1 FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2`, [tenant, name])).rows.length > 0;
        if (exists) return { status: "busy" };
        throw new NotFoundError(`event consumer ${name} is not registered`);
      }
      const from = Number(row.position);
      const last = Number((await tx.query<{ p: number }>(`SELECT ${this.lastPositionSql} AS p`)).rows[0]!.p);
      const events = (
        tenant === ""
          ? await tx.query(`SELECT * FROM ${this.t.log} WHERE position > $1 AND position <= $3 ORDER BY position LIMIT $2`, [from, limit, last])
          : await tx.query(`SELECT * FROM ${this.t.log} WHERE position > $1 AND position <= $3 AND tenant_id = $4 ORDER BY position LIMIT $2`, [from, limit, last, tenant])
      ).rows.map(toStoredEvent);
      let position = events.length > 0 ? events.at(-1)!.position! : from;
      if (tenant !== "" && events.length < limit && (events.length > 0 || last - from >= limit)) position = Math.max(position, last);
      if (position === from) return { status: "consumed", events, position };
      if (events.length > 0) {
        const writes = checkSynchronous(handle(events)) ?? {};
        for (const d of writes.deliveries ?? []) await this.insertDeliveryRow(tx, d, tenant);
        if (writes.metrics) await this.addMetricSamples(tx, writes.metrics);
      }
      await tx.query(`UPDATE ${this.t.consumers} SET position = $1, updated_at = $2 WHERE tenant_id = $3 AND name = $4`, [position, now, tenant, name]);
      return { status: "consumed", events, position };
    });
  }

  /**
   * webhook_deliveries has no tenant column: a delivery is written only for one of the tenant's
   * webhooks (INSERT ... SELECT from the webhook's row). Throws if the webhook isn't found.
   */
  async insertDeliveryRow(q: Queryable, d: WebhookDelivery, tenant: TenantId | ""): Promise<void> {
    const res = await q.query(
      `INSERT INTO ${this.t.deliveries} (id, webhook_id, event, body, status, attempts, last_status_code, last_error, next_attempt_at, created_at, updated_at,
         event_uid, order_key, seq, traceparent)
       SELECT $1, id, $3, $4, $5, $6, $7, $8, $9, $10, $11, $13, $14, $15, $16 FROM ${this.t.webhooks} WHERE id = $2 AND tenant_id = $12`,
      [d.id, d.webhookId, d.event, d.body, d.status, d.attempts, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.createdAt, d.updatedAt, tenant, d.eventUid ?? null, d.orderKey ?? null, d.seq ?? null, d.traceparent ?? null],
    );
    if (res.rowCount !== 1) throw new Error(`webhook ${d.webhookId} not found`);
  }

  /**
   * Add increments to metric_samples, capping each tenant's queue labels against those it has
   * stored (capQueues). The queues are read in the transaction; two transactions adding new
   * queues at once may take the count a little past the cap.
   */
  async addMetricSamples(tx: Queryable, m: MetricIncrements): Promise<void> {
    if (m.samples.length === 0) return;
    const byTenant = new Map<string, MetricSample[]>();
    for (const x of m.samples) byTenant.set(x.tenantId, [...(byTenant.get(x.tenantId) ?? []), x]);
    const xs: MetricSample[] = [];
    for (const [tenant, samples] of byTenant) {
      // Samples without a queue label (a bulk action's) have no cap to check.
      const known = samples.every((x) => x.queue === "")
        ? []
        : (await tx.query<{ queue: string }>(`SELECT DISTINCT queue FROM ${this.t.metrics} WHERE tenant_id = $1`, [tenant])).rows.map((r) => r.queue);
      xs.push(...capQueues(samples, known, m.maxQueues));
    }
    // In key order, so two transactions adding to the same rows lock them in the same order.
    const key = (x: MetricSample) => [x.tenantId, x.name, x.queue, x.labels, x.le].join("\u0000");
    xs.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));
    await tx.query(
      `INSERT INTO ${this.t.metrics} (tenant_id, name, queue, labels, le, value)
       SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::float8[])
       ON CONFLICT (tenant_id, name, queue, labels, le) DO UPDATE SET value = ${this.t.metrics}.value + excluded.value`,
      [xs.map((x) => x.tenantId), xs.map((x) => x.name), xs.map((x) => x.queue), xs.map((x) => x.labels), xs.map((x) => x.le), xs.map((x) => x.value)],
    );
  }

  async listMetricSamples(tenant: TenantId | undefined): Promise<MetricSample[]> {
    const res =
      tenant === undefined
        ? await this.db.query<{ tenant_id: string; name: string; queue: string; labels: string; le: string; value: number }>(
            `SELECT tenant_id, name, queue, labels, le, value FROM ${this.t.metrics} ORDER BY tenant_id, name, queue, labels, le`,
          )
        : await this.db.query<{ tenant_id: string; name: string; queue: string; labels: string; le: string; value: number }>(
            `SELECT tenant_id, name, queue, labels, le, value FROM ${this.t.metrics} WHERE tenant_id = $1 ORDER BY name, queue, labels, le`,
            [tenant],
          );
    return res.rows.map((r) => ({ tenantId: r.tenant_id as TenantId, name: r.name, queue: r.queue, labels: r.labels, le: r.le, value: Number(r.value) }));
  }
}

/** One tenant's view of a PostgresStore: every statement binds the tenant (see TenantStore). */
/** A batch cancel whose update of its jobs failed: the jobs to try one by one, and the error. */
class CancelRefused extends Error {
  constructor(
    readonly jobs: Job[],
    override readonly cause: unknown,
  ) {
    super("a job of the batch refused to be cancelled");
  }
}

// Savepoints, for a change made of parts that may each fail on their own (the jobs of a bulk
// action): transaction control, on the transaction's client, outside any tenant view (like
// BEGIN and COMMIT, which Db.transaction runs).

/** Start a part of the transaction `q` belongs to. */
async function beginPart(q: Queryable): Promise<void> {
  await q.query("SAVEPOINT conveyor_part");
}

/** The part went through: keep what it wrote. */
async function endPart(q: Queryable): Promise<void> {
  await q.query("RELEASE SAVEPOINT conveyor_part");
}

/** The part failed: undo what it wrote; the transaction goes on. */
async function undoPart(q: Queryable): Promise<void> {
  await q.query("ROLLBACK TO SAVEPOINT conveyor_part");
  await q.query("RELEASE SAVEPOINT conveyor_part");
}

/**
 * A job's tag in slot k, written exactly as its index is (migration 14), so the planner matches
 * the index's expression.
 */
const pgTagSlot = (k: number) => `((tags::json) ->> ${k})`;

class PostgresTenantStore implements TenantStore {
  private readonly db: Db;
  private readonly schema: string;
  private readonly channel: string;
  private readonly t: Tables;
  private readonly claimStats: ClaimStats;

  constructor(
    ctx: PgContext,
    private readonly log: PgEventLog,
    readonly tenantId: TenantId,
  ) {
    this.db = ctx.db;
    this.schema = ctx.schema;
    this.channel = ctx.channel;
    this.t = ctx.t;
    this.claimStats = ctx.claimStats;
  }

  /**
   * Notify the channel for each queue in which jobs became claimable. In a transaction, the
   * notifications go out when it commits, and not at all if it rolls back. PostgreSQL sends one
   * notification per distinct payload per transaction however often it is called. The payload is
   * "<tenant>:<queue>" (see wakePayload).
   */
  private async wake(tx: Queryable, queues: Iterable<string>): Promise<void> {
    for (const queue of new Set(queues)) await tx.query("SELECT pg_notify($1, $2)", [this.channel, wakePayload(this.tenantId, queue)]);
  }

  /** Queues to wake for these jobs: those now waiting, and (for a job that left active) a queue with a limit, which has a free slot now. */
  private async queuesToWake(tx: Queryable, jobs: Pick<Job, "state" | "queue">[], leftActive?: Job, known?: WakeInfo): Promise<string[]> {
    const queues = jobs.filter((j) => j.state === "waiting").map((j) => j.queue);
    if (leftActive) {
      const limit =
        known?.concurrency ??
        (await tx.query<{ n: number }>(`SELECT concurrency AS n FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, leftActive.queue])).rows[0]?.n ??
        0;
      if (limit > 0) queues.push(leftActive.queue);
      // A slot of its concurrency group came back: jobs of the group may be held for it, if the
      // group has a limit. One lookup by key, and only for a job with a key (none for the others).
      else if (leftActive.concurrencyKey !== null) {
        const limited =
          known?.groupLimited ??
          (
            await tx.query(`SELECT 1 FROM ${this.t.groupLimits} WHERE tenant_id = $1 AND queue = $2 AND concurrency_key = $3`, [
              this.tenantId,
              leftActive.queue,
              leftActive.concurrencyKey,
            ])
          ).rows.length > 0;
        if (limited) queues.push(leftActive.queue);
      }
    }
    return queues;
  }

  /** The wake-up notification payloads of these queues. */
  private payloads(queues: Iterable<string>): string[] {
    return [...new Set(queues)].map((q) => wakePayload(this.tenantId, q));
  }

  /**
   * In a RETURNING clause on jobs: whether the job's queue has a circuit breaker, so that a
   * transition on a queue without one (the usual case) takes no further step for it.
   */
  private get queueBreakerSql(): string {
    return `(SELECT q.breaker_failure_rate IS NOT NULL FROM ${this.t.queues} q WHERE q.tenant_id = ${this.t.jobs}.tenant_id AND q.name = ${this.t.jobs}.queue) AS queue_breaker`;
  }

  /**
   * In a RETURNING clause on jobs: the job's queue's concurrency limit (0 if none), and whether its
   * concurrency group has a limit, for queuesToWake (wakeInfo reads them).
   */
  private get queueConcurrencySql(): string {
    return `COALESCE((SELECT q.concurrency FROM ${this.t.queues} q WHERE q.tenant_id = ${this.t.jobs}.tenant_id AND q.name = ${this.t.jobs}.queue), 0) AS queue_concurrency,
            (${this.t.jobs}.concurrency_key IS NOT NULL AND EXISTS (
               SELECT 1 FROM ${this.t.groupLimits} g
                WHERE g.tenant_id = ${this.t.jobs}.tenant_id AND g.queue = ${this.t.jobs}.queue AND g.concurrency_key = ${this.t.jobs}.concurrency_key)) AS group_limited`;
  }

  private recordEvents(tx: Queryable, t: Transition, tail: Tail = {}): Promise<RecordedEvent[]> {
    return this.log.recordEvents(tx, t, tail);
  }

  /**
   * A transition's result with its events recorded, in one statement with the job's history row
   * (`history`) and the wake-ups for the queues it gave work to (queuesToWake; `concurrency`: the
   * job's queue's limit if the caller already read it, for a job that left active).
   */
  private async withEvents(tx: Queryable, changed: Changed, t: Transition, history: HistoryRow[] = [], known?: WakeInfo): Promise<TransitionResult> {
    const wake = await this.queuesToWake(tx, [changed.job, ...changed.dependents.map((d) => d.job)], changed.from === "active" ? changed.job : undefined, known);
    // A breaker this transition closed: its queue's jobs can be claimed again.
    if ("breaker" in t && t.breaker?.kind === "closed") wake.push(changed.job.queue);
    return { ...changed, events: await this.recordEvents(tx, t, { history, wake: this.payloads(wake), checkTenant: this.tenantId }) };
  }

  // ---------------------------------------------------------------------------------------------
  // Jobs

  async insertJob(input: Unscoped<Job>, options: InsertOptions = {}): Promise<RecordedEvent[]> {
    const job = storableJob(input);
    checkUnbatched([job]);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      labelQuota([job], quotas, options);
      if (job.uniqueKey !== null && UNFINISHED_STATES.includes(job.state)) await this.lockKey(tx, job.queue, job.uniqueKey);
      await this.insertJobRow(tx, job);
      await this.enforce(tx, quotas, JOB_QUOTAS, job.createdAt);
      return this.recordEvents(tx, { kind: "insert", inserted: [{ ...job, tenantId: this.tenantId }], settled: [] }, { wake: this.payloads(job.state === "waiting" ? [job.queue] : []) });
    });
  }

  private async insertJobRow(q: Queryable, job: Unscoped<Job>, suffix = ""): Promise<number> {
    checkOwnTenant(job, this.tenantId, `job ${job.id}`);
    const res = await q.query(
      `INSERT INTO ${this.t.jobs} (${JOB_COLUMNS.join(", ")}) VALUES (${placeholders(JOB_COLUMNS.length)}) ${suffix}`,
      jobValues(job, this.tenantId),
    );
    return res.rowCount;
  }

  async insertJobs(input: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: InsertOptions = {}): Promise<InsertResult> {
    const jobs = input.map(storableJob);
    checkUnbatched(jobs);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      labelQuota(jobs, quotas, options);
      const { stored, inserted, settled, wake } = await this.insertBatch(tx, jobs, events, dependencies, true);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(jobs));
      return { jobs: stored, settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled, firedSchedule: options.firedSchedule }, { wake: this.payloads(wake) }) };
    });
  }

  async insertFlow(flow: NewFlow, options: InsertOptions = {}): Promise<InsertFlowResult> {
    checkFlow(flow);
    flow = { ...flow, jobs: flow.jobs.map(storableJob) };
    checkUnbatched(flow.jobs);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      labelQuota(flow.jobs, quotas, options);
      const { inserted, settled, wake } = await this.insertBatch(tx, flow.jobs, flow.events, flow.dependencies, false);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(flow.jobs));
      return { settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled }, { wake: this.payloads(wake) }) };
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Batches. Their counts and states move in recordEvents (PgEventLog.moveBatch), with the
  // transitions of their jobs; here they are created, filled, closed and read.

  async createBatch(b: NewBatch): Promise<BatchInsertResult> {
    checkBatchJobs(b.id, b.jobs);
    b.jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      // The tenant's row first if it limits jobs or open batches (see quotaLock).
      const quotas = await this.quotaLock(tx, [...JOB_QUOTAS, "maxOpenBatches"], b.quotaDefaults);
      await tx.query(
        `INSERT INTO ${this.t.batches} (id, name, metadata, state, created_at, updated_at, closed_at, callback, tenant_id) VALUES ($1, $2, $3, $4, $5, $5, $6, $7, $8)`,
        [b.id, b.name, JSON.stringify(b.metadata ?? null), b.open ? "open" : "running", b.createdAt, b.open ? null : b.createdAt, b.callback ? JSON.stringify(b.callback) : null, this.tenantId],
      );
      const res = await this.fillBatch(tx, quotas, b.id, b.jobs, b.events, b.dependencies ?? [], b.createdAt, false);
      // One more batch not finished (unless it finished at once): counted with this one.
      await this.enforce(tx, quotas, ["maxOpenBatches"], b.createdAt);
      if (b.audit) await this.writeAudit(tx, b.audit);
      return res;
    });
  }

  async addBatchJobs(batchId: string, jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: BatchAddOptions = {}): Promise<BatchInsertResult> {
    checkBatchJobs(batchId, jobs);
    jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS, options.quotaDefaults);
      // A look without a lock, to refuse early; the decision is made under the lock in fillBatch.
      const before = (await tx.query<{ state: string }>(`SELECT state FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2`, [batchId, this.tenantId])).rows[0];
      if (!before) throw new NotFoundError(`batch ${batchId} not found`);
      if (before.state !== "open") throw new ConflictError(`batch ${batchId} is closed (${before.state}): jobs can only be added while it is open`);
      return this.fillBatch(tx, quotas, batchId, jobs, events, dependencies, latest(jobs), true);
    });
  }

  /**
   * createBatch's and addBatchJobs' work, in their transaction: insert the jobs like insertJobs
   * (their recorded insert moves the batch's counts, and settles it), and check the job quotas.
   * Without jobs nothing moves the batch: it is settled as a close would (a closed empty batch
   * finishes here, with its event and callback). With `mustBeOpen`, the batch is locked once the
   * jobs are in (the batch last, as everywhere) and must still be open: a close that committed
   * meanwhile makes this a ConflictError.
   */
  private async fillBatch(
    tx: Queryable,
    quotas: TenantQuotas,
    batchId: string,
    jobs: Unscoped<Job>[],
    events: NewJobEvent[],
    dependencies: DependencyEdge[],
    now: number,
    mustBeOpen: boolean,
  ): Promise<BatchInsertResult> {
    const { inserted, settled, wake } = await this.insertBatch(tx, jobs, events, dependencies, false);
    if (jobs.length > 0) await this.enforce(tx, quotas, JOB_QUOTAS, latest(jobs));
    if (mustBeOpen) {
      const locked = (await tx.query<{ state: string }>(`SELECT state FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2 FOR NO KEY UPDATE`, [batchId, this.tenantId])).rows[0];
      if (locked?.state !== "open") throw new ConflictError(`batch ${batchId} is closed (${locked?.state ?? "gone"}): jobs can only be added while it is open`);
    }
    const recorded =
      jobs.length > 0
        ? await this.recordEvents(tx, { kind: "insert", inserted, settled }, { wake: this.payloads(wake) })
        : await this.recordEvents(tx, { kind: "batch-closed", batch: await this.batchRow(tx, batchId), at: now });
    const batch = await this.batchRow(tx, batchId);
    // Its total, with these jobs (counted by the moves, under the batch's lock, which this
    // transaction holds: two adds at once can't both stay under the limit), against maxJobsPerBatch.
    if (quotas.maxJobsPerBatch !== null) overQuota("maxJobsPerBatch", quotas.maxJobsPerBatch, batch.total);
    const latestJob = new Map(settled.map((t) => [t.job.id, t.job]));
    return { batch, jobs: inserted.map((j) => latestJob.get(j.id) ?? j), settled, events: recorded };
  }

  async closeBatch(batchId: string, now: number, audit?: AuditInput): Promise<(BatchTransition & Recorded) | undefined> {
    return this.db.transaction(async (tx) => {
      // The update locks the row: a job finishing at the same moment either committed its move
      // first (and this sees it) or waits, and then finishes the batch itself.
      const row = (
        await tx.query(
          `UPDATE ${this.t.batches} SET state = 'running', closed_at = $1, updated_at = GREATEST(updated_at, $1)
            WHERE id = $2 AND tenant_id = $3 AND state = 'open' RETURNING *`,
          [now, batchId, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      if (audit) await this.writeAudit(tx, audit);
      const events = await this.recordEvents(tx, { kind: "batch-closed", batch: toBatch(row), at: now });
      const from: BatchTransition["from"] = "open";
      return { batch: await this.batchRow(tx, batchId), from, events };
    });
  }

  /**
   * The batch's unfinished jobs are locked first, then the batch (the lock order of every
   * transition: jobs, then their batch), so a job finishing at the same moment either committed
   * first (its job is no longer unfinished, and is left alone; if it was the last, the batch has
   * finished and the cancel is refused) or waits for the cancel and then finds its lease gone.
   * Jobs added between the first look and the batch's lock are locked and cancelled too.
   */
  async cancelBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchCancellation | undefined> {
    try {
      return await this.cancelBatchOnce(batchId, now, op);
    } catch (err) {
      if (!(err instanceof CancelRefused)) throw err;
      throw await this.refusingJob(err.jobs, batchId, now, err.cause);
    }
  }

  private async cancelBatchOnce(batchId: string, now: number, op: BatchOperation): Promise<BatchCancellation | undefined> {
    return this.db.transaction(async (tx) => {
      const look = (await tx.query<{ state: string }>(`SELECT state FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2`, [batchId, this.tenantId])).rows[0];
      if (!look) return undefined;
      const finished = (state: string) => new ConflictError(`batch ${batchId} has already finished (${state}): nothing to cancel`);
      if ((FINISHED_BATCH_STATES as string[]).includes(look.state)) throw finished(look.state);
      const unfinished = `SELECT * FROM ${this.t.jobs} WHERE tenant_id = $1 AND batch_id = $2 AND state IN (${UNFINISHED_SQL}) AND id <> ALL($3::text[]) ORDER BY id LIMIT $4 FOR UPDATE`;
      const jobs = (await tx.query(unfinished, [this.tenantId, batchId, [], op.limit + 1])).rows.map(toJob);
      if (jobs.length > op.limit) throw batchOperationTooLarge("cancel", batchId, op.limit);
      // Marked cancelled (and closed) before its jobs move, so that their moves finish it as cancelled.
      const marked = (
        await tx.query(
          `UPDATE ${this.t.batches} SET state = 'running', closed_at = COALESCE(closed_at, $1), cancelled_at = $1, updated_at = GREATEST(updated_at, $1)
            WHERE id = $2 AND tenant_id = $3 AND state IN ('open', 'running') RETURNING *`,
          [now, batchId, this.tenantId],
        )
      ).rows[0];
      if (!marked) throw finished((await this.batchRow(tx, batchId)).state);
      jobs.push(...(await tx.query(unfinished, [this.tenantId, batchId, jobs.map((j) => j.id), op.limit + 1 - jobs.length])).rows.map(toJob));
      if (jobs.length > op.limit) throw batchOperationTooLarge("cancel", batchId, op.limit);
      // Every job directly first (as cancelFlow), so that none is cancelled by another's cascade: all
      // in one statement (this transaction holds their rows), so that a batch of any size costs the
      // same number of statements. If a job refuses (its write fails), the whole cancel is rolled
      // back, and cancelBatch tries the jobs one by one, in a transaction of its own, to name it.
      const ids = jobs.map((j) => j.id);
      let rows: Row[];
      try {
        rows = (
          await tx.query(
            `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
              WHERE tenant_id = $2 AND id = ANY($3::text[]) AND state IN (${UNFINISHED_SQL}) RETURNING *`,
            [now, this.tenantId, ids],
          )
        ).rows;
      } catch (err) {
        if (sqlState(err) === "40001" || sqlState(err) === "40P01") throw err;
        throw new CancelRefused(jobs, err);
      }
      const from = new Map(jobs.map((j) => [j.id, j.state]));
      const updated = new Set(rows.map((r) => String(r.id)));
      const missing = jobs.find((j) => !updated.has(j.id));
      if (missing) throw batchJobRefused("cancelled", batchId, missing.id, new Error(`it is no longer ${missing.state}`));
      const cancelled: JobTransition[] = rows
        .map(toJob)
        .sort((a, b) => (a.id < b.id ? -1 : 1))
        .map((job) => ({ job, from: from.get(job.id)!, cause: null }));
      const history: HistoryRow[] = cancelled.map((t) => ({ jobId: t.job.id, type: "cancelled", data: { previousState: t.from, batchId }, at: now }));
      // Dependents, of those jobs that have any (one look for the whole batch), settled by their policies.
      const parents = new Set(
        (
          await tx.query<{ parent_id: string }>(`SELECT DISTINCT parent_id FROM ${this.t.deps} WHERE tenant_id = $1 AND parent_id = ANY($2::text[])`, [this.tenantId, ids])
        ).rows.map((r) => r.parent_id),
      );
      const dependents: JobTransition[] = [];
      for (const t of cancelled) if (parents.has(t.job.id)) dependents.push(...(await this.settleDependents(tx, t.job.id, now)));
      const flowOutcomes = await this.recordFlowOutcomes(tx, dependents.map((t) => t.job), now);
      if (op.audit) await this.writeAudit(tx, op.audit);
      const wake = await this.queuesToWake(tx, dependents.map((t) => t.job));
      const events = await this.recordEvents(
        tx,
        { kind: "cancel-batch", batch: toBatch(marked), jobs: cancelled, dependents, flowOutcomes, at: now },
        { history, wake: this.payloads(wake), checkTenant: this.tenantId },
      );
      return { batch: await this.batchRow(tx, batchId), jobs: cancelled, dependents, flowOutcomes, events };
    });
  }

  /**
   * The job of a batch cancel that refused (the cancel has been rolled back): each job's update,
   * one by one, until one fails (its error, naming it), in a transaction that is always rolled
   * back, whatever these changed. If none fails now, the cancel's own error.
   */
  private async refusingJob(jobs: Job[], batchId: string, now: number, err: unknown): Promise<Error> {
    const found = await this.db
      .transaction(async (tx) => {
        for (const job of jobs) {
          try {
            await tx.query(
              `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
                WHERE id = $2 AND state = $3 AND tenant_id = $4`,
              [now, job.id, job.state, this.tenantId],
            );
          } catch (e) {
            throw new CancelRefused([job], e);
          }
        }
        throw new CancelRefused([], err);
      })
      .catch((e: unknown) => e);
    if (found instanceof CancelRefused) return found.jobs[0] ? batchJobRefused("cancelled", batchId, found.jobs[0].id, found.cause) : (err as Error);
    return found as Error;
  }

  /**
   * The batch is locked first, then each job through retryOne (which locks it, after its
   * dependencies). Unlike the other transitions (batch last): the jobs to retry are picked from
   * what the batch holds, and a cancel that committed after an unlocked pick would leave jobs it
   * cancelled out of the retry, a state no order of the two gives (found by
   * batch-quota-races.test.ts). Locked, a retry and a cancel of one batch run one after the other.
   * A retry can then deadlock with a job of the same batch completing while it is a dependency of
   * a dead one; PostgreSQL detects it and Db.transaction runs the retry again.
   */
  async retryBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchRetry | undefined> {
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, ["maxUnfinishedJobs"]);
      const look = (await tx.query(`SELECT * FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2 FOR NO KEY UPDATE`, [batchId, this.tenantId])).rows[0];
      if (!look) return undefined;
      const ids = (
        await tx.query<{ id: string }>(
          `SELECT id FROM ${this.t.jobs} WHERE tenant_id = $1 AND batch_id = $2 AND state IN ('dead', 'cancelled', 'expired') ORDER BY id LIMIT $3`,
          [this.tenantId, batchId, op.limit + 1],
        )
      ).rows.map((r) => r.id);
      if (ids.length === 0) throw new ConflictError(nothingToRetry(toBatch(look)));
      if (ids.length > op.limit) throw batchOperationTooLarge("retry", batchId, op.limit);
      // In id order: a job's dependencies in the batch come back before it (they were created first).
      const retried: Extract<Transition, { kind: "retry-batch" }>["retried"] = [];
      for (const id of ids) {
        let changed: Changed | undefined;
        try {
          changed = await this.retryOne(tx, id, now);
        } catch (err) {
          throw batchJobRefused("retried", batchId, id, err);
        }
        // Undefined: no longer dead or cancelled (an earlier job's retry brought it back, or another call did).
        if (changed) retried.push({ job: changed.job, from: changed.from, dependents: changed.dependents });
      }
      await this.enforce(tx, quotas, ["maxUnfinishedJobs"], now);
      if (op.audit) await this.writeAudit(tx, op.audit);
      const wake = await this.queuesToWake(tx, retried.flatMap((r) => [r.job, ...r.dependents.map((d) => d.job)]));
      const events = await this.recordEvents(tx, { kind: "retry-batch", batch: toBatch(look), retried, at: now }, { wake: this.payloads(wake) });
      return {
        batch: await this.batchRow(tx, batchId),
        jobs: retried.map((r) => ({ job: r.job, from: r.from, cause: null })),
        dependents: retried.flatMap((r) => r.dependents),
        events,
      };
    });
  }

  /** Whether this tenant has a finished batch finished before `ts` (retention; see deleteFinishedBatchesBefore). */
  async hasFinishedBatchesBefore(ts: number): Promise<boolean> {
    return (
      (await this.db.query(`SELECT 1 FROM ${this.t.batches} WHERE tenant_id = $1 AND state IN ('completed', 'failed', 'cancelled') AND finished_at < $2 LIMIT 1`, [this.tenantId, ts]))
        .rowCount > 0
    );
  }

  /**
   * Retention of this tenant's batches: at most `limit` finished batches finished before `ts` with
   * no job left pointing to them, oldest first, picked and locked once (a locking CTE, SKIP LOCKED),
   * the conditions repeated by the delete. No job can join a finished batch, so none can come to
   * point at one while it goes.
   */
  async deleteFinishedBatchesBefore(ts: number, limit: number): Promise<number> {
    return this.db.transaction(
      async (tx) =>
        (
          await tx.query(
            `WITH picked AS (
               SELECT b.id FROM ${this.t.batches} b
                WHERE b.tenant_id = $1 AND b.state IN ('completed', 'failed', 'cancelled') AND b.finished_at < $2
                  AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = b.tenant_id AND j.batch_id = b.id)
                  AND NOT EXISTS (SELECT 1 FROM ${this.t.archive} a WHERE a.tenant_id = b.tenant_id AND a.batch_id = b.id)
                ORDER BY b.finished_at, b.id LIMIT $3 FOR UPDATE OF b SKIP LOCKED)
             DELETE FROM ${this.t.batches} b USING picked
              WHERE b.id = picked.id AND b.tenant_id = $1 AND b.state IN ('completed', 'failed', 'cancelled')
                AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = b.tenant_id AND j.batch_id = b.id)
                AND NOT EXISTS (SELECT 1 FROM ${this.t.archive} a WHERE a.tenant_id = b.tenant_id AND a.batch_id = b.id)`,
            [this.tenantId, ts, limit],
          )
        ).rowCount,
    );
  }

  async countBatches(): Promise<Record<BatchState, number>> {
    const counts = Object.fromEntries(BATCH_STATES.map((st) => [st, 0])) as Record<BatchState, number>;
    const rows = (await this.db.query<{ state: BatchState; n: number }>(`SELECT state, count(*)::int AS n FROM ${this.t.batches} WHERE tenant_id = $1 GROUP BY state`, [this.tenantId])).rows;
    for (const r of rows) counts[r.state] = Number(r.n);
    return counts;
  }

  /** The batch as this transaction sees it (it must exist). */
  private async batchRow(tx: Queryable, batchId: string): Promise<Batch> {
    return toBatch((await tx.query(`SELECT * FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2`, [batchId, this.tenantId])).rows[0]!);
  }

  async getBatch(batchId: string): Promise<Batch | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.batches} WHERE id = $1 AND tenant_id = $2`, [batchId, this.tenantId])).rows[0];
    return row ? toBatch(row) : undefined;
  }

  async listBatches(page: { cursor?: string; limit?: number; state?: BatchState }): Promise<Page<Batch>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = (
      await this.db.query(
        `SELECT * FROM ${this.t.batches} WHERE tenant_id = $1 AND ($2::text IS NULL OR id < $2) AND ($4::text IS NULL OR state = $4) ORDER BY id DESC LIMIT $3`,
        [this.tenantId, page.cursor ?? null, limit + 1, page.state ?? null],
      )
    ).rows;
    const items = rows.slice(0, limit).map(toBatch);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }

  /**
   * insertJobs' and insertFlow's work, in their transaction. With `checkKeys`, a job whose
   * unique key an unfinished job holds isn't inserted, and neither are its events and edges.
   */
  private async insertBatch(
    tx: Queryable,
    jobs: Unscoped<Job>[],
    events: NewJobEvent[],
    dependencies: DependencyEdge[],
    checkKeys: boolean,
  ): Promise<{ stored: Job[]; inserted: Job[]; settled: JobTransition[]; wake: string[] }> {
    jobs.forEach((j) => checkOwnTenant(j, this.tenantId, `job ${j.id}`));
    // Every unique key this batch may take, locked up front in one order (see lockKey).
    const keys = jobs.filter((j) => j.uniqueKey !== null && UNFINISHED_STATES.includes(j.state)).map((j) => [j.queue, j.uniqueKey!] as const);
    for (const [queue, key] of [...new Map(keys.map((k) => [JSON.stringify(k), k])).values()].sort((x, y) => (JSON.stringify(x) < JSON.stringify(y) ? -1 : 1))) {
      await this.lockKey(tx, queue, key);
    }
    const notInserted = new Set<string>();
    const stored: Job[] = [];
    if (keys.length === 0 || !checkKeys) {
      // Nothing to check first: the jobs and their history, a statement per MAX_ROWS_PER_INSERT jobs.
      for (let i = 0; i < jobs.length; i += MAX_ROWS_PER_INSERT) {
        const chunk = jobs.slice(i, i + MAX_ROWS_PER_INSERT);
        const ids = new Set(chunk.map((j) => j.id));
        await this.insertRowsWithHistory(tx, chunk, events.filter((e) => ids.has(e.jobId)));
      }
      const batchIds = new Set(jobs.map((j) => j.id));
      await this.insertHistory(tx, events.filter((e) => !batchIds.has(e.jobId))); // history of other jobs, if any
      stored.push(...jobs.map((j) => ({ ...j, tenantId: this.tenantId })));
    } else {
      for (const job of jobs) {
        const holder = checkKeys ? await this.insertUnlessKeyHeld(tx, job) : await this.insertJobRow(tx, job).then(() => undefined);
        if (holder) notInserted.add(job.id);
        stored.push(holder ?? { ...job, tenantId: this.tenantId });
      }
      await this.insertHistory(tx, events.filter((e) => !notInserted.has(e.jobId)));
    }
    const edges = dependencies.filter((d) => !notInserted.has(d.childId));
    // The parents' states, locked FOR SHARE (in id order) before they are read: a parent that
    // finishes at the same time either committed first (its new state is what the lock returns)
    // or waits for this transaction, and then sees the new edge and settles the child itself.
    const parentIds = [...new Set(edges.map((d) => d.parentId))].sort();
    const parents = new Map<string, JobState>();
    if (parentIds.length > 0) {
      // A parent in another tenant is not found, exactly like one that doesn't exist.
      const rows = (
        await tx.query<{ id: string; state: JobState }>(`SELECT id, state FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2 ORDER BY id FOR SHARE`, [
          parentIds,
          this.tenantId,
        ])
      ).rows;
      for (const r of rows) parents.set(r.id, r.state);
    }
    const children = new Set<string>();
    for (const d of edges) {
      const state = parents.get(d.parentId);
      if (state === undefined) throw new ValidationError(dependencyNotFound(d.parentId));
      if (d.onFailure === "fail" && FAILED_STATES.includes(state)) throw new ConflictError(dependencyAlreadyFailed(d.parentId, state));
      await tx.query(`INSERT INTO ${this.t.deps} (child_id, parent_id, on_failure, tenant_id) VALUES ($1, $2, $3, $4)`, [d.childId, d.parentId, d.onFailure, this.tenantId]);
      children.add(d.childId);
    }
    const settled: JobTransition[] = [];
    for (const id of children) {
      const job = stored.find((j) => j.id === id)!;
      const t = await this.settleChild(tx, id, job.updatedAt, null);
      if (t) settled.push(t);
    }
    const unblocked = jobs.filter((j) => !notInserted.has(j.id) && !children.has(j.id));
    const wake = await this.queuesToWake(tx, [...unblocked, ...settled.map((t) => t.job)]);
    return { stored, inserted: stored.filter((j, i) => j.id === jobs[i]!.id && !notInserted.has(j.id)), settled, wake };
  }

  /** Job rows and history rows, in one statement (at most MAX_ROWS_PER_INSERT jobs). */
  private async insertRowsWithHistory(tx: Queryable, jobs: Unscoped<Job>[], history: HistoryRow[]): Promise<void> {
    if (jobs.length === 0) return this.insertHistory(tx, history);
    const width = JOB_COLUMNS.length;
    // Every row's values, tenant included, in one flat parameter list.
    const params: unknown[] = jobs.flatMap((j) => jobValues(j, this.tenantId));
    const values = jobs.map((_, i) => `(${placeholders(width, i * width + 1)})`);
    const insertJobs = `INSERT INTO ${this.t.jobs} (${JOB_COLUMNS.join(", ")}) VALUES ${values.join(", ")}`;
    if (history.length === 0) {
      await tx.query(insertJobs, params);
      return;
    }
    // The history's foreign key is checked at the end of the statement, when the jobs are in
    // (and they are this tenant's: no ownership check is needed, or possible, here).
    await tx.query(`WITH jobs_in AS (${insertJobs}) ${this.log.historySql(history, params)}`, params);
  }

  /** History rows (job_events) of this tenant's jobs, in one statement; a job not found is an error. */
  private async insertHistory(tx: Queryable, history: HistoryRow[]): Promise<void> {
    if (history.length === 0) return;
    const params: unknown[] = [];
    const res = await tx.query(this.log.historySql(history, params, this.tenantId), params);
    if (res.rowCount !== history.length) throw new Error(`a job of the history entries was not found`);
  }

  /**
   * Insert a job, unless it is unfinished and an unfinished job already holds its queue and
   * unique key (stored before, or earlier in this transaction): then return that job instead.
   * ON CONFLICT waits for a concurrent insert of the same key to commit or roll back, and the
   * holder is read in a new statement, which sees it once committed. If the holder finished in
   * between, the insert is tried again.
   */
  private async insertUnlessKeyHeld(tx: Queryable, job: Unscoped<Job>): Promise<Job | undefined> {
    if (job.uniqueKey === null || !UNFINISHED_STATES.includes(job.state)) {
      await this.insertJobRow(tx, job);
      return undefined;
    }
    for (;;) {
      if ((await this.insertJobRow(tx, job, ON_KEY_CONFLICT)) === 1) return undefined;
      const holder = await this.holderOfKey(tx, job.queue, job.uniqueKey);
      if (holder) return holder;
    }
  }

  /**
   * The advisory lock of a queue's unique key, until the transaction ends. Everything that makes
   * a keyed job unfinished (an insert, a retry, a revived dependent) takes it before touching the
   * unique index. Without it, an INSERT ... ON CONFLICT and an UPDATE adding the same key at the
   * same moment can each wait for the other's uncommitted index entry: a deadlock, which
   * PostgreSQL only breaks after deadlock_timeout (1 s). With it they take turns, and the second
   * sees the first's committed job.
   */
  private async lockKey(tx: Queryable, queue: string, uniqueKey: string): Promise<void> {
    // Parts joined with chr(1), which no schema name, tenant id or queue name can contain: the
    // key can't be mistaken for another tenant's (or another queue's) even if the unique key can.
    await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:key'), hashtext($1 || chr(1) || $2 || chr(1) || $3 || chr(1) || $4))", [
      this.schema,
      this.tenantId,
      queue,
      uniqueKey,
    ]);
  }

  private async holderOfKey(q: Queryable, queue: string, uniqueKey: string): Promise<Job | undefined> {
    const row = (
      await q.query(
        `SELECT * FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND unique_key = $3 AND state IN (${UNFINISHED_SQL}) ORDER BY id LIMIT 1`,
        [this.tenantId, queue, uniqueKey],
      )
    ).rows[0];
    return row ? toJob(row) : undefined;
  }

  async getJob(id: string): Promise<Job | undefined> {
    return this.jobRow(this.db, id);
  }

  private async jobRow(q: Queryable, id: string): Promise<Job | undefined> {
    const row = (await q.query(`SELECT * FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rows[0];
    return row ? toJob(row) : undefined;
  }

  async listJobs(filter: JobFilter): Promise<Page<Job>> {
    const f = checkJobFilter(filter);
    const rows = await this.matching(f, null, f.limit + 1, "*");
    const items = rows.slice(0, f.limit).map(toJob);
    return { items, nextCursor: rows.length > f.limit ? items[items.length - 1]!.id : null };
  }

  /**
   * The jobs a checked filter matches (ids below its cursor), and with `states`, only those in one
   * of them; newest first, at most `limit`: whole rows (`*`), or their ids. listJobs, previews and
   * bulk candidates all read through this.
   */
  private async matching(f: CheckedJobFilter, states: JobState[] | null, limit: number, columns: "*" | "id"): Promise<Row[]> {
    if (states !== null && states.length === 0) return [];
    const where: string[] = ["tenant_id = $1"];
    const params: unknown[] = [this.tenantId];
    const add = (column: string, op: string, value: unknown) => {
      params.push(value);
      where.push(`${column} ${op} $${params.length}`);
    };
    if (f.queue) add("queue", "=", f.queue);
    if (f.state) add("state", "=", f.state);
    if (states !== null) {
      params.push(states);
      where.push(`state = ANY($${params.length}::text[])`);
    }
    if (f.name) add("name", "=", f.name);
    if (f.scheduleId) add("schedule_id", "=", f.scheduleId);
    if (f.batchId) add("batch_id", "=", f.batchId);
    if (f.concurrencyKey !== undefined) add("concurrency_key", "=", f.concurrencyKey);
    if (f.createdFrom !== undefined) add("created_at", ">=", f.createdFrom);
    if (f.createdBefore !== undefined) add("created_at", "<", f.createdBefore);
    if (f.cursor) add("id", "<", f.cursor);
    if (f.tags.length === 0) {
      params.push(limit);
      return (await this.db.query(`SELECT ${columns} FROM ${this.t.jobs} WHERE ${where.join(" AND ")} ORDER BY id DESC LIMIT $${params.length}`, params)).rows;
    }
    // A tag filter (docs/tags.md): one walk of a tag slot's index per arm (tagArms), each with
    // every other condition, newest first and cut at `limit`; the arms are merged by id (a Merge
    // Append of backward index scans). The outer query reads the rows, and its tenant condition
    // keeps them this tenant's. Parameters are numbered, so every arm shares the filter's and
    // each tag's.
    const ref = new Map<unknown, string>();
    const param = (value: unknown) => {
      if (!ref.has(value)) {
        params.push(value);
        ref.set(value, `$${params.length}`);
      }
      return ref.get(value)!;
    };
    const pageSize = param(limit);
    const hasTag = (tag: string) => `EXISTS (SELECT 1 FROM json_array_elements_text(jobs.tags::json) AS e(tag) WHERE e.tag = ${param(tag)})`;
    const arms: string[] = [];
    for (const arm of tagArms(f.tags, f.tagMatch)) {
      const conds = [...where, `${pgTagSlot(arm.slot)} = ${param(arm.tag)}`, ...arm.has.map(hasTag), ...arm.lacks.map((t) => `NOT ${hasTag(t)}`)];
      arms.push(`SELECT id FROM (SELECT id FROM ${this.t.jobs} WHERE ${conds.join(" AND ")} ORDER BY id DESC LIMIT ${pageSize}) AS arm${arms.length}`);
    }
    return (await this.db.query(`SELECT ${columns} FROM ${this.t.jobs} WHERE tenant_id = $1 AND id IN (${arms.join(" UNION ALL ")} ORDER BY id DESC LIMIT ${pageSize}) ORDER BY id DESC`, params)).rows;
  }

  async countJobs(queue?: string): Promise<QueueCounts> {
    const rows = queue
      ? (await this.db.query<{ state: JobState; n: number }>(`SELECT state, count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 GROUP BY state`, [this.tenantId, queue])).rows
      : (await this.db.query<{ state: JobState; n: number }>(`SELECT state, count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 GROUP BY state`, [this.tenantId])).rows;
    const counts = emptyCounts();
    for (const r of rows) counts[r.state] = Number(r.n);
    return counts;
  }

  async countActive(queue: string): Promise<number> {
    const row = (await this.db.query<{ n: number }>(`SELECT count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'active'`, [this.tenantId, queue])).rows[0];
    return Number(row?.n ?? 0);
  }

  async oldestWaiting(queue: string): Promise<number | null> {
    const row = (await this.db.query<{ t: number | null }>(`SELECT min(run_at) AS t FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting'`, [this.tenantId, queue])).rows[0];
    return row?.t == null ? null : Number(row.t);
  }

  async listGroups(queue: string, page: { after?: string; limit?: number; now: number }): Promise<Page<GroupStatus>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const after = page.after ?? "";
    // The next limit + 1 names after `after` from each source: groups served before, and groups
    // with jobs waiting (the claim index) or running (idx_jobs_group_active), one probe per group.
    const served = await this.db.query<{ group_key: string }>(
      `SELECT group_key FROM ${this.t.groups} WHERE tenant_id = $1 AND queue = $2 AND group_key > $3 ORDER BY group_key LIMIT $4`,
      [this.tenantId, queue, after, limit + 1],
    );
    const keys = served.rows.map((r) => r.group_key);
    for (const state of ["waiting", "active"]) keys.push(...(await this.nextGroups(queue, state, after, limit + 1)));
    const shown = [...new Set(keys)].sort(byteOrder).slice(0, limit + 1);
    if (shown.length === 0) return { items: [], nextCursor: null };
    const counts = await this.db.query(
      `SELECT group_key, 'waiting' AS state, count(*) AS n FROM ${this.t.jobs}
        WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting' AND group_key = ANY($3::text[]) GROUP BY group_key
       UNION ALL
       SELECT group_key, 'active' AS state, count(*) AS n FROM ${this.t.jobs}
        WHERE tenant_id = $1 AND queue = $2 AND state = 'active' AND group_key <> '' AND group_key = ANY($3::text[]) GROUP BY group_key`,
      [this.tenantId, queue, shown],
    );
    const rows = await this.db.query(
      `SELECT group_key, served_at, tokens, refilled_at FROM ${this.t.groups} WHERE tenant_id = $1 AND queue = $2 AND group_key = ANY($3::text[])`,
      [this.tenantId, queue, shown],
    );
    const settings = await this.getQueue(queue);
    return groupPage(shown, limit, counts.rows, rows.rows, settings && groupLimitsOf(settings), page.now);
  }

  /**
   * Up to `limit` names of groups (not '') with jobs in `state` in a queue, after `after`, in order:
   * one probe of the claim index (waiting) or of idx_jobs_group_active (active) each.
   */
  private async nextGroups(queue: string, state: string, after: string, limit: number): Promise<string[]> {
    const rows = await this.db.query<{ k: string }>(
      `WITH RECURSIVE g(k, n) AS (
         SELECT (SELECT group_key FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = $3 AND group_key <> '' AND group_key > $4 ORDER BY group_key LIMIT 1), 1
         UNION ALL
         SELECT (SELECT j.group_key FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = $3 AND j.group_key <> '' AND j.group_key > g.k ORDER BY j.group_key LIMIT 1), g.n + 1
           FROM g WHERE g.k IS NOT NULL AND g.n < $5)
       SELECT k FROM g WHERE k IS NOT NULL`,
      [this.tenantId, queue, state, after, limit],
    );
    return rows.rows.map((r) => r.k);
  }

  // ---------------------------------------------------------------------------------------------
  // Claims

  async claimNext(p: ClaimParams): Promise<ClaimResult | undefined> {
    checkClaim(p);
    // Sorted: every claim takes the queue locks in the same order, so claims can't deadlock.
    let queues = [...new Set(p.queues)].filter((q) => !p.exclude?.includes(q)).sort();
    if (queues.length === 0) return undefined;
    // A look without a transaction first, so that idle workers polling empty queues (or queues
    // holding only jobs whose labels they lack, or that a circuit breaker holds) don't open transactions. Only a hint: everything
    // is decided again below, under the locks. The label condition is the pick's (see there).
    // `due`: for each queue (in the order of `queues`), the largest group among its due waiting
    // jobs: NULL if it has none, '' if they have no group, so one backward step of the claim
    // index says both whether there is work and whether the queue has groups. (Asking the two
    // separately cost every claim another 0.2-0.3 ms of planning.) A queue with groups takes
    // them in turns, under its exclusive lock, so that each claim sees the turn the one before
    // it recorded. `limited`: the queues with a concurrency or rate limit, of their own or per
    // group, or with priority aging, locked exclusively too (their counts, buckets or oldest jobs
    // are read, then acted on). `rated`: those with a rate limit. `guarded`: those with a circuit
    // breaker: only a claim naming one of them looks further (guardedLook); for the others this is
    // the same look as without breakers, with no statement added.
    const hint = (
      await this.db.query<{ due: (string | null)[]; limited: string[]; rated: string[]; guarded: string[]; timed: string | null }>(
        `SELECT ARRAY(SELECT (SELECT j.group_key FROM ${this.t.jobs} j
                               WHERE j.tenant_id = $3 AND j.queue = g.queue AND j.state = 'waiting' AND j.run_at <= $2
                                 AND (j.expires_at IS NULL OR j.expires_at > $2)
                                 AND NOT EXISTS (SELECT 1 FROM ${this.t.workers} x WHERE x.tenant_id = $3 AND x.id = $4 AND x.state <> 'active')
                                 AND (j.required_labels IS NULL OR j.required_labels::jsonb <@ (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $3 AND w.id = $4))
                               ORDER BY j.group_key DESC LIMIT 1)
                        FROM unnest($1::text[]) WITH ORDINALITY AS g(queue, n) ORDER BY g.n) AS due,
                ARRAY(SELECT q.name FROM ${this.t.queues} q WHERE q.tenant_id = $3 AND q.name = ANY($1::text[])
                        AND (q.concurrency > 0 OR (${RATE_LIMITED}) OR q.group_concurrency > 0 OR q.group_rate_limit_max > 0 OR q.aging_ms > 0)
                      UNION
                      SELECT gl.queue FROM ${this.t.groupLimits} gl WHERE gl.tenant_id = $3 AND gl.queue = ANY($1::text[])) AS limited,
                ARRAY(SELECT q.name FROM ${this.t.queues} q WHERE q.tenant_id = $3 AND q.name = ANY($1::text[]) AND ${RATE_LIMITED}) AS rated,
                ARRAY(SELECT q.name FROM ${this.t.queues} q WHERE q.tenant_id = $3 AND q.name = ANY($1::text[]) AND q.breaker_probes IS NOT NULL) AS guarded,
                (SELECT json_object_agg(q.name, q.hours)::text FROM ${this.t.queues} q WHERE q.tenant_id = $3 AND q.name = ANY($1::text[]) AND q.hours IS NOT NULL AND NOT q.paused) AS timed`,
        [queues, p.now, this.tenantId, p.workerId],
      )
    ).rows[0]!;
    // `timed`: the stored hours of the requested queues that have hours and aren't paused (paused
    // comes first), by name; NULL when none has: a queue without hours costs no time zone work. A
    // queue closed by its hours is left out of what follows; if all are, the claim ends here, with
    // no transaction. Only a hint: the claim decides again under the locks.
    if (hint.timed !== null) {
      const timed = JSON.parse(hint.timed) as Record<string, string>;
      const keep = queues.map((q) => timed[q] === undefined || openByStoredHours(timed[q], p.now));
      hint.due = hint.due.filter((_, i) => keep[i]);
      queues = queues.filter((_, i) => keep[i]);
      hint.guarded = hint.guarded.filter((q) => queues.includes(q));
      hint.rated = hint.rated.filter((q) => queues.includes(q));
      if (queues.length === 0) return undefined;
    }
    if (hint.due.every((top) => top === null)) return undefined;
    const dueOf = new Map(queues.map((q, i) => [q, hint.due[i] ?? null]));
    const grouped = new Set(queues.filter((_, i) => (hint.due[i] ?? "") !== ""));
    const exclusive = new Set([...hint.limited, ...grouped]);
    if (hint.guarded.length > 0) {
      const look = await this.guardedLook(hint.guarded, queues, p.now);
      if (!look) return undefined;
      queues = look.queues;
      for (const q of look.exclusive) exclusive.add(q);
    }
    // Polls of a queue out of tokens don't open transactions either (only claims naming a
    // rate-limited queue pay for this look). Every due job is in a queue out of tokens: a
    // throttled claim, counted in memory (claimStats), as is what a claim runs into below.
    if (hint.rated.length > 0 && !(await this.dueWithTokens(queues, p.now))) {
      countClaim(this.claimStats, this.tenantId, { throttled: true, skipped: new Set() }, false);
      return undefined;
    }
    let seen = newClaimSeen();
    for (;;) {
      seen = newClaimSeen(); // only the attempt that ends the claim counts
      const outcome = await this.db.transaction(async (tx): Promise<{ again: string[] } | { claimed: ClaimResult | undefined }> => {
        for (const queue of queues) await this.lockQueue(tx, queue, exclusive.has(queue));
        // The worker (me): its registry row in this tenant, read once and locked FOR SHARE until
        // the claim commits. One that is registered may claim only while active; one that never
        // registered (no row) claims as it always did. The lock orders claims against drain,
        // resume and the sweep's state changes, which update the row: a change that commits first
        // is seen here (a locking read returns the row as committed), and one that comes later
        // waits for this claim to commit, so a worker found without running jobs has none.
        // Labels: a job that requires none passes on its NULL (OR stops there). Otherwise its
        // labels must all be in the worker's row (jsonb containment of arrays: order and
        // duplicates don't matter; no row: NULL, so nothing with labels passes).
        const me = (
          await tx.query<{ state: string; labels: string }>(`SELECT w.state, w.labels FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.id = $2 FOR SHARE`, [this.tenantId, p.workerId])
        ).rows[0];
        if (me && me.state !== "active") return { claimed: undefined };
        const labels = me && validJson(me.labels) ? me.labels : null;
        // Read under the locks (a new statement, so it sees every claim that committed before).
        const settings = (
          await tx.query<{ name: string; paused: boolean; keyed: boolean; concurrency: number; hours: string | null; breaker_probes: number | null; rated: boolean; active: number; group_concurrency: number; group_rate_limit_max: number; group_rate_limit_interval_ms: number; aging_ms: number }>(
            `SELECT q.name, q.paused, q.concurrency, q.hours, q.breaker_probes, (${RATE_LIMITED}) AS rated, q.group_concurrency, q.group_rate_limit_max, q.group_rate_limit_interval_ms, q.aging_ms,
                    (SELECT count(*) FROM ${this.t.jobs} j WHERE j.tenant_id = q.tenant_id AND j.queue = q.name AND j.state = 'active') AS active,
                    false AS keyed
               FROM ${this.t.queues} q WHERE q.tenant_id = $2 AND q.name = ANY($1::text[])`,
            [queues, this.tenantId],
          )
        ).rows;
        // A queue with group limits needs no row of its own in the queues table: read them where they are.
        const keyedQueues = new Set(
          (await tx.query<{ queue: string }>(`SELECT DISTINCT queue FROM ${this.t.groupLimits} WHERE tenant_id = $2 AND queue = ANY($1::text[])`, [queues, this.tenantId])).rows.map((r) => r.queue),
        );
        const limits = new Map<string, GroupLimits>();
        const aging = new Map<string, number>();
        for (const s of settings) {
          const groupLimits = groupLimitsOf({ groupConcurrency: Number(s.group_concurrency), groupRateLimitMax: Number(s.group_rate_limit_max), groupRateLimitIntervalMs: Number(s.group_rate_limit_interval_ms) });
          if (groupLimits) limits.set(s.name, groupLimits);
          if (Number(s.aging_ms) > 0) aging.set(s.name, Number(s.aging_ms));
        }
        // The states of the circuit breakers among them, if any (breaker_probes is NULL without one),
        // and each queue's limit as claimLimit decides it: null: held (paused, or its breaker open);
        // a half-open breaker's is its probes (or its concurrency limit, if lower).
        const withBreaker = settings.filter((s) => s.breaker_probes !== null).map((s) => s.name);
        const states = withBreaker.length === 0 ? new Map<string, BreakerGateRow>() : await this.breakerGates(tx, withBreaker);
        const gates = new Map(
          settings.map((s) => {
            const b = states.get(s.name);
            const gate = { paused: s.paused, concurrency: Number(s.concurrency), breakerProbes: s.breaker_probes === null ? null : Number(s.breaker_probes) };
            return [s.name, claimLimit({ ...gate, breakerState: b?.state ?? null, breakerOpenUntil: b?.openUntil ?? null }, p.now)] as const;
          }),
        );
        // A limit set since the hint (or a breaker that is half-open): its count or bucket is only safe under the exclusive lock. Start again.
        const unprotected = settings.filter((s) => (s.concurrency > 0 || (gates.get(s.name) ?? 0) > 0 || s.rated || limits.has(s.name) || aging.has(s.name)) && !exclusive.has(s.name)).map((s) => s.name);
        for (const q of keyedQueues) if (!exclusive.has(q) && !unprotected.includes(q)) unprotected.push(q);
        if (unprotected.length > 0) return { again: unprotected };
        const closed = new Set(
          settings
            .filter((s) => {
              const limit = gates.get(s.name);
              // Paused or breaker-held (null), then closed by its hours at the claim's time (as the SQLite
              // store decides it: openByStoredHours), then at its concurrency limit.
              if (limit !== null && s.hours !== null && !openByStoredHours(s.hours, p.now)) return true;
              return limit === null || (limit !== undefined && limit > 0 && s.active >= limit);
            })
            .map((s) => s.name),
        );
        // The buckets of the rate-limited queues still open, read under their exclusive locks.
        const rated = settings.filter((s) => s.rated && !closed.has(s.name)).map((s) => s.name);
        const tokens = rated.length > 0 ? await this.bucketTokens(tx, rated, p.now) : new Map<string, number>();
        for (const [queue, n] of tokens) {
          if (n >= 1) continue;
          closed.add(queue);
          if (dueOf.get(queue) !== null) seen.throttled = true; // it had jobs due
        }
        const open = queues.filter((q) => !closed.has(q));
        if (open.length === 0) return { claimed: undefined };
        // A queue with grouped jobs waiting (as the hint saw it: this holds that queue's exclusive
        // lock) takes its groups in turns. Otherwise exactly as before groups. (Grouped jobs that
        // arrived since the hint are taken in that order once; the next claim sees them.) A queue
        // with per-group limits always takes turns, so that no claim takes a job past them. A queue
        // with aging looks for its oldest aged job there too (under its exclusive lock).
        const inTurn = open.filter((q) => grouped.has(q) || limits.has(q) || aging.has(q));
        const picked =
          inTurn.length > 0
            ? await this.claimInTurn(tx, open, inTurn, p, limits, aging, grouped, seen, labels)
            : (
                await tx.query(
                  `WITH next AS (
                     SELECT id FROM ${this.t.jobs} c
                      WHERE c.tenant_id = $6 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2
                        AND (expires_at IS NULL OR expires_at > $2)
                        AND ${this.groupRoom("c", "$6")}
                        AND (required_labels IS NULL OR required_labels::jsonb <@ COALESCE($8::jsonb, (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $6 AND w.id = $7)))
                      ORDER BY priority DESC, run_at, id
                      LIMIT 1
                      FOR NO KEY UPDATE SKIP LOCKED)
                   UPDATE ${this.t.jobs} j SET state = 'active', attempts = j.attempts + 1, worker_id = $3, lease_token = $4,
                          lease_expires_at = $5, started_at = $2, updated_at = $2, progress = 0
                     FROM next WHERE j.id = next.id AND j.state = 'waiting' AND (j.expires_at IS NULL OR j.expires_at > $2) AND j.tenant_id = $6
                   RETURNING j.*`,
                  [open, p.now, p.workerId, p.leaseToken, p.leaseExpiresAt, this.tenantId, p.workerId, labels],
                )
              ).rows[0];
        // The job the turn picked was changed meanwhile (cancelled): look again.
        if (picked === "again") return { again: [] };
        if (!picked) return { claimed: undefined };
        // claimInTurn says whether its job was taken because it had aged; the plain claim gives a row.
        const { row, aged } = inTurn.length > 0 ? (picked as { row: Record<string, unknown>; aged: boolean }) : { row: picked as Record<string, unknown>, aged: false };
        const job = toJob(row);
        // The job's queue pays one token, read above under its exclusive lock.
        const available = tokens.get(job.queue);
        if (available !== undefined) await this.takeToken(tx, job.queue, available, p.now);
        const history = [{ jobId: job.id, type: "claimed", data: { workerId: p.workerId, attempt: job.attempts }, at: p.now }];
        return { claimed: { job, events: await this.recordEvents(tx, { kind: "claim", job, workerId: p.workerId, at: p.now, aged }, { history, checkTenant: this.tenantId }) } };
      });
      if ("again" in outcome) {
        for (const q of outcome.again) exclusive.add(q);
        continue;
      }
      countClaim(this.claimStats, this.tenantId, seen, outcome.claimed !== undefined);
      return outcome.claimed;
    }
  }

  /**
   * The claim of a job when some of the open queues have groups, group limits or aging (`inTurn`,
   * each locked exclusively). A queue with groups or group limits offers the next job of the
   * group whose turn it is (groupHead), or with aging that group's oldest aged job if it has one
   * (agedHead). A queue with aging only offers its oldest aged job, if any. The other queues (and
   * those) offer their best job (locked, skipping jobs other claims hold). The best of those
   * (bestCandidate: aged first, oldest first; then priority, run_at, id) is leased, and if it was
   * a group's turn, the turn is recorded. "again" if the chosen job is no longer waiting
   * (cancelled since it was read).
   */
  private async claimInTurn(
    tx: Queryable,
    open: string[],
    inTurn: string[],
    p: ClaimParams,
    limits: Map<string, GroupLimits>,
    aging: Map<string, number>,
    grouped: Set<string>,
    seen: ClaimSeen,
    labels: string | null,
  ): Promise<{ row: Record<string, unknown>; aged: boolean } | undefined | "again"> {
    const candidates: (ClaimCandidate & { queue: string; group: string; groupTokens?: number })[] = [];
    const takesTurns = (q: string) => grouped.has(q) || limits.has(q);
    for (const queue of inTurn) {
      const agingMs = aging.get(queue);
      if (!takesTurns(queue)) {
        // Aging only: its oldest aged job (its best job is among the plain candidates below).
        const aged = await this.agedHead(tx, queue, "", p.now - agingMs!, p.workerId, labels, p.now);
        if (aged) candidates.push({ ...aged, queue, group: "", inTurn: false, aged: true });
        continue;
      }
      let head: { id: string; group: string; priority: number; runAt: number } | undefined;
      let groupTokens: number | undefined;
      const queueLimits = limits.get(queue);
      if (queueLimits) {
        // Per-group limits: the first group in turn order that is not at one of them.
        const first = firstOpenGroup(await this.groupHeadsLimited(tx, queue, p.now, p.workerId, labels), queueLimits, p.now, seen.skipped);
        head = first?.head;
        groupTokens = first?.tokens;
      } else {
        head = await this.groupHead(tx, queue, p.now, p.workerId, labels);
      }
      if (!head) continue;
      const aged = agingMs === undefined ? undefined : await this.agedHead(tx, queue, head.group, p.now - agingMs, p.workerId, labels, p.now);
      if (aged) candidates.push({ ...aged, queue, group: head.group, inTurn: true, aged: true, groupTokens });
      else candidates.push({ id: head.id, group: head.group, priority: head.priority, runAt: head.runAt, queue, inTurn: true, groupTokens });
    }
    const plain = open.filter((q) => !takesTurns(q));
    if (plain.length > 0) {
      const r = (
        await tx.query<{ id: string; queue: string; priority: number; run_at: number }>(
          `SELECT id, queue, priority, run_at FROM ${this.t.jobs} c
            WHERE c.tenant_id = $3 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2
              AND (expires_at IS NULL OR expires_at > $2)
              AND ${this.groupRoom("c", "$3")}
              AND (required_labels IS NULL OR required_labels::jsonb <@ COALESCE($5::jsonb, (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $3 AND w.id = $4)))
            ORDER BY priority DESC, run_at, id LIMIT 1
            FOR NO KEY UPDATE SKIP LOCKED`,
          [plain, p.now, this.tenantId, p.workerId, labels],
        )
      ).rows[0];
      if (r) candidates.push({ id: r.id, queue: r.queue, group: "", priority: Number(r.priority), runAt: Number(r.run_at), inTurn: false });
    }
    const best = bestCandidate(candidates);
    if (!best) return undefined;
    const row = (
      await tx.query(
        `UPDATE ${this.t.jobs} SET state = 'active', attempts = attempts + 1, worker_id = $2, lease_token = $3,
                lease_expires_at = $4, started_at = $5, updated_at = $5, progress = 0
          WHERE id = $1 AND state = 'waiting' AND tenant_id = $6
         RETURNING *`,
        [best.id, p.workerId, p.leaseToken, p.leaseExpiresAt, p.now, this.tenantId],
      )
    ).rows[0];
    if (!row) return "again";
    if (best.inTurn) await this.recordTurn(tx, best.queue, best.group, p.now, best.groupTokens);
    return { row, aged: best.aged === true };
  }

  /**
   * Priority aging: the oldest job of a queue's group ('' for jobs without one) that was ready
   * (run_at) at or before `cutoff` (now - agingMs), if any (call under the queue's exclusive
   * lock). The claim index orders each priority level by run_at, so the oldest job is the first
   * job of one of the levels: this steps through the group's levels (one probe each) and takes
   * the oldest of their first jobs. No index on ready time is needed (docs/fairness.md).
   */
  private async agedHead(tx: Queryable, queue: string, group: string, cutoff: number, workerId: string, labels: string | null, now: number): Promise<{ id: string; priority: number; runAt: number } | undefined> {
    const row = (
      await tx.query<{ id: string; priority: number; run_at: number }>(
        `WITH RECURSIVE lv(p) AS (
           (SELECT priority FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting' AND group_key = $3 ORDER BY priority DESC LIMIT 1)
           UNION ALL
           SELECT (SELECT j.priority FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key = $3 AND j.priority < lv.p
                    ORDER BY j.priority DESC LIMIT 1)
             FROM lv WHERE lv.p IS NOT NULL)
         SELECT h.id, h.priority, h.run_at
           FROM lv
           CROSS JOIN LATERAL (SELECT j.id, j.priority, j.run_at FROM ${this.t.jobs} j
                                WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key = $3 AND j.priority = lv.p
                                  AND (j.expires_at IS NULL OR j.expires_at > $7)
                                  AND ${this.groupRoom("j", "$1")}
                                  AND (j.required_labels IS NULL OR j.required_labels::jsonb <@ COALESCE($6::jsonb, (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.id = $5)))
                                ORDER BY j.run_at, j.id LIMIT 1) h
          WHERE lv.p IS NOT NULL AND h.run_at <= $4
          ORDER BY h.run_at, h.id
          LIMIT 1`,
        [this.tenantId, queue, group, cutoff, workerId, labels, now],
      )
    ).rows[0];
    return row ? { id: row.id, priority: Number(row.priority), runAt: Number(row.run_at) } : undefined;
  }

  /**
   * The groups of a queue with per-group limits (under its exclusive lock): like groupHead, but
   * every group with a job due, in turn order, with how many of its jobs are active (through
   * idx_jobs_group_active) and its bucket, for firstOpenGroup to pass over the groups at a limit.
   * Jobs without a group ('') are not counted: no group limit applies to them.
   */
  private async groupHeadsLimited(tx: Queryable, queue: string, now: number, workerId: string, labels: string | null): Promise<GroupHeadRow[]> {
    const rows = (
      await tx.query(
        `WITH RECURSIVE g(k) AS (
           (SELECT group_key FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting' ORDER BY group_key LIMIT 1)
           UNION ALL
           SELECT (SELECT j.group_key FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key > g.k ORDER BY j.group_key LIMIT 1)
             FROM g WHERE g.k IS NOT NULL)
         SELECT h.id, h.group_key, h.priority, h.run_at, t.tokens, t.refilled_at,
                CASE WHEN h.group_key = '' THEN 0
                     ELSE (SELECT count(*) FROM ${this.t.jobs} a
                            WHERE a.tenant_id = $1 AND a.queue = $2 AND a.state = 'active' AND a.group_key = h.group_key AND a.group_key <> '') END AS active
           FROM g
           CROSS JOIN LATERAL (SELECT j.id, j.group_key, j.priority, j.run_at FROM ${this.t.jobs} j
                                WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key = g.k AND j.run_at <= $3
                                  AND (j.expires_at IS NULL OR j.expires_at > $3)
                                  AND ${this.groupRoom("j", "$1")}
                                  AND (j.required_labels IS NULL OR j.required_labels::jsonb <@ COALESCE($5::jsonb, (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.id = $4)))
                                ORDER BY j.priority DESC, j.run_at, j.id LIMIT 1) h
           LEFT JOIN ${this.t.groups} t ON t.tenant_id = $1 AND t.queue = $2 AND t.group_key = h.group_key
          WHERE g.k IS NOT NULL
          ORDER BY t.turn NULLS FIRST, h.priority DESC, h.run_at, h.id`,
        [this.tenantId, queue, now, workerId, labels],
      )
    ).rows;
    return rows.map(toGroupHead);
  }

  /**
   * The next job of a grouped queue (call under its exclusive lock): from the group that was
   * served longest ago (never: first), among those with a job due at `now`, its best job. Ties
   * (groups never served) go to the best job. Jobs without a group are one more group (''). One
   * probe of the claim index per group with jobs waiting (the recursive part steps from one
   * group to the next).
   */
  private async groupHead(tx: Queryable, queue: string, now: number, workerId: string, labels: string | null): Promise<{ id: string; group: string; priority: number; runAt: number } | undefined> {
    const row = (
      await tx.query<{ id: string; group_key: string; priority: number; run_at: number }>(
        `WITH RECURSIVE g(k) AS (
           (SELECT group_key FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting' ORDER BY group_key LIMIT 1)
           UNION ALL
           SELECT (SELECT j.group_key FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key > g.k ORDER BY j.group_key LIMIT 1)
             FROM g WHERE g.k IS NOT NULL)
         SELECT h.id, h.group_key, h.priority, h.run_at
           FROM g
           CROSS JOIN LATERAL (SELECT j.id, j.group_key, j.priority, j.run_at FROM ${this.t.jobs} j
                                WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'waiting' AND j.group_key = g.k AND j.run_at <= $3
                                  AND (j.expires_at IS NULL OR j.expires_at > $3)
                                  AND ${this.groupRoom("j", "$1")}
                                  AND (j.required_labels IS NULL OR j.required_labels::jsonb <@ COALESCE($5::jsonb, (SELECT w.labels::jsonb FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.id = $4)))
                                ORDER BY j.priority DESC, j.run_at, j.id LIMIT 1) h
           LEFT JOIN ${this.t.groups} t ON t.tenant_id = $1 AND t.queue = $2 AND t.group_key = h.group_key
          WHERE g.k IS NOT NULL
          ORDER BY t.turn NULLS FIRST, h.priority DESC, h.run_at, h.id
          LIMIT 1`,
        [this.tenantId, queue, now, workerId, labels],
      )
    ).rows[0];
    return row ? { id: row.id, group: row.group_key, priority: Number(row.priority), runAt: Number(row.run_at) } : undefined;
  }

  /**
   * A grouped queue served `group` at `now` (under its exclusive lock): it goes to the back of the
   * queue's turns. `tokens`: the group's tokens before this claim, if it has a rate limit; one is
   * taken.
   */
  private async recordTurn(tx: Queryable, queue: string, group: string, now: number, tokens?: number): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.groups} AS t (queue, group_key, turn, served_at, tokens, refilled_at, tenant_id)
       SELECT $1, $2, coalesce(max(turn), 0) + 1, $4, $5::double precision, $6::bigint, $3 FROM ${this.t.groups} WHERE tenant_id = $3 AND queue = $1
       ON CONFLICT (tenant_id, queue, group_key) DO UPDATE SET turn = excluded.turn, served_at = excluded.served_at,
         tokens = coalesce(excluded.tokens, t.tokens),
         refilled_at = CASE WHEN excluded.tokens IS NULL THEN t.refilled_at ELSE greatest(t.refilled_at, excluded.refilled_at) END`,
      [queue, group, this.tenantId, now, tokens === undefined ? null : tokens - 1, tokens === undefined ? null : now],
    );
  }

  /** Whether any of `queues` has a due waiting job, leaving out queues whose bucket is out of tokens at `now` (a hint, no locks). */
  private async dueWithTokens(queues: string[], now: number): Promise<boolean> {
    const row = (
      await this.db.query<{ due: boolean }>(
        `SELECT EXISTS (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $3 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2
                  AND queue NOT IN (SELECT q.name FROM ${this.t.queues} q JOIN ${this.t.buckets} b ON b.tenant_id = q.tenant_id AND b.queue = q.name
                                     WHERE q.tenant_id = $3 AND q.name = ANY($1::text[]) AND ${BUCKET_TOKENS} < 1)) AS due`,
        [queues, now, this.tenantId],
      )
    ).rows[0]!;
    return row.due;
  }

  /** The tokens in each rate-limited queue's bucket at `now` (call under the queues' exclusive locks). */
  private async bucketTokens(tx: Queryable, queues: string[], now: number): Promise<Map<string, number>> {
    const rows = (
      await tx.query<{ name: string; tokens: number | null }>(
        `SELECT q.name, ${BUCKET_TOKENS} AS tokens
           FROM ${this.t.queues} q LEFT JOIN ${this.t.buckets} b ON b.tenant_id = q.tenant_id AND b.queue = q.name
          WHERE q.tenant_id = $3 AND q.name = ANY($1::text[])`,
        [queues, now, this.tenantId],
      )
    ).rows;
    return new Map(rows.filter((r) => r.tokens !== null).map((r) => [r.name, Number(r.tokens)]));
  }

  /** Write a queue's bucket after a claim took one of its `available` tokens at `now` (under its exclusive lock). */
  private async takeToken(tx: Queryable, queue: string, available: number, now: number): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.buckets} AS b (queue, tokens, refilled_at, tenant_id) VALUES ($1, $2, $3, $4)
       ON CONFLICT (tenant_id, queue) DO UPDATE SET tokens = excluded.tokens, refilled_at = greatest(b.refilled_at, excluded.refilled_at)`,
      [queue, available - 1, now, this.tenantId],
    );
  }

  /**
   * In a claim, for the candidate job aliased `c` (of tenant `tenant`, a parameter): it is in no
   * concurrency group, or its group has no limit, or fewer of the group's jobs are active than the
   * limit. The count runs through idx_jobs_concurrency_active; a job without a key reads nothing more.
   * Safe because a queue with group limits is claimed under its exclusive lock (see claimNext).
   */
  private groupRoom(c: string, tenant: string): string {
    return `(${c}.concurrency_key IS NULL OR NOT EXISTS (
                SELECT 1 FROM ${this.t.groupLimits} g
                 WHERE g.tenant_id = ${tenant} AND g.queue = ${c}.queue AND g.concurrency_key = ${c}.concurrency_key
                   AND g.max_active <= (SELECT count(*) FROM ${this.t.jobs} a
                                         WHERE a.tenant_id = ${tenant} AND a.queue = ${c}.queue AND a.concurrency_key = ${c}.concurrency_key
                                           AND a.concurrency_key IS NOT NULL AND a.state = 'active')))`;
  }

  /**
   * The look of a claim on queues with a circuit breaker (`guarded`, among `queues`): their
   * breakers' states, decided as under the locks (claimLimit). Undefined if no queue can give a
   * job: every queue is held (paused, or its breaker open or forced open), or no job is due in the
   * others. Otherwise the queues to claim from (without the held ones) and those whose lock the
   * claim takes exclusively (a half-open breaker, or a concurrency limit, among `guarded`).
   */
  private async guardedLook(guarded: string[], queues: string[], now: number): Promise<{ queues: string[]; exclusive: string[] } | undefined> {
    const rows = (
      await this.db.query<{ name: string; paused: boolean; concurrency: number; breaker_probes: number | null; state: StoredBreakerState | null; open_until: number | null }>(
        `SELECT q.name, q.paused, q.concurrency, q.breaker_probes, b.state, b.open_until
           FROM ${this.t.queues} q LEFT JOIN ${this.t.breakers} b ON b.tenant_id = q.tenant_id AND b.queue = q.name
          WHERE q.tenant_id = $1 AND q.name = ANY($2::text[])`,
        [this.tenantId, guarded],
      )
    ).rows;
    const held = new Set<string>();
    const exclusive: string[] = [];
    for (const r of rows) {
      const limit = claimLimit(
        {
          paused: r.paused,
          concurrency: Number(r.concurrency),
          breakerProbes: r.breaker_probes === null ? null : Number(r.breaker_probes),
          breakerState: r.state,
          breakerOpenUntil: r.open_until === null ? null : Number(r.open_until),
        },
        now,
      );
      if (limit === null) held.add(r.name);
      else if (limit > 0) exclusive.push(r.name);
    }
    if (held.size === 0) return { queues, exclusive };
    const rest = queues.filter((q) => !held.has(q));
    if (rest.length === 0) return undefined;
    // The first look's due may have been the held queues' jobs.
    const due = (
      await this.db.query<{ due: boolean }>(
        `SELECT EXISTS (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $3 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2) AS due`,
        [rest, now, this.tenantId],
      )
    ).rows[0]!.due;
    return due ? { queues: rest, exclusive } : undefined;
  }

  /** The stored states of these queues' breakers (a queue with none stored is left out: closed). */
  private async breakerGates(tx: Queryable, queues: string[]): Promise<Map<string, BreakerGateRow>> {
    const rows = (
      await tx.query<{ queue: string; state: StoredBreakerState; open_until: number | null }>(
        `SELECT queue, state, open_until FROM ${this.t.breakers} WHERE tenant_id = $1 AND queue = ANY($2::text[])`,
        [this.tenantId, queues],
      )
    ).rows;
    return new Map(rows.map((r) => [r.queue, { state: r.state, openUntil: r.open_until === null ? null : Number(r.open_until) }]));
  }

  /**
   * The advisory lock of a queue in this schema, until the transaction ends. Claims take it
   * shared (exclusive for a queue with a concurrency limit); changing the queue's settings takes
   * it exclusively. The key is two hashes; a collision only makes two queues wait for each other.
   */
  private async lockQueue(tx: Queryable, queue: string, exclusive: boolean): Promise<void> {
    const fn = exclusive ? "pg_advisory_xact_lock" : "pg_advisory_xact_lock_shared";
    // chr(1) separates the parts (see lockKey).
    await tx.query(`SELECT ${fn}(hashtext('conveyor:queue'), hashtext($1 || chr(1) || $2 || chr(1) || $3))`, [this.schema, this.tenantId, queue]);
  }

  // ---------------------------------------------------------------------------------------------
  // The worker registry: one statement per call (see TenantStore). Under READ COMMITTED an UPDATE
  // that waited for another one on the same row checks its WHERE again on the row as committed,
  // so a heartbeat and the stale sweep can't both succeed, whichever order they commit in.

  async registerWorker(worker: NewWorker, now: number, opts: WorkerRegisterOptions = {}): Promise<WorkerChange> {
    const w = workerRegistration(worker);
    return this.db.transaction(async (tx) => {
      // With a limit, the tenant's row is locked first: registrations of a tenant then take their
      // slots one at a time, each counting those before it.
      const quotas = (await tx.query(`SELECT ${QUOTA_SELECT} FROM ${this.t.tenants} WHERE id = $1`, [this.tenantId])).rows[0];
      const limit = effectiveQuota(quotas ? toQuotas(quotas) : NO_QUOTAS, "maxWorkers", opts.defaults);
      let held = false;
      if (limit !== null) {
        await tx.query(`SELECT 1 FROM ${this.t.tenants} WHERE id = $1 FOR UPDATE`, [this.tenantId]);
        // Whether it holds a slot already, its row locked (the sweep skips it) until the write.
        const current = (await tx.query<{ state: string }>(`SELECT state FROM ${this.t.workers} WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [this.tenantId, w.id])).rows[0];
        held = current !== undefined && (current.state === "active" || current.state === "draining");
      }
      const row = (
        await tx.query(
          `INSERT INTO ${this.t.workers} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id, drain_deadline, name, version, host, concurrency)
           VALUES ($1, $2, $3, 'active', $4, $4, $4, $5, NULL, $6, $7, $8, $9)
           ON CONFLICT (tenant_id, id) DO UPDATE SET labels = EXCLUDED.labels, queues = EXCLUDED.queues, state = 'active',
             registered_at = EXCLUDED.registered_at, last_heartbeat_at = EXCLUDED.last_heartbeat_at, state_changed_at = EXCLUDED.state_changed_at,
             drain_deadline = NULL, name = EXCLUDED.name, version = EXCLUDED.version, host = EXCLUDED.host, concurrency = EXCLUDED.concurrency
           RETURNING *`,
          [w.id, w.labels, w.queues, now, this.tenantId, w.name, w.version, w.host, w.concurrency],
        )
      ).rows[0]!;
      if (limit !== null && !held) overQuota("maxWorkers", limit, await this.count(tx, "maxWorkers", now, limit + 1));
      const registered = toWorker(row);
      if (opts.audit) await this.writeAudit(tx, opts.audit);
      return { worker: registered, events: await this.recordEvents(tx, { kind: "worker", type: "worker.registered", worker: registered, at: now }, { checkTenant: this.tenantId }) };
    });
  }

  async heartbeatWorker(id: string, now: number): Promise<WorkerRecord | undefined> {
    checkRegistryWorkerId(id);
    const row = (
      await this.db.query(
        `UPDATE ${this.t.workers} SET last_heartbeat_at = GREATEST(last_heartbeat_at, $1) WHERE tenant_id = $2 AND id = $3 AND state IN ('active', 'draining') RETURNING *`,
        [now, this.tenantId, id],
      )
    ).rows[0];
    return row ? toWorker(row) : undefined;
  }

  async drainWorker(id: string, now: number, opts: { deadline?: number | null; audit?: AuditInput } = {}): Promise<WorkerChange | undefined> {
    checkRegistryWorkerId(id);
    const deadline = drainDeadline(opts.deadline);
    return this.db.transaction(async (tx) => {
      // One statement: the row locked as it was (was), then changed if it was active; a draining
      // one is returned as it is (no change, no event).
      const row = (
        await tx.query(
          `WITH old AS (SELECT id, state FROM ${this.t.workers} WHERE tenant_id = $3 AND id = $4 AND state IN ('active', 'draining') FOR UPDATE)
           UPDATE ${this.t.workers} w SET state = 'draining',
                  state_changed_at = CASE WHEN old.state = 'draining' THEN w.state_changed_at ELSE $1::bigint END,
                  drain_deadline = CASE WHEN old.state = 'draining' THEN w.drain_deadline ELSE $2::bigint END
             FROM old WHERE w.tenant_id = $3 AND w.id = old.id
           RETURNING w.*, old.state AS was`,
          [now, deadline, this.tenantId, id],
        )
      ).rows[0];
      if (!row) return undefined;
      const worker = toWorker(row);
      if (row.was === "draining") return { worker, events: [] };
      if (opts.audit) await this.writeAudit(tx, opts.audit);
      return { worker, events: await this.recordEvents(tx, { kind: "worker", type: "worker.draining", worker, at: now }, { checkTenant: this.tenantId }) };
    });
  }

  async resumeWorker(id: string, now: number, opts: { audit?: AuditInput } = {}): Promise<WorkerChange | undefined> {
    checkRegistryWorkerId(id);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `WITH old AS (SELECT id, state FROM ${this.t.workers} WHERE tenant_id = $2 AND id = $3 AND state IN ('active', 'draining') FOR UPDATE)
           UPDATE ${this.t.workers} w SET state = 'active',
                  state_changed_at = CASE WHEN old.state = 'active' THEN w.state_changed_at ELSE $1::bigint END, drain_deadline = NULL
             FROM old WHERE w.tenant_id = $2 AND w.id = old.id
           RETURNING w.*, old.state AS was`,
          [now, this.tenantId, id],
        )
      ).rows[0];
      if (!row) return undefined;
      const worker = toWorker(row);
      if (row.was === "active") return { worker, events: [] };
      if (opts.audit) await this.writeAudit(tx, opts.audit);
      return { worker, events: await this.recordEvents(tx, { kind: "worker", type: "worker.resumed", worker, at: now }, { checkTenant: this.tenantId }) };
    });
  }

  async sweepWorkers(p: WorkerSweepParams): Promise<WorkerSweep> {
    const before = staleBefore(p.now, p.timeoutMs);
    const limit = sweepBatch(p.limit);
    return this.db.transaction(async (tx) => {
      // One statement decides the batch. overdue, done and lost lock the rows they pick, skipping
      // rows another transaction holds (a heartbeat, a claim, a completion: left for the next
      // batch); a locking read that waited sees the row as committed. A claim holds its worker's
      // row FOR SHARE until it commits (see claimNext), so a draining worker found here without a
      // running job has none. The sub-statements share one snapshot: workers changed here are
      // passed on by RETURNING, and those changed before are found in the table. A draining worker
      // that is overdue is stale (overdue), not left (done skips it). Running jobs are found
      // through the index of running jobs by worker, in no particular order (an order by id could
      // be served by walking the primary key over every job). The claim counted the attempt; it
      // stays used.
      const row = (
        await tx.query<{ stale: string; left_workers: string; jobs: string }>(
          `WITH overdue AS (
             SELECT id FROM ${this.t.workers}
              WHERE tenant_id = $1 AND state IN ('active', 'draining') AND last_heartbeat_at < $2
              ORDER BY last_heartbeat_at, id LIMIT $3
              FOR UPDATE SKIP LOCKED
           ), marked AS (
             UPDATE ${this.t.workers} w SET state = 'stale', state_changed_at = $4::bigint
               FROM overdue o
              WHERE w.tenant_id = $1 AND w.id = o.id AND w.state IN ('active', 'draining') AND w.last_heartbeat_at < $2
             RETURNING w.*
           ), done AS (
             SELECT d.id FROM ${this.t.workers} d
              WHERE d.tenant_id = $1 AND d.state = 'draining' AND d.last_heartbeat_at >= $2
                AND (d.drain_deadline < $4::bigint
                     OR (d.last_heartbeat_at > d.state_changed_at
                         AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} r WHERE r.tenant_id = $1 AND r.state = 'active' AND r.worker_id = d.id)))
              ORDER BY d.id LIMIT $3
              FOR UPDATE SKIP LOCKED
           ), ended AS (
             UPDATE ${this.t.workers} w SET state = 'left', state_changed_at = $4::bigint
               FROM done e
              WHERE w.tenant_id = $1 AND w.id = e.id AND w.state = 'draining'
             RETURNING w.*
           ), changed AS (
             SELECT m.id, m.state FROM marked m
             UNION ALL SELECT e.id, e.state FROM ended e
           ), lost AS (
             -- Running jobs whose worker is gone: changed here, or stale or left before (its row
             -- found by key: old gone workers pile up, so they are never read as a whole).
             SELECT j.id, COALESCE(c.state, s.state) AS worker_state FROM ${this.t.jobs} j
               LEFT JOIN changed c ON c.id = j.worker_id
               LEFT JOIN ${this.t.workers} s ON s.tenant_id = $1 AND s.id = j.worker_id AND s.state IN ('stale', 'left')
              WHERE j.tenant_id = $1 AND j.state = 'active' AND (c.id IS NOT NULL OR s.id IS NOT NULL)
              LIMIT $3
              FOR UPDATE OF j SKIP LOCKED
           ), released AS (
             UPDATE ${this.t.jobs} j SET
                    state = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'waiting' END,
                    run_at = CASE WHEN j.attempts >= j.max_attempts THEN j.run_at ELSE $4::bigint END,
                    finished_at = CASE WHEN j.attempts >= j.max_attempts THEN $4::bigint ELSE NULL END,
                    last_error = 'worker ' || j.worker_id || CASE l.worker_state
                      WHEN 'left' THEN ' did not finish draining by its deadline (handed over)' ELSE ' stopped sending heartbeats (stale)' END,
                    updated_at = $4::bigint, lease_token = NULL, lease_expires_at = NULL
               FROM lost l
              WHERE j.id = l.id AND j.tenant_id = $1 AND j.state = 'active'
             RETURNING j.*, l.worker_state
           )
           SELECT (SELECT coalesce(json_agg(m), '[]'::json) FROM marked m)::text AS stale,
                  (SELECT coalesce(json_agg(e), '[]'::json) FROM ended e)::text AS left_workers,
                  (SELECT coalesce(json_agg(r), '[]'::json) FROM released r)::text AS jobs`,
          [this.tenantId, before, limit, p.now],
        )
      ).rows[0]!;
      const stale = (JSON.parse(row.stale) as Row[]).map(toWorker).sort(byWorkerId);
      const left = (JSON.parse(row.left_workers) as Row[]).map(toWorker).sort(byWorkerId);
      const taken = (JSON.parse(row.jobs) as Row[]).map((r) => ({ job: toJob(r), reason: releaseReason(String(r.worker_state)) })).sort((a, b) => byWorkerId(a.job, b.job));
      const released: WorkerRelease[] = [];
      const history: HistoryRow[] = [];
      for (const { job, reason } of taken) {
        const h = releaseHistory(job, reason);
        history.push({ jobId: job.id, type: h.type, data: h.data, at: p.now });
        await this.writeAudit(tx, { actor: SYSTEM_ACTOR, action: RELEASE_RECORDS[reason].audit, targetId: job.id, at: p.now });
        const dead = job.state === "dead";
        const changed = await this.transitioned(tx, job, "active", dead ? await this.settleDependents(tx, job.id, p.now) : [], dead ? p.now : undefined);
        released.push({ ...changed, workerId: job.workerId!, reason });
      }
      // Wake the queues of jobs that are waiting now, and those whose running jobs left (a slot
      // under a concurrency limit is free): a hint, so one too many does no harm.
      const wake = [...released.map((r) => r.job.queue), ...released.flatMap((r) => r.dependents.filter((d) => d.job.state === "waiting").map((d) => d.job.queue))];
      const workers = [...stale.map((worker) => ({ type: "worker.stale" as const, worker })), ...left.map((worker) => ({ type: "worker.left" as const, worker }))];
      const events = await this.recordEvents(tx, { kind: "worker-release", workers, released, at: p.now }, { history, wake: this.payloads(wake), checkTenant: this.tenantId });
      return { stale, left, released, events };
    });
  }

  async getWorker(id: string): Promise<WorkerRecord | undefined> {
    checkRegistryWorkerId(id);
    const row = (await this.db.query(`SELECT * FROM ${this.t.workers} WHERE tenant_id = $1 AND id = $2`, [this.tenantId, id])).rows[0];
    return row ? toWorker(row) : undefined;
  }

  async listWorkers(): Promise<WorkerRecord[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.workers} WHERE tenant_id = $1 ORDER BY id`, [this.tenantId])).rows.map(toWorker);
  }

  async findWorkers(filter: WorkerFilter): Promise<Page<WorkerRecord>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const after = filter.cursor ?? "";
    // By id; of one state through the index of (state, id), so a page reads only itself however
    // many workers of other states (old ones, that have left) come before it.
    const byId = async (what: string, n: number) =>
      (
        filter.state === undefined
          ? await this.db.query(`SELECT ${what} FROM ${this.t.workers} WHERE tenant_id = $1 AND id > $2 ORDER BY id LIMIT $3`, [this.tenantId, after, n])
          : await this.db.query(`SELECT ${what} FROM ${this.t.workers} WHERE tenant_id = $1 AND state = $2 AND id > $3 ORDER BY id LIMIT $4`, [this.tenantId, filter.state, after, n])
      ).rows;
    if (filter.label === undefined) {
      const rows = await byId("*", limit + 1);
      const items = rows.slice(0, limit).map(toWorker);
      return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
    }
    // A label is in no index: the page looks at the next WORKER_LABEL_SCAN workers at most (a
    // bounded read, however many lack the label), and keeps those that have it.
    const examined = (await byId("id", WORKER_LABEL_SCAN)).map((r) => String(r.id));
    if (examined.length === 0) return { items: [], nextCursor: null };
    const items = (
      await this.db.query(
        `SELECT * FROM ${this.t.workers}
          WHERE tenant_id = $1 AND id = ANY($2::text[]) AND labels::jsonb @> jsonb_build_array($3::text)
          ORDER BY id LIMIT $4`,
        [this.tenantId, examined, filter.label, limit + 1],
      )
    ).rows.map(toWorker);
    return labelScanPage(items, limit, examined);
  }

  async countWorkers(): Promise<Record<WorkerStatus, number>> {
    const counts = Object.fromEntries(WORKER_STATES.map((st) => [st, 0])) as Record<WorkerStatus, number>;
    // Active and draining through their index; stale and left through theirs, bounded. (The
    // order is the index's own: the planner then walks it and stops at the limit, instead of
    // scanning the table until it has found that many, reading the others on the way.)
    const row = (
      await this.db.query<{ n_active: number; n_draining: number; n_stale: number; n_left: number }>(
        `SELECT count(*) FILTER (WHERE state = 'active')::int AS n_active, count(*) FILTER (WHERE state = 'draining')::int AS n_draining,
                (SELECT count(*)::int FROM (SELECT 1 FROM ${this.t.workers} s WHERE s.tenant_id = $1 AND s.state = 'stale' ORDER BY s.state_changed_at LIMIT $2) c) AS n_stale,
                (SELECT count(*)::int FROM (SELECT 1 FROM ${this.t.workers} l WHERE l.tenant_id = $1 AND l.state = 'left' ORDER BY l.state_changed_at LIMIT $2) c) AS n_left
           FROM ${this.t.workers} WHERE tenant_id = $1 AND state IN ('active', 'draining')`,
        [this.tenantId, GONE_WORKERS_COUNTED],
      )
    ).rows[0]!;
    for (const state of WORKER_STATES) counts[state] = Number(row[`n_${state}`]);
    return counts;
  }

  async deleteOldWorkers(before: number, limit: number): Promise<string[]> {
    // One statement. The rows are picked (once: a locking CTE is run once, where a subquery in
    // USING could be run again for each row, and its LIMIT not hold) through the index of gone
    // workers and locked as they are, skipping those another transaction holds (a worker registering again: it stays); a
    // row changed since the statement began is checked again as committed (registered again:
    // no longer stale or left, so not picked).
    const rows = (
      await this.db.query<{ id: string }>(
        `WITH old AS (
           SELECT g.id FROM ${this.t.workers} g
            WHERE g.tenant_id = $1 AND g.state IN ('stale', 'left') AND g.state_changed_at < $2
              AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.state = 'active' AND j.worker_id = g.id)
            LIMIT $3
            FOR UPDATE SKIP LOCKED)
         DELETE FROM ${this.t.workers} w USING old
          WHERE w.tenant_id = $1 AND w.id = old.id AND w.state IN ('stale', 'left')
        RETURNING w.id`,
        [this.tenantId, before, sweepBatch(limit)],
      )
    ).rows;
    return rows.map((r) => r.id);
  }

  async countUnroutableJobs(limit: number): Promise<number> {
    const row = (
      await this.db.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM (SELECT id, required_labels FROM ${this.t.jobs} WHERE tenant_id = $1 AND state = 'waiting' AND required_labels IS NOT NULL ORDER BY id DESC LIMIT $2) c
          WHERE NOT EXISTS (SELECT 1 FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.state = 'active' AND c.required_labels::jsonb <@ w.labels::jsonb)`,
        [this.tenantId, Math.max(0, Math.min(limit, UNROUTABLE_SCAN))],
      )
    ).rows[0];
    return Number(row?.n ?? 0);
  }

  async listWorkerJobs(id: string): Promise<Job[]> {
    checkRegistryWorkerId(id);
    return (
      await this.db.query(`SELECT * FROM ${this.t.jobs} WHERE tenant_id = $1 AND state = 'active' AND worker_id = $2 ORDER BY id LIMIT $3`, [this.tenantId, id, MAX_PAGE])
    ).rows.map(toJob);
  }

  async listUnroutableJobs(page: { cursor?: string; limit?: number }): Promise<Page<Job>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    // The candidates, newest first and bounded, from the index of labelled waiting jobs only.
    const examined = (
      await this.db.query<{ id: string }>(
        `SELECT id FROM ${this.t.jobs} WHERE tenant_id = $1 AND state = 'waiting' AND required_labels IS NOT NULL AND id < $2 ORDER BY id DESC LIMIT $3`,
        [this.tenantId, page.cursor ?? AFTER_EVERY_ID, UNROUTABLE_SCAN],
      )
    ).rows.map((r) => r.id);
    if (examined.length === 0) return { items: [], nextCursor: null };
    // Those no active worker of the tenant can take: none has all their labels.
    const items = (
      await this.db.query(
        `SELECT j.* FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND j.id = ANY($2::text[]) AND j.state = 'waiting' AND j.required_labels IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM ${this.t.workers} w WHERE w.tenant_id = $1 AND w.state = 'active' AND j.required_labels::jsonb <@ w.labels::jsonb)
          ORDER BY j.id DESC LIMIT $3`,
        [this.tenantId, examined, limit],
      )
    ).rows.map(toJob);
    return unroutablePage(items, limit, examined);
  }

  // ---------------------------------------------------------------------------------------------
  // Leases and transitions

  async extendLease(id: string, leaseToken: string, leaseExpiresAt: number, now: number): Promise<boolean> {
    const res = await this.db.query(
      `UPDATE ${this.t.jobs} SET lease_expires_at = $1, updated_at = $2 WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5`,
      [leaseExpiresAt, now, id, leaseToken, this.tenantId],
    );
    return res.rowCount > 0;
  }

  async updateProgress(id: string, leaseToken: string, progress: number, now: number): Promise<boolean> {
    const res = await this.db.query(
      `UPDATE ${this.t.jobs} SET progress = $1, updated_at = $2 WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5`,
      [progress, now, id, leaseToken, this.tenantId],
    );
    return res.rowCount > 0;
  }

  async completeJob(id: string, leaseToken: string, result: Json | null, now: number, opts: TransitionOptions = {}): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'completed', result = $1, finished_at = $2, updated_at = $2, progress = 1,
                  lease_token = NULL, lease_expires_at = NULL, last_error = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *, ${this.queueConcurrencySql}, ${this.queueBreakerSql}`,
          [result === null || result === undefined ? null : JSON.stringify(result), now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", await this.settleDependents(tx, id, now), now);
      const breaker = row.queue_breaker ? await this.countForBreaker(tx, changed.job, "success", now, opts) : undefined;
      return this.withEvents(tx, changed, { kind: "complete", ...changed, at: now, breaker }, [{ jobId: id, type: "completed", data: null, at: now }], wakeInfo(row));
    });
  }

  async scheduleRetry(id: string, leaseToken: string, rawError: string, runAt: number, now: number, opts: TransitionOptions = {}): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          // A relative deadline counts from when the retry is due ($1).
          `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                  worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at ELSE $1::bigint + expire_after_ms END
            WHERE id = $4 AND state = 'active' AND lease_token = $5 AND tenant_id = $6 RETURNING *, ${this.queueConcurrencySql}, ${this.queueBreakerSql}`,
          [runAt, error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", []);
      const breaker = row.queue_breaker ? await this.countForBreaker(tx, changed.job, "failure", now, opts) : undefined;
      return this.withEvents(
        tx,
        changed,
        { kind: "retry-scheduled", job: changed.job, error, delayMs: runAt - now, at: now, breaker },
        [{ jobId: id, type: "retry_scheduled", data: { error, delayMs: runAt - now }, at: now }],
        wakeInfo(row),
      );
    });
  }

  async markDead(id: string, leaseToken: string, rawError: string, now: number, opts: MarkDeadOptions = {}): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'dead', last_error = $1, finished_at = $2, updated_at = $2,
                  lease_token = NULL, lease_expires_at = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *, ${this.queueConcurrencySql}, ${this.queueBreakerSql}`,
          [error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const job = toJob(row);
      const changed = await this.transitioned(tx, job, "active", await this.settleDependents(tx, id, now), now);
      const breaker = row.queue_breaker && !opts.unrecoverable ? await this.countForBreaker(tx, changed.job, "failure", now, opts) : undefined;
      return this.withEvents(
        tx,
        changed,
        { kind: "dead", ...changed, error, at: now, breaker },
        [{ jobId: id, type: "dead", data: { error, attempts: job.attempts }, at: now }],
        wakeInfo(row),
      );
    });
  }

  async expireLease(params: ExpireLeaseParams): Promise<TransitionResult | undefined> {
    const p = { ...params, error: errorText(params.error) };
    return this.db.transaction(async (tx) => {
      // Exactly the lease that was read: a heartbeat since then moved lease_expires_at, a new
      // claim changed lease_token, and finishing, failing or cancelling changed the state.
      const sameLease = "id = $4 AND state = 'active' AND lease_token IS NOT DISTINCT FROM $5::text AND lease_expires_at = $6 AND tenant_id = $7";
      const dead = p.retryAt === null;
      const row = (
        dead
          ? await tx.query(
              `UPDATE ${this.t.jobs} SET state = 'dead', last_error = $1, finished_at = $2, updated_at = $3,
                      lease_token = NULL, lease_expires_at = NULL
                WHERE ${sameLease} RETURNING *`,
              [p.error, p.now, p.now, p.id, p.leaseToken, p.leaseExpiresAt, this.tenantId],
            )
          : await tx.query(
              // A relative deadline counts from when the retry is due ($1).
              `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                      worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at ELSE $1::bigint + expire_after_ms END
                WHERE ${sameLease} RETURNING *`,
              [p.retryAt, p.error, p.now, p.id, p.leaseToken, p.leaseExpiresAt, this.tenantId],
            )
      ).rows[0];
      if (!row) return undefined;
      // A dead job settles its dependents, like any other way of dying (markDead).
      const changed = await this.transitioned(tx, toJob(row), "active", dead ? await this.settleDependents(tx, p.id, p.now) : [], dead ? p.now : undefined);
      return this.withEvents(tx, changed, { kind: "reaped", ...changed, error: p.error, delayMs: dead ? null : p.retryAt! - p.now, at: p.now }, [
        { jobId: p.id, type: "lease_expired", data: p.event, at: p.now },
      ]);
    });
  }

  async cancelJob(id: string, now: number): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      // Locked: the state read here is the state the update changes.
      const before = await this.lockedJob(tx, id);
      if (!before || !UNFINISHED_STATES.includes(before.state)) return undefined;
      return this.cancelLocked(tx, before, now);
    });
  }

  /**
   * Cancel an unfinished job locked and read in this transaction (cancelJob, and a bulk cancel):
   * its lease ends, its dependents' policies are applied, its events recorded.
   */
  private async cancelLocked(tx: Queryable, before: Job, now: number): Promise<TransitionResult> {
    const id = before.id;
    {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
            WHERE id = $2 AND tenant_id = $3 RETURNING *`,
          [now, id, this.tenantId],
        )
      ).rows[0]!;
      const changed = await this.transitioned(tx, toJob(row), before.state, await this.settleDependents(tx, id, now), now);
      // Its history row goes in with its events, in one statement.
      return this.withEvents(tx, changed, { kind: "cancel", ...changed, at: now }, [{ jobId: id, type: "cancelled", data: { previousState: before.state }, at: now }]);
    }
  }

  async addJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined> {
    return this.changeTags(id, { add: tags }, now, audit);
  }

  async removeJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined> {
    return this.changeTags(id, { remove: tags }, now, audit);
  }

  /**
   * addJobTags and removeJobTags: the job's row locked, its tags read, the change decided
   * (planTagChange) and written, with its audit entry and, in one last statement, its history
   * row and event. A concurrent change of the same job's tags waits for the lock and then reads
   * these tags, so none is lost. The tag indexes are on the column, so they change with the row.
   */
  private async changeTags(id: string, change: { add?: string[]; remove?: string[] }, now: number, audit: AuditInput | undefined): Promise<TagChangeResult | undefined> {
    planTagChange(id, [], change); // the tags given, checked before anything is read
    return this.db.transaction(async (tx) => {
      const before = await this.lockedJob(tx, id);
      if (!before) return undefined;
      const { tags, added, removed } = planTagChange(id, before.tags, change);
      if (added.length === 0 && removed.length === 0) return { job: before, added, removed, events: [] };
      // At most MAX_TAG_CHANGES_PER_JOB changes (history rows) per job; counting stops there. The
      // job's row is locked: two changes of it can't both see room for one.
      const changes = (
        await tx.query<{ n: number }>(
          `SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.events} e JOIN ${this.t.jobs} j ON j.id = e.job_id AND j.tenant_id = $2 WHERE e.job_id = $1 AND e.type = 'tags_changed' LIMIT $3) c`,
          [id, this.tenantId, MAX_TAG_CHANGES_PER_JOB],
        )
      ).rows[0]!.n;
      if (changes >= MAX_TAG_CHANGES_PER_JOB) throw tooManyTagChanges(id);
      const row = (await tx.query(`UPDATE ${this.t.jobs} SET tags = $1 WHERE id = $2 AND tenant_id = $3 RETURNING *`, [JSON.stringify(tags), id, this.tenantId])).rows[0]!;
      const job = toJob(row);
      if (audit) await this.writeAudit(tx, audit);
      const history = [{ jobId: id, type: "tags_changed", data: { added, removed }, at: now }];
      return { job, added, removed, events: await this.recordEvents(tx, { kind: "tags", job, added, removed, at: now }, { history, checkTenant: this.tenantId }) };
    });
  }

  async retryJob(id: string, now: number, given?: RetryDeadline, audit?: AuditInput): Promise<TransitionResult | undefined> {
    // A concurrent insert can take the job's unique key between the holder check and the update;
    // the update then fails on the unique index. Run it again: this time the check sees the
    // holder and refuses with the usual ConflictError.
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.db.transaction(async (tx) => {
          // The tenant's row before anything else, if it has a job quota (see quotaLock).
          const quotas = await this.quotaLock(tx, ["maxUnfinishedJobs"]);
          return this.retryInTx(tx, id, now, quotas, RETRYABLE_STATES, given, audit);
        });
      } catch (err) {
        // Refusals are RetryConflicts inside (a bulk retry counts them): callers see the plain ConflictError.
        if (!isKeyTaken(err) || attempt >= 3) throw asConflict(err);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Bulk actions (TenantStore.previewBulk, bulkCandidates, applyBulk; docs/tags.md)

  async previewBulk(action: BulkAction | null, filter: BulkFilter, opts: { cap: number; sample: number }): Promise<BulkPreview> {
    const f = checkJobFilter(filter);
    const { cap, sample } = checkPreview(opts);
    const states = action === null ? null : bulkStates(action, f.state);
    const ids = await this.matching(f, states, cap + 1, "id");
    return { count: Math.min(ids.length, cap), more: ids.length > cap, sample: sample > 0 ? (await this.matching(f, states, sample, "*")).map(toJob) : [] };
  }

  async bulkCandidates(action: BulkAction, filter: BulkFilter, cursor: string | undefined, limit: number): Promise<BulkCandidates> {
    const f = checkJobFilter({ ...filter, cursor });
    const n = checkBulkLimit(limit, "limit");
    const rows = await this.matching(f, bulkStates(action, f.state), n + 1, "*");
    return { jobs: rows.slice(0, n).map(toJob), more: rows.length > n };
  }

  /**
   * In one transaction. Every lock the batch can need is taken up front, in the order every
   * transaction takes its locks, before anything is changed: the tenant's row (a retry, with a job
   * quota: see quotaLock), then job rows in id order (lockBulkRows: which is parents before
   * children), then unique keys (a retry: in the order inserts take theirs), then flows (in flow
   * id order, as recordFlowOutcomes). A batch then takes no lock another transaction can hold
   * against it: two batches, or a batch and a single action, wait for each other but never in a
   * cycle (bulk-lock-order.test.ts; they deadlocked when each job's locks were taken as it was
   * decided). Each candidate is then decided on its row as swept (locked, so only this batch can
   * change it), read again only if an earlier one of the batch changed it (as its dependent).
   */
  async applyBulk(p: ApplyBulkParams): Promise<BulkApplyResult> {
    const f = checkJobFilter(p.filter);
    const cap = checkBulkLimit(p.cap, "cap");
    // Timed from here: lock waits, and a transaction run again after a deadlock, count (conveyor_bulk_apply_seconds).
    const started = performance.now();
    try {
      return await this.applyBulkTx(p, f, cap, started);
    } catch (err) {
      // Rolled back, its samples with it: the failure is counted on its own, if it can be.
      await this.db.transaction((tx) => this.log.addMetricSamples(tx, bulkMetrics(this.tenantId, p.action, undefined, started))).catch(() => undefined);
      throw err;
    }
  }

  private applyBulkTx(p: ApplyBulkParams, f: CheckedJobFilter, cap: number, started: number): Promise<BulkApplyResult> {
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, p.action === "retry" ? ["maxUnfinishedJobs"] : []);
      const ids = [...new Set(p.candidates.map((c) => c.id))].sort();
      const swept = await this.lockBulkRows(tx, p.action, ids);
      if (p.action === "retry") {
        const keys = swept.filter((j) => j.uniqueKey !== null && FAILED_STATES.includes(j.state)).map((j) => [j.queue, j.uniqueKey!] as const);
        for (const [queue, key] of [...new Map(keys.map((k) => [JSON.stringify(k), k])).values()].sort((x, y) => (JSON.stringify(x) < JSON.stringify(y) ? -1 : 1))) {
          await this.lockKey(tx, queue, key);
        }
      }
      for (const flowId of [...new Set(swept.map((j) => j.flowId).filter((x): x is string => x !== null))].sort()) await this.lockFlow(tx, flowId);
      const out = { changed: 0, dependents: 0, skipped: noSkips(), processed: 0, stoppedBy: null as BulkApplyResult["stoppedBy"], events: [] as RecordedEvent[] };
      // Deleting a job made within the window would make room under an enqueue rate quota.
      const rateWindow = p.action === "delete" && quotas.maxEnqueuePerMinute !== null;
      // The rows as they are now, locked: only this batch can change them until it commits.
      const current = new Map(swept.map((j) => [j.id, j]));
      /** Jobs this batch changed (candidates and their dependents): read again before they are decided. */
      const changedHere = new Set<string>();
      for (const matched of p.candidates) {
        if (out.changed + out.dependents >= cap) {
          out.stoppedBy = "cap";
          break;
        }
        const job = changedHere.has(matched.id) ? await this.lockedJob(tx, matched.id) : current.get(matched.id);
        if (!job || !unchangedSince(matched, job) || !matchesFilter(job, f) || !BULK_ACTION_STATES[p.action].includes(job.state)) {
          out.skipped.changed++;
          out.processed++;
          continue;
        }
        // A retry can fail on its own (a refusal, the quota): under a savepoint, it is undone
        // alone. A cancel or a delete can't: anything that fails it fails the whole batch.
        const part = p.action === "retry";
        if (part) await beginPart(tx);
        try {
          const res = await this.bulkOne(tx, p.action, job, quotas, p.now, rateWindow);
          if (part) await endPart(tx);
          if ("skip" in res) out.skipped[res.skip]++;
          else {
            out.changed++;
            out.dependents += res.dependents.length;
            out.events.push(...res.events);
            changedHere.add(job.id);
            for (const d of res.dependents) changedHere.add(d.job.id);
          }
          out.processed++;
        } catch (err) {
          if (!part) throw err;
          await undoPart(tx);
          // A key taken by an insert between the holder check and the update: refused, as retryJob's next attempt would.
          const keyTaken = sqlState(err) === "23505" && (err as { constraint?: string }).constraint === UNIQUE_INDEX;
          if (err instanceof RetryConflict || keyTaken) {
            out.skipped[keyTaken ? "unique_key" : (err as RetryConflict).reason]++;
            out.processed++;
          } else if (err instanceof QuotaExceededError) {
            // Undone; the next retries would go past it too. Left for a later call.
            out.stoppedBy = "quota";
            break;
          } else throw err;
        }
      }
      const more = out.processed < p.candidates.length || p.moreMatched;
      await this.writeAudit(tx, bulkAudit(p.audit, out, more));
      // Its metrics commit with it: a batch is counted once, when it is done. Their rows are the
      // last locks it takes (in key order, addMetricSamples), so they can't close a cycle.
      await this.log.addMetricSamples(tx, bulkMetrics(this.tenantId, p.action, { ...out, more }, started));
      return { ...out, more };
    });
  }

  /**
   * Lock, in one statement and in id order, every job row a bulk batch may lock, and return them:
   * - cancel: the candidates, and every job its cascade may lock (settleDependents locks each
   *   child of a job it cancels, and goes on through the blocked ones it cancels);
   * - retry: the candidates, the dependents it may bring back (cancelled because of one,
   *   transitively: reviveDependents), and the candidates' dependencies (retryOne's parents);
   * - delete: the candidates.
   * Jobs the cascade won't touch may be among them (a blocked child that is released, say): more
   * locked than needed, never less. No job can join a cascade meanwhile: a dependent is added, or
   * brought back, only under a lock on its dependency, which this holds.
   */
  private async lockBulkRows(tx: Queryable, action: BulkAction, ids: string[]): Promise<Job[]> {
    if (ids.length === 0) return [];
    if (action === "cancel") {
      return (
        await tx.query(
          `WITH RECURSIVE down(id, spreads) AS (
             SELECT id, true FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2
             UNION
             SELECT c.id, c.state = 'blocked' FROM down JOIN ${this.t.deps} d ON d.parent_id = down.id AND d.tenant_id = $2
               JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = $2
              WHERE down.spreads)
           SELECT j.* FROM ${this.t.jobs} j WHERE j.tenant_id = $2 AND j.id IN (SELECT id FROM down) ORDER BY j.id FOR UPDATE OF j`,
          [ids, this.tenantId],
        )
      ).rows.map(toJob);
    }
    if (action === "retry") {
      return (
        await tx.query(
          `WITH RECURSIVE down(id) AS (
             SELECT id FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2
             UNION
             SELECT c.id FROM down JOIN ${this.t.jobs} c ON c.terminated_by = down.id AND c.tenant_id = $2 AND c.state = 'cancelled')
           SELECT j.* FROM ${this.t.jobs} j
            WHERE j.tenant_id = $2
              AND (j.id IN (SELECT id FROM down) OR j.id IN (SELECT d.parent_id FROM ${this.t.deps} d WHERE d.child_id = ANY($1::text[]) AND d.tenant_id = $2))
            ORDER BY j.id FOR UPDATE OF j`,
          [ids, this.tenantId],
        )
      ).rows.map(toJob);
    }
    return (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2 ORDER BY id FOR UPDATE`, [ids, this.tenantId])).rows.map(toJob);
  }

  /** One job of a bulk action, locked and unchanged since matched, in the call's transaction (a retry under a savepoint). */
  private async bulkOne(
    tx: Queryable,
    action: BulkAction,
    job: Job,
    quotas: TenantQuotas,
    now: number,
    rateWindow: boolean,
  ): Promise<{ skip: BulkSkipReason } | { dependents: JobTransition[]; events: RecordedEvent[] }> {
    switch (action) {
      case "cancel":
        return this.cancelLocked(tx, job, now);
      case "retry":
        // As a single retry (its parents and the job are locked already: this takes no new lock). Refusals are
        // RetryConflicts, which the call counts; going past the job quota throws, and the savepoint undoes it.
        return (await this.retryInTx(tx, job.id, now, quotas, BULK_ACTION_STATES.retry)) ?? { skip: "changed" };
      case "delete": {
        if (rateWindow && job.createdAt > now - ENQUEUE_RATE_WINDOW_MS) return { skip: "rate_window" };
        // As retention: a job an unfinished job depends on is kept for it (the job is locked, so
        // no other reason leaves it). A dependent being inserted or revived locks its
        // dependencies first, so it waits for this lock. Its history and its own edges go with it
        // (ON DELETE CASCADE); edges to it stay, as after retention.
        const deleted = (
          await tx.query(
            `DELETE FROM ${this.t.jobs} j WHERE j.id = $1 AND j.tenant_id = $2
                AND NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
                                 WHERE d.parent_id = j.id AND d.tenant_id = $2 AND c.state IN (${UNFINISHED_SQL}))
             RETURNING j.id`,
            [job.id, this.tenantId],
          )
        ).rowCount;
        return deleted === 1 ? { dependents: [], events: [] } : { skip: "dependents" };
      }
    }
  }

  /**
   * retryJob's transition, inside the caller's transaction, after its quotaLock: a job in one of
   * `from` only (else undefined).
   */
  private async retryInTx(tx: Queryable, id: string, now: number, quotas: TenantQuotas, from: JobState[], given?: RetryDeadline, audit?: AuditInput): Promise<TransitionResult | undefined> {
    const changed = await this.retryOne(tx, id, now, from, given);
    if (!changed) return undefined;
    // A retried job (and the dependents it revives) is unfinished again: it counts.
    await this.enforce(tx, quotas, ["maxUnfinishedJobs"], now);
    if (audit) await this.writeAudit(tx, retryAudit(audit, changed.before, changed.job));
    return this.withEvents(tx, changed, { kind: "retry", ...changed, at: now });
  }

  /**
   * retryJob's change, in the caller's transaction (retryJob's, or retryBatch's for each job):
   * undefined if the job isn't in one of `from` (default: dead, cancelled or expired); a ConflictError if
   * it can't come back (or, refused with nothing changed, if an absolute deadline has passed).
   */
  private async retryOne(tx: Queryable, id: string, now: number, from: JobState[] = RETRYABLE_STATES, given?: RetryDeadline): Promise<(Changed & { before: Job }) | undefined> {
    // Parents first, then the job: the lock order of every transaction (a completing
    // dependency updates itself, then locks its dependents). Locking the job first and its
    // dependencies second deadlocked against a dependency completing at the same moment.
    // Locked FOR SHARE, like an insert's: a dependency finishing at the same time is either
    // seen finished here or waits, and then settles this job (blocked again) itself. (The
    // edges never change, so reading them before locking the job is safe.)
    const parents = await this.parentRows(tx, id, true);
    const before = await this.lockedJob(tx, id);
    if (!before || !from.includes(before.state)) return undefined;
    // Its deadline when it comes back (refused, changing nothing, if an absolute one has passed).
    const deadline = retryDeadline(before, given, now);
    // A job never runs without a dependency it was created with.
    const missing = parents.filter((p) => p.state === null).map((p) => p.id);
    if (missing.length > 0) throw new RetryConflict("dependency", retryMissingDependencies(id, missing));
    const failed = parents.find((p) => p.onFailure === "fail" && FAILED_STATES.includes(p.state!));
    if (failed) throw new RetryConflict("dependency", retryFailedDependency(failed));
    // Coming back would make it unfinished again: not while another unfinished job has its key.
    if (before.uniqueKey !== null) await this.lockKey(tx, before.queue, before.uniqueKey);
    const holder = before.uniqueKey === null ? undefined : await this.holderOfKey(tx, before.queue, before.uniqueKey);
    if (holder) throw new RetryConflict("unique_key", retryKeyHeld(id, holder.id, before.uniqueKey!));
    const state: JobState = parents.some((p) => UNFINISHED_STATES.includes(p.state!)) ? "blocked" : "waiting";
    const row = (
      await tx.query(
        `UPDATE ${this.t.jobs} SET state = $1, run_at = $2, updated_at = $2, finished_at = NULL, worker_id = NULL,
                lease_token = NULL, lease_expires_at = NULL, attempts = 0, terminated_by = NULL,
                expire_after_ms = $5, expires_at = $6
          WHERE id = $3 AND tenant_id = $4 RETURNING *`,
        // Relative: a deadline from now if waiting; blocked: none until it is released.
        [state, now, id, this.tenantId, deadline.expireAfterMs, retriedExpiresAt(deadline, state, now)],
      )
    ).rows[0]!;
    await this.insertEvent(tx, id, "retried", { previousState: before.state, state }, now);
    return { ...(await this.transitioned(tx, toJob(row), before.state, await this.reviveDependents(tx, id, now))), before };
  }

  /** Hand the job back untouched: it keeps its place, and the claim's attempt is returned. */
  async releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      // The worker it is taken from, read in the same statement (the update clears it).
      const row = (
        await tx.query<Row & { released_by: string | null }>(
          `WITH old AS (SELECT id, worker_id FROM ${this.t.jobs} WHERE id = $2 AND state = 'active' AND lease_token = $3 AND tenant_id = $4 FOR UPDATE)
           UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1, worker_id = NULL, lease_token = NULL,
                  lease_expires_at = NULL, attempts = GREATEST(j.attempts - 1, 0),
                  expires_at = CASE WHEN j.expire_after_ms IS NULL THEN j.expires_at ELSE $1::bigint + j.expire_after_ms END,
                  -- Priority aging: the time it was leased doesn't count as waiting (SqliteStore.releaseLease).
                  run_at = CASE WHEN j.started_at IS NOT NULL
                                 AND (SELECT q.aging_ms FROM ${this.t.queues} q WHERE q.tenant_id = j.tenant_id AND q.name = j.queue) > 0
                                THEN j.run_at + greatest(0, $1 - j.started_at) ELSE j.run_at END
             FROM old WHERE j.id = old.id AND j.state = 'active' AND j.lease_token = $3 AND j.tenant_id = $4
           RETURNING j.*, old.worker_id AS released_by`,
          [now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", []);
      return this.withEvents(tx, changed, { kind: "release", job: changed.job, workerId: row.released_by, at: now }, [{ jobId: id, type: "released", data: null, at: now }]);
    });
  }

  async countOverdue(now: number): Promise<Record<string, number>> {
    const rows = (
      await this.db.query<{ queue: string; n: number }>(
        `SELECT queue, count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 AND state IN (${EXPIRABLE_SQL}) AND expires_at <= $2 GROUP BY queue ORDER BY queue`,
        [this.tenantId, now],
      )
    ).rows;
    return Object.fromEntries(rows.map((r) => [r.queue, Number(r.n)]));
  }

  async expireOverdue(now: number, limit: number): Promise<ExpireResult> {
    return this.db.transaction(async (tx) => {
      const { wake, ...changed } = await this.expireDue(tx, now, limit);
      return { ...changed, events: await this.recordEvents(tx, { kind: "expire", ...changed, at: now }, { wake }) };
    });
  }

  /**
   * Whether this tenant is active and has a job the expiry sweep would take at `now` (one lookup
   * in idx_jobs_expiring). For the sweep across tenants, in its transaction.
   */
  async hasOverdue(tx: Queryable, now: number): Promise<boolean> {
    const row = (
      await tx.query<{ due: boolean }>(
        `SELECT EXISTS (SELECT 1 FROM ${this.t.jobs} j
                         WHERE j.tenant_id = $1 AND j.state IN (${EXPIRABLE_SQL}) AND j.expires_at <= $2
                           AND EXISTS (SELECT 1 FROM ${this.t.tenants} t WHERE t.id = j.tenant_id AND t.status = 'active')) AS due`,
        [this.tenantId, now],
      )
    ).rows[0];
    return row?.due === true;
  }

  /**
   * The expiry's work in this tenant, in the caller's transaction (expireOverdue, or the sweep
   * across tenants): up to `limit` waiting or delayed jobs whose deadline is at or before `now`,
   * earliest first, through idx_jobs_expiring (the states are written as in its WHERE, and
   * `expires_at <= $2` implies its `expires_at IS NOT NULL`, so the planner uses it). They are
   * picked and locked with SKIP LOCKED: a job another transaction holds (a claim, a cancel, a
   * promoter) is left to it, and the claim's own deadline check decides. Then they are updated by
   * id, with the condition checked again. Then the history entries (one statement), the dependents
   * settled (an expired dependency failed), the verdicts that decides, and the wake-ups of queues
   * that dependents became waiting in. Nothing, if the tenant is not active (the pick checks it:
   * the sweep read the registry before it began).
   */
  async expireDue(tx: Queryable, now: number, limit: number): Promise<Omit<ExpireResult, "events"> & { wake: string[] }> {
    // Picked and locked first, then updated by their ids (the primary key): one statement with the
    // pick in a CTE joined to the update let the planner hash-join it against a scan of every job,
    // so a sweep's reads grew with the table instead of staying at `limit` (expiry-bounds.test.ts).
    const picked = (
      await tx.query<{ id: string; state: JobState }>(
        `SELECT j.id, j.state FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND j.state IN (${EXPIRABLE_SQL}) AND j.expires_at <= $2
            AND EXISTS (SELECT 1 FROM ${this.t.tenants} t WHERE t.id = j.tenant_id AND t.status = 'active')
          ORDER BY j.expires_at, j.id LIMIT $3
          FOR UPDATE OF j SKIP LOCKED`,
        [this.tenantId, now, limit],
      )
    ).rows;
    if (picked.length === 0) return { jobs: [], dependents: [], flowOutcomes: [], wake: [] };
    const previous = new Map(picked.map((r) => [r.id, r.state]));
    // The rows are locked: the condition is checked again all the same.
    const rows = (
      await tx.query(
        `UPDATE ${this.t.jobs} SET state = 'expired', finished_at = $2, updated_at = $2
          WHERE id = ANY($3::text[]) AND tenant_id = $1 AND state IN (${EXPIRABLE_SQL}) AND expires_at <= $2
          RETURNING *`,
        [this.tenantId, now, picked.map((r) => r.id)],
      )
    ).rows.map((r) => Object.assign(r, { previous_state: previous.get(String(r.id))! }));
    const jobs: JobTransition[] = rows
      .map((r) => ({ job: toJob(r), from: r.previous_state, cause: null }))
      .sort((a, b) => a.job.expiresAt! - b.job.expiresAt! || (a.job.id < b.job.id ? -1 : 1));
    await this.insertHistory(
      tx,
      jobs.map((t) => ({ jobId: t.job.id, type: "expired", data: { previousState: t.from, expiresAt: t.job.expiresAt }, at: now })),
    );
    const dependents: JobTransition[] = [];
    for (const t of jobs) dependents.push(...(await this.settleDependents(tx, t.job.id, now)));
    const flowOutcomes = await this.recordFlowOutcomes(tx, [...jobs, ...dependents].map((t) => t.job), now);
    const wake = this.payloads(await this.queuesToWake(tx, dependents.map((t) => t.job)));
    return { jobs, dependents, flowOutcomes, wake };
  }

  private async lockedJob(tx: Queryable, id: string): Promise<Job | undefined> {
    const row = (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, [id, this.tenantId])).rows[0];
    return row ? toJob(row) : undefined;
  }

  /**
   * Bring back, as blocked, the dependents that were cancelled because `id` failed, and theirs,
   * transitively (see SqliteStore.reviveDependents). Each is locked first, and then settled.
   */
  private async reviveDependents(tx: Queryable, id: string, now: number): Promise<JobTransition[]> {
    const out: JobTransition[] = [];
    const queue = [id];
    for (let i = 0; i < queue.length; i++) {
      const parentId = queue[i]!;
      const rows = (
        await tx.query(`SELECT * FROM ${this.t.jobs} WHERE terminated_by = $1 AND state = 'cancelled' AND tenant_id = $2 ORDER BY id FOR UPDATE`, [parentId, this.tenantId])
      ).rows;
      for (const child of rows.map(toJob)) {
        // Its unique key was taken while it was cancelled: it stays cancelled, and so do the
        // jobs cancelled because of it. (A key taken after this check fails the update on the
        // unique index; retryJob then runs again and this check sees the holder.)
        if (child.uniqueKey !== null) await this.lockKey(tx, child.queue, child.uniqueKey);
        if (child.uniqueKey !== null && (await this.holderOfKey(tx, child.queue, child.uniqueKey))) continue;
        const row = (
          await tx.query(
            // Blocked again: no relative deadline until it is released.
            `UPDATE ${this.t.jobs} SET state = 'blocked', updated_at = $1, finished_at = NULL, terminated_by = NULL, last_error = NULL, attempts = 0,
                    expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at END
              WHERE id = $2 AND state = 'cancelled' AND tenant_id = $3 RETURNING *`,
            [now, child.id, this.tenantId],
          )
        ).rows[0]!;
        await this.insertEvent(tx, child.id, "retried", { previousState: "cancelled", state: "blocked", dependencyId: parentId }, now);
        out.push({ job: toJob(row), from: "cancelled", cause: parentId });
        const settled = await this.settleChild(tx, child.id, now, null);
        if (settled) out.push(settled);
        else queue.push(child.id);
      }
    }
    return out;
  }

  /**
   * A job's dependencies with their current states (null for one that was deleted), by parent id.
   * With `lock`, the existing ones are locked FOR SHARE, in id order.
   */
  private async parentRows(tx: Queryable, childId: string, lock = false): Promise<ParentState[]> {
    if (!lock) {
      return (
        await tx.query(
          `SELECT d.parent_id, d.on_failure, p.state, p.last_error FROM ${this.t.deps} d
             LEFT JOIN ${this.t.jobs} p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
            WHERE d.child_id = $1 AND d.tenant_id = $2 ORDER BY d.parent_id`,
          [childId, this.tenantId],
        )
      ).rows.map(toParentState);
    }
    const edges = (
      await tx.query<{ parent_id: string; on_failure: FailurePolicy }>(`SELECT parent_id, on_failure FROM ${this.t.deps} WHERE child_id = $1 AND tenant_id = $2 ORDER BY parent_id`, [
        childId,
        this.tenantId,
      ])
    ).rows;
    if (edges.length === 0) return [];
    const states = new Map(
      (
        await tx.query<{ id: string; state: JobState; last_error: string | null }>(
          `SELECT id, state, last_error FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2 ORDER BY id FOR SHARE`,
          [edges.map((e) => e.parent_id), this.tenantId],
        )
      ).rows.map((r) => [r.id, r]),
    );
    return edges.map((e) => {
      const p = states.get(e.parent_id);
      return { id: e.parent_id, onFailure: e.on_failure, state: p?.state ?? null, lastError: p?.last_error ?? null };
    });
  }

  /**
   * The child check (see SqliteStore.settleChild), for one blocked job. The job is locked FOR
   * UPDATE before its parents are read, in a statement of its own: another transaction settling
   * it (a second parent finishing) waits here until this one commits, and then reads the parents
   * this one changed.
   */
  private async settleChild(tx: Queryable, childId: string, now: number, cause: string | null): Promise<JobTransition | undefined> {
    const locked = (
      await tx.query<{ state: JobState; run_at: number; updated_at: number }>(`SELECT state, run_at, updated_at FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, [
        childId,
        this.tenantId,
      ])
    ).rows[0];
    if (locked?.state !== "blocked") return undefined;
    const decision = decideChild(await this.parentRows(tx, childId));
    if (decision.action === "stay") return undefined;
    if (decision.action === "cancel") {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, terminated_by = $2, last_error = $3
            WHERE id = $4 AND tenant_id = $5 RETURNING *`,
          [now, decision.dependency.id, decision.error, childId, this.tenantId],
        )
      ).rows[0]!;
      await this.insertEvent(tx, childId, "cancelled", decision.event, now);
      return { job: toJob(row), from: "blocked", cause: decision.dependency.id };
    }
    // Nothing updates a blocked job, so updated_at is when it became blocked.
    const blockedSince = locked.updated_at;
    const release = decideRelease(locked.run_at, blockedSince, now);
    const row = (
      // Runnable from now (its last dependency settled), or from its run time if later ($2): a
      // relative deadline counts from then, set in this statement.
      await tx.query(`UPDATE ${this.t.jobs} SET state = $1, run_at = $2, updated_at = $3, expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at ELSE $2::bigint + expire_after_ms END WHERE id = $4 AND tenant_id = $5 RETURNING *`, [
        release.state,
        release.runAt,
        now,
        childId,
        this.tenantId,
      ])
    ).rows[0]!;
    await this.insertEvent(tx, childId, "unblocked", { state: release.state }, now);
    return { job: toJob(row), from: "blocked", cause, blockedMs: Math.max(0, now - blockedSince) };
  }

  /**
   * The reconcile sweep's work in this tenant (PostgresStore.reconcileBlocked), in the sweep's
   * transaction: settle these blocked jobs (each locked and checked again by settleChild: the
   * sweep's read is only a candidate list), the dependents of those cancelled, wake their queues
   * and record the verdicts that decides.
   */
  async settleBlocked(tx: Queryable, ids: string[], now: number): Promise<Omit<ReconcileResult, "events">> {
    const out: JobTransition[] = [];
    for (const id of ids) {
      const t = await this.settleChild(tx, id, now, null);
      if (!t) continue; // already settled by an earlier job's cascade in this batch, or by someone else
      out.push(t);
      if (t.job.state === "cancelled") out.push(...(await this.settleDependents(tx, t.job.id, now)));
    }
    await this.wake(tx, await this.queuesToWake(tx, out.map((t) => t.job)));
    return { jobs: out, flowOutcomes: await this.recordFlowOutcomes(tx, out.map((t) => t.job), now) };
  }

  /**
   * Settle every dependent of `parentId` after it finished, children in id order; dependents
   * that get cancelled settle theirs in turn. In the transaction that finished `parentId`, after
   * its update.
   */
  private async settleDependents(tx: Queryable, parentId: string, now: number): Promise<JobTransition[]> {
    const out: JobTransition[] = [];
    const queue = [parentId];
    for (let i = 0; i < queue.length; i++) {
      const parent = queue[i]!;
      const children = (
        await tx.query<{ child_id: string }>(`SELECT child_id FROM ${this.t.deps} WHERE parent_id = $1 AND tenant_id = $2 ORDER BY child_id`, [parent, this.tenantId])
      ).rows;
      for (const { child_id } of children) {
        const t = await this.settleChild(tx, child_id, now, parent);
        if (!t) continue;
        out.push(t);
        if (t.job.state === "cancelled") queue.push(t.job.id);
      }
    }
    return out;
  }

  /**
   * The result of a transition. With `now`, the transition finished jobs (this one or
   * dependents): record the verdicts of the flows they belong to, if that decides any.
   */
  private async transitioned(tx: Queryable, job: Job, from: JobState, dependents: JobTransition[], now?: number): Promise<Changed> {
    const flowOutcomes = now === undefined ? [] : await this.recordFlowOutcomes(tx, [job, ...dependents.map((t) => t.job)], now);
    return { job, from, dependents, flowOutcomes };
  }

  /**
   * Decide and record the verdict of each flow these jobs belong to, where there is one to
   * record. The flows are locked first, in flow id order; they are then decided in the order the
   * jobs name them.
   */
  private async recordFlowOutcomes(tx: Queryable, jobs: Job[], now: number): Promise<FlowOutcome[]> {
    // A job's flow is set when it is inserted and never changes: the rows in hand have it (and
    // they are this tenant's: they were read or written through this view).
    const flows = [...new Set(jobs.map((j) => j.flowId).filter((f): f is string => f !== null))];
    for (const flowId of [...flows].sort()) await this.lockFlow(tx, flowId);
    const out: FlowOutcome[] = [];
    for (const flowId of flows) {
      const outcome = await this.decideFlowOutcome(tx, flowId, now);
      if (outcome) out.push(outcome);
    }
    return out;
  }

  /**
   * A flow's advisory lock, until the transaction ends. Taken after the transaction changed its
   * jobs and before it reads the flow's states: of two transactions finishing a flow's last two
   * jobs at once, the second to get the lock sees both finished.
   */
  private async lockFlow(tx: Queryable, flowId: string): Promise<void> {
    // chr(1) separates the parts (see lockKey).
    await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:flow'), hashtext($1 || chr(1) || $2 || chr(1) || $3))", [this.schema, this.tenantId, flowId]);
  }

  /** flow.failed as soon as a job is dead or cancelled, flow.completed once all completed (decideFlowVerdict). */
  private async decideFlowOutcome(tx: Queryable, flowId: string, now: number): Promise<FlowOutcome | undefined> {
    if ((await tx.query(`SELECT 1 FROM ${this.t.flowEvents} WHERE flow_id = $1 AND tenant_id = $2`, [flowId, this.tenantId])).rows.length > 0) return undefined;
    const r = (
      await tx.query<{ dead_id: string | null; cancelled_id: string | null; not_completed: number }>(
        `SELECT min(CASE WHEN state = 'dead' THEN id END) AS dead_id,
                min(CASE WHEN state IN ('cancelled', 'expired') THEN id END) AS cancelled_id,
                count(*) FILTER (WHERE state <> 'completed') AS not_completed
           FROM ${this.t.jobs} WHERE flow_id = $1 AND tenant_id = $2`,
        [flowId, this.tenantId],
      )
    ).rows[0]!;
    const verdict = decideFlowVerdict({ deadId: r.dead_id, cancelledId: r.cancelled_id, notCompleted: r.not_completed });
    return verdict && this.insertFlowOutcome(tx, flowId, verdict.event, verdict.reason, verdict.jobId, now);
  }

  /** Record a verdict unless the flow has one (the primary key makes sure of it). */
  private async insertFlowOutcome(
    tx: Queryable,
    flowId: string,
    event: FlowOutcome["event"],
    reason: FlowOutcome["reason"],
    jobId: string | null,
    now: number,
  ): Promise<FlowOutcome | undefined> {
    const res = await tx.query(
      `INSERT INTO ${this.t.flowEvents} (flow_id, event, reason, job_id, at, tenant_id) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (flow_id) DO NOTHING`,
      [flowId, event, reason, jobId, now, this.tenantId],
    );
    return res.rowCount === 0 ? undefined : { tenantId: this.tenantId, flowId, event, reason, jobId, at: now, dispatchedAt: null };
  }

  // ---------------------------------------------------------------------------------------------
  // Job history

  async appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void> {
    await this.insertEvent(this.db, jobId, type, data, at);
  }

  /**
   * A history entry for one of this tenant's jobs. job_events has no tenant column: the entry is
   * written only if the job is this tenant's (INSERT ... SELECT from the job's row), so no path
   * can attach history to another tenant's job. Throws if the job isn't found.
   */
  private async insertEvent(q: Queryable, jobId: string, type: string, data: Json | null, at: number): Promise<void> {
    const res = await q.query(`INSERT INTO ${this.t.events} (job_id, type, data, at) SELECT id, $2::text, $3::text, $4::bigint FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $5`, [
      jobId,
      type,
      data === null ? null : JSON.stringify(data),
      at,
      this.tenantId,
    ]);
    if (res.rowCount !== 1) throw new Error(`job ${jobId} not found`);
  }

  async listJobEvents(jobId: string): Promise<JobEvent[]> {
    return (
      await this.db.query(`SELECT e.* FROM ${this.t.events} e JOIN ${this.t.jobs} j ON j.id = e.job_id WHERE e.job_id = $1 AND j.tenant_id = $2 ORDER BY e.id`, [
        jobId,
        this.tenantId,
      ])
    ).rows.map(toJobEvent);
  }

  // ---------------------------------------------------------------------------------------------
  // Job logs (docs/job-logs.md). Every statement reaches the log through the job's row, under the
  // tenant condition: a job of another tenant is not found, and nothing is written for it.

  /**
   * Three statements, whatever the number of lines (at most JOB_LOG_MAX_BATCH): lock the job,
   * find or start the attempt and lock the tenant's usage row, store the lines. Locks are taken in
   * that order (the job, then the tenant's counter), by every append.
   */
  async appendJobLogs(jobId: string, leaseToken: string, lines: JobLogInput[], caps: JobLogCaps, droppedBefore = 0): Promise<JobLogAppendResult | undefined> {
    const input = checkJobLogAppend(lines, caps, droppedBefore);
    const key = leaseKey(leaseToken);
    return this.db.transaction(async (tx) => {
      // The job's row, locked while it still holds this lease. A completion, failure, reap, cancel
      // or delete that committed first makes this find nothing (PostgreSQL re-checks the WHERE on
      // the row it waited for); one that comes later waits until this append has committed. So
      // does every other append to the job: their seqs and the attempt's and job's counters are
      // never read by two at once.
      const held = await tx.query(`SELECT 1 AS held FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2 AND state = 'active' AND lease_token = $3 FOR NO KEY UPDATE`, [
        jobId,
        this.tenantId,
        leaseToken,
      ]);
      if (held.rows.length === 0) return undefined;
      // A new statement, so it sees what appends that held the lock before this one committed.
      // The attempt of this lease (started if this is its first append: see SqliteStore), and the
      // tenant's usage row, created if need be and locked (a no-op update): the tenant cap's
      // counter, which appends to the tenant's other jobs also change, is read by one at a time.
      const attempt = Number(
        (
          await tx.query<{ attempt: number }>(
            `WITH latest AS (
               SELECT a.attempt, a.lease_key FROM ${this.t.logAttempts} a WHERE a.job_id = $1 ORDER BY a.attempt DESC LIMIT 1
             ), created AS (
               INSERT INTO ${this.t.logAttempts} (job_id, attempt, job_attempt, started_at, lease_key, tenant_id)
               SELECT j.id, GREATEST(j.attempts, COALESCE((SELECT attempt FROM latest), 0) + 1), j.attempts, j.started_at, $3, j.tenant_id
                 FROM ${this.t.jobs} j WHERE j.id = $1 AND j.tenant_id = $2 AND NOT EXISTS (SELECT 1 FROM latest WHERE lease_key = $3)
               RETURNING attempt
             ), usage AS (
               INSERT INTO ${this.t.logUsage} AS u (tenant_id, bytes)
               SELECT j.tenant_id, 0 FROM ${this.t.jobs} j WHERE j.id = $1 AND j.tenant_id = $2
               ON CONFLICT (tenant_id) DO UPDATE SET bytes = u.bytes
             )
             SELECT attempt FROM created UNION ALL SELECT attempt FROM latest WHERE lease_key = $3`,
            [jobId, this.tenantId, key],
          )
        ).rows[0]!.attempt,
      );
      // The lines, in one statement that decides each line against the caps: it starts from the
      // counters (the attempt's, the sum of the job's unpruned attempts', the tenant's usage, and
      // the lines the job's attempts have stored, which numbers the next one) and walks the
      // lines in order, adding each one that fits, so a line is checked against everything before
      // it. The triggers add the stored lines to the counters once the statement is done; the
      // dropped ones are counted here, with those the caller dropped itself ($13).
      const stored = (
        await tx.query(
          `WITH RECURSIVE start AS (
             SELECT j.id AS job_id, a.attempt, a.bytes AS attempt_bytes,
                    (SELECT sum(t.bytes) FROM ${this.t.logAttempts} t WHERE t.job_id = j.id AND t.pruned_at IS NULL)::bigint AS job_bytes,
                    u.bytes AS tenant_bytes,
                    (SELECT sum(t.lines) FROM ${this.t.logAttempts} t WHERE t.job_id = j.id)::bigint AS seq
               FROM ${this.t.jobs} j
               JOIN ${this.t.logAttempts} a ON a.job_id = j.id AND a.attempt = $3
               JOIN ${this.t.logUsage} u ON u.tenant_id = j.tenant_id
              WHERE j.id = $1 AND j.tenant_id = $2
           ), caps AS (
             -- The tenant's own caps where it has them, the server's ($9-$12) otherwise.
             SELECT COALESCE(tc.job_log_max_line_bytes, $9::bigint) AS line, COALESCE(tc.job_log_max_attempt_bytes, $10::bigint) AS attempt,
                    COALESCE(tc.job_log_max_job_bytes, $11::bigint) AS job, COALESCE(tc.job_log_max_tenant_bytes, $12::bigint) AS tenant
               FROM ${this.t.jobs} j JOIN ${this.t.tenants} tc ON tc.id = j.tenant_id WHERE j.id = $1 AND j.tenant_id = $2
           ), walk (n, bytes, attempt_bytes, job_bytes, tenant_bytes, seq, keep) AS (
             SELECT 0, 0::bigint, attempt_bytes, job_bytes, tenant_bytes, seq, false FROM start
             UNION ALL
             SELECT w.n + 1, s.bytes, w.attempt_bytes + f.add, w.job_bytes + f.add, w.tenant_bytes + f.add,
                    w.seq + CASE WHEN f.add > 0 THEN 1 ELSE 0 END, f.add > 0
               FROM walk w
              CROSS JOIN caps c
              CROSS JOIN LATERAL (
                SELECT $8::bigint + octet_length(($5::text[])[w.n + 1]) + COALESCE(octet_length(($6::text[])[w.n + 1]), 0) AS bytes
              ) s
              CROSS JOIN LATERAL (
                SELECT CASE WHEN s.bytes <= c.line AND w.attempt_bytes + s.bytes <= c.attempt AND w.job_bytes + s.bytes <= c.job AND w.tenant_bytes + s.bytes <= c.tenant
                            THEN s.bytes ELSE 0 END AS add
              ) f
              WHERE w.n < cardinality($5::text[])
           ), dropped AS (
             UPDATE ${this.t.logAttempts} a SET dropped = a.dropped + d.n + $13::bigint, capped = a.capped + d.n
               FROM (SELECT count(*) AS n FROM walk WHERE n > 0 AND NOT keep) d
              WHERE a.job_id = $1 AND a.attempt = $3 AND d.n + $13::bigint > 0
           )
           INSERT INTO ${this.t.logs} (job_id, seq, attempt, at, level, message, fields, bytes)
           SELECT s.job_id, w.seq, s.attempt, ($7::bigint[])[w.n], ($4::text[])[w.n], ($5::text[])[w.n], ($6::text[])[w.n], w.bytes
             FROM walk w CROSS JOIN start s WHERE w.keep`,
          [
            jobId,
            this.tenantId,
            attempt,
            input.map((l) => l.level),
            input.map((l) => l.message),
            input.map((l) => l.fields),
            input.map((l) => l.at),
            JOB_LOG_LINE_OVERHEAD_BYTES,
            caps.maxLineBytes,
            caps.maxAttemptBytes,
            caps.maxJobBytes,
            caps.maxTenantBytes,
            droppedBefore,
          ],
        )
      ).rowCount;
      return { attempt, stored, dropped: input.length - stored };
    });
  }

  async listJobLogs(jobId: string, query?: JobLogQuery): Promise<JobLogPage | undefined> {
    const q = jobLogQuery(query);
    if (!(await this.hasJob(jobId))) return undefined;
    const where: string[] = ["l.job_id = $1", "j.tenant_id = $2", "l.seq > $3"];
    const params: unknown[] = [jobId, this.tenantId, q.after];
    if (q.attempt !== null) {
      params.push(q.attempt);
      where.push(`l.attempt = $${params.length}`);
    }
    if (q.levels !== null) {
      params.push(q.levels);
      where.push(`l.level = ANY($${params.length}::text[])`);
    }
    params.push(q.limit + 1, q.maxBytes);
    const [limitAt, bytesAt] = [params.length - 1, params.length];
    // The page's keys and sizes first (at most limit + 1 rows; a long message stays in TOAST, not
    // read), then only the lines that fit its byte budget (the first one always), and how many the
    // first part found (which says whether there is more). The line limit is applied by
    // jobLogPageOf, not here: see there.
    const rows = (
      await this.db.query(
        `WITH page AS (SELECT l.job_id, l.seq, l.bytes FROM ${this.t.logs} l JOIN ${this.t.jobs} j ON j.id = l.job_id WHERE ${where.join(" AND ")} ORDER BY l.seq LIMIT $${limitAt}),
              sized AS (SELECT job_id, seq, SUM(bytes) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS run_bytes, ROW_NUMBER() OVER (ORDER BY seq) AS rn FROM page)
         SELECT l.*, (SELECT count(*) FROM page) AS page_rows FROM sized s JOIN ${this.t.logs} l ON l.job_id = s.job_id AND l.seq = s.seq
          WHERE s.run_bytes <= $${bytesAt} OR s.rn = 1 ORDER BY l.seq`,
        params,
      )
    ).rows;
    return jobLogPageOf(rows, q.limit);
  }

  async listJobLogAttempts(jobId: string): Promise<JobLogAttempt[] | undefined> {
    if (!(await this.hasJob(jobId))) return undefined;
    return (
      await this.db.query(`SELECT a.* FROM ${this.t.logAttempts} a JOIN ${this.t.jobs} j ON j.id = a.job_id WHERE a.job_id = $1 AND j.tenant_id = $2 ORDER BY a.attempt`, [
        jobId,
        this.tenantId,
      ])
    ).rows.map(toJobLogAttempt);
  }

  async jobLogSummary(jobId: string): Promise<JobLogSummary | undefined> {
    // The first and last line by key (the primary key's index), and the tenant's counter: no scan.
    const row = (
      await this.db.query(
        `SELECT (SELECT l.at FROM ${this.t.logs} l WHERE l.job_id = j.id ORDER BY l.seq LIMIT 1) AS first_at,
                (SELECT l.at FROM ${this.t.logs} l WHERE l.job_id = j.id ORDER BY l.seq DESC LIMIT 1) AS last_at,
                (SELECT u.bytes FROM ${this.t.logUsage} u WHERE u.tenant_id = j.tenant_id) AS tenant_bytes
           FROM ${this.t.jobs} j WHERE j.id = $1 AND j.tenant_id = $2`,
        [jobId, this.tenantId],
      )
    ).rows[0];
    const attempts = await this.listJobLogAttempts(jobId);
    if (!row || !attempts) return undefined;
    return {
      jobId,
      attempts,
      firstAt: row.first_at === null ? null : Number(row.first_at),
      lastAt: row.last_at === null ? null : Number(row.last_at),
      tenantBytes: Number(row.tenant_bytes ?? 0),
    };
  }

  /**
   * See TenantStore.pruneJobLogs. Locks, in the order appends take them: the candidate jobs' rows
   * (FOR NO KEY UPDATE, with their state and finish time re-checked on the latest row: a retry
   * that committed first takes the job out; one that comes later waits for this batch), then the
   * tenant's usage row (the pruning trigger, and the watermark).
   */
  async pruneJobLogs(before: number, now: number, limits: JobLogPruneLimits): Promise<JobLogPruneResult> {
    checkJobLogPruneLimits(limits);
    return this.db.transaction(async (tx) => {
      const none = { jobs: 0, attempts: 0, lines: 0, bytes: 0, more: false };
      const mark = (
        await tx.query(
          `SELECT u.pruned_through_at AS at, u.pruned_through_id AS id FROM ${this.t.logUsage} u WHERE u.tenant_id = (SELECT id FROM ${this.t.tenants} WHERE id = $1)`,
          [this.tenantId],
        )
      ).rows[0];
      if (!mark) return none;
      const candidates = (
        await tx.query(
          `SELECT j.id, j.finished_at,
                  (SELECT COALESCE(sum(a.lines), 0) FROM ${this.t.logAttempts} a WHERE a.job_id = j.id AND a.pruned_at IS NULL) AS lines,
                  EXISTS (SELECT 1 FROM ${this.t.logAttempts} a WHERE a.job_id = j.id AND a.pruned_at IS NULL) AS due
             FROM ${this.t.jobs} j
            WHERE j.tenant_id = $1 AND j.state IN ('completed', 'dead', 'cancelled', 'expired') AND j.finished_at < $2
              AND (j.finished_at, j.id) > ($3::bigint, $4::text)
            ORDER BY j.finished_at, j.id LIMIT $5
            FOR NO KEY UPDATE OF j`,
          [this.tenantId, before, mark.at ?? -1, mark.id ?? "", limits.jobs],
        )
      ).rows.map((r) => ({ id: String(r.id), finishedAt: Number(r.finished_at), lines: Number(r.lines), due: r.due === true }));
      const { take, through, stopped } = pruneBatch(candidates, limits.lines);
      let res = { jobs: 0, attempts: 0, lines: 0, bytes: 0 };
      if (take.length > 0) {
        // Marking the attempts gives their bytes back to the tenant (a trigger); the lines go.
        const row = (
          await tx.query(
            `WITH marked AS (
               UPDATE ${this.t.logAttempts} a SET pruned_at = $3 FROM ${this.t.jobs} j
                WHERE a.job_id = j.id AND j.id = ANY($1::text[]) AND j.tenant_id = $2 AND a.pruned_at IS NULL
               RETURNING a.job_id, a.bytes
             ), gone AS (
               DELETE FROM ${this.t.logs} l WHERE l.job_id IN (SELECT j.id FROM ${this.t.jobs} j WHERE j.id = ANY($1::text[]) AND j.tenant_id = $2)
               RETURNING 1
             )
             SELECT (SELECT count(DISTINCT job_id) FROM marked) AS jobs, (SELECT count(*) FROM marked) AS attempts,
                    (SELECT COALESCE(sum(bytes), 0) FROM marked) AS bytes, (SELECT count(*) FROM gone) AS lines`,
            [take, this.tenantId, now],
          )
        ).rows[0]!;
        res = { jobs: Number(row.jobs), attempts: Number(row.attempts), lines: Number(row.lines), bytes: Number(row.bytes) };
      }
      if (through) {
        await tx.query(
          `UPDATE ${this.t.logUsage} u SET pruned_through_at = $1, pruned_through_id = $2
            WHERE u.tenant_id = (SELECT id FROM ${this.t.tenants} WHERE id = $3)
              AND (COALESCE(u.pruned_through_at, -1), COALESCE(u.pruned_through_id, '')) < ($1::bigint, $2::text)`,
          [through.finishedAt, through.id, this.tenantId],
        );
      }
      return { ...res, more: stopped || candidates.length === limits.jobs };
    });
  }

  async jobLogUsage(): Promise<JobLogUsage> {
    return toJobLogUsage(
      (await this.db.query(`SELECT u.* FROM ${this.t.logUsage} u WHERE u.tenant_id = (SELECT id FROM ${this.t.tenants} WHERE id = $1)`, [this.tenantId])).rows[0],
    );
  }

  /**
   * Set this tenant's own job log caps in the caller's transaction (see SqliteTenantStore): the
   * row locked and read, merged, checked as a whole, written, and tenant.log_caps recorded if they
   * changed. Undefined if the tenant doesn't exist.
   */
  async writeJobLogCaps(tx: Queryable, patch: Partial<TenantJobLogCaps>, now: number): Promise<{ row: Row; events: RecordedEvent[] } | undefined> {
    const current = (await tx.query(`SELECT * FROM ${this.t.tenants} WHERE id = $1 FOR UPDATE`, [this.tenantId])).rows[0];
    if (!current) return undefined;
    const before = toTenantJobLogCaps(current);
    const after: TenantJobLogCaps = { ...before };
    for (const name of JOB_LOG_CAP_NAMES) if (name in patch) after[name] = patch[name] ?? null;
    checkTenantJobLogCaps(after);
    const changed = JOB_LOG_CAP_NAMES.some((c) => before[c] !== after[c]);
    const row = (
      await tx.query(
        `UPDATE ${this.t.tenants} SET job_log_max_line_bytes = $1, job_log_max_attempt_bytes = $2, job_log_max_job_bytes = $3, job_log_max_tenant_bytes = $4,
                updated_at = CASE WHEN $5 THEN $6 ELSE updated_at END
          WHERE id = $7 RETURNING *`,
        [after.lineBytes, after.attemptBytes, after.jobBytes, after.tenantBytes, changed, now, this.tenantId],
      )
    ).rows[0]!;
    return { row, events: await this.recordEvents(tx, { kind: "tenant-log-caps", tenantId: this.tenantId, before, after, at: now }) };
  }

  /** Whether this tenant has the job (without reading it). */
  private async hasJob(id: string): Promise<boolean> {
    return (await this.db.query(`SELECT 1 AS found FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rows.length > 0;
  }

  // ---------------------------------------------------------------------------------------------
  // Queues

  async getQueue(name: string): Promise<QueueSettings | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, name])).rows[0];
    return row ? toQueue(row) : undefined;
  }

  /**
   * One transaction. The queue's advisory lock is taken exclusively first: updates of the queue
   * take turns, and the update waits for claims in flight on it, so once a pause has returned no
   * claim that saw the queue running can still commit. Then the row is read FOR UPDATE (in a new
   * statement, so it sees the update before), merged and checked, and only the patched columns
   * are written. queue.paused / queue.resumed are decided from that locked row (KB-28). A patch of
   * the breaker (or an operator's action on it) then locks the breaker's state row and changes it
   * (breakerAfterUpdate): after the queue's row, the order every transaction takes them in.
   */
  async updateQueue(name: string, patch: QueuePatch, now: number, audit?: AuditInput, opts: UpdateQueueOptions = {}): Promise<QueueUpdate> {
    return this.db.transaction((tx) => this.applyQueueUpdate(tx, name, patch, now, audit, opts));
  }

  /**
   * Several queues' settings in one transaction: all of them are changed, or (on any error) none.
   * The queues are locked in name order, as claims lock them, so this can't deadlock with a claim.
   */
  async updateQueues(updates: { name: string; patch: QueuePatch }[], now: number, audit?: Omit<AuditInput, "targetId" | "changes">): Promise<QueueUpdate[]> {
    const sorted = updates.map((u, i) => ({ ...u, i })).sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
    return this.db.transaction(async (tx) => {
      const out: QueueUpdate[] = new Array(updates.length);
      for (const u of sorted) out[u.i] = await this.applyQueueUpdate(tx, u.name, u.patch, now, audit && { ...audit, targetId: u.name });
      return out;
    });
  }

  /** updateQueue's work, inside the caller's transaction. */
  private async applyQueueUpdate(tx: Queryable, name: string, patch: QueuePatch, now: number, audit?: AuditInput, opts: UpdateQueueOptions = {}): Promise<QueueUpdate> {
    // A patch that may turn a breaker on is held to the tenant's limit (breakerMaxQueues): the
    // tenant's row locked first (the first lock, as for quotas), so that two at once take turns
    // and the second one's count sees the first's breaker.
    const mayTurnOn = patch.breaker !== undefined && patch.breaker !== null;
    if (mayTurnOn) await tx.query(`SELECT id FROM ${this.t.tenants} WHERE id = $1 FOR UPDATE`, [this.tenantId]);
    await this.lockQueue(tx, name, true);
    const row = (await tx.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2 FOR UPDATE`, [this.tenantId, name])).rows[0];
    const before = row ? toQueue(row) : undefined;
    const after = mergeQueueSettings(before ?? defaultQueue(name, now), patch, now);
    const breakerColumns = Object.values(BREAKER_COLUMNS);
    if (!before) {
      // No row yet: nothing else inserts one while this holds the queue's lock.
      await tx.query(
        `INSERT INTO ${this.t.queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id,
           group_concurrency, group_rate_limit_max, group_rate_limit_interval_ms, aging_ms, default_expire_after_ms, hours, ${breakerColumns.join(", ")})
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, ${breakerColumns.map((_, i) => `$${16 + i}`).join(", ")})`,
        [
          name,
          after.paused,
          after.concurrency,
          after.rateLimitMax,
          after.rateLimitIntervalMs,
          after.defaultMaxAttempts,
          after.createdAt,
          after.updatedAt,
          this.tenantId,
          after.groupConcurrency ?? 0,
          after.groupRateLimitMax ?? 0,
          after.groupRateLimitIntervalMs ?? 0,
          after.agingMs ?? 0,
          after.defaultExpireAfterMs ?? 0,
          queueHoursText(after.hours),
          ...breakerColumnValues(after.breaker),
        ],
      );
    } else {
      const keys = patchedKeys(patch);
      const columns = [...keys.map((k) => QUEUE_COLUMNS[k]), ...(patch.breaker !== undefined ? breakerColumns : [])];
      // A per-group limit or aging that was cleared is absent from `after`: 0 in its column.
      const values: unknown[] = [...keys.map((k) => (k === "hours" ? queueHoursText(after.hours) : (after[k] ?? 0))), ...(patch.breaker !== undefined ? breakerColumnValues(after.breaker) : [])];
      const sets = [...columns.map((c, i) => `${c} = $${i + 1}`), `updated_at = $${columns.length + 1}`];
      await tx.query(`UPDATE ${this.t.queues} SET ${sets.join(", ")} WHERE name = $${columns.length + 2} AND tenant_id = $${columns.length + 3}`, [...values, now, name, this.tenantId]);
    }
    let breaker: BreakerChange | undefined;
    if (patch.breaker !== undefined || patch.breakerControl !== undefined) {
      const change = breakerAfterUpdate(before, after, patch, await this.lockedBreaker(tx, name), now);
      if (change.kind === "delete") await tx.query(`DELETE FROM ${this.t.breakers} WHERE tenant_id = $1 AND queue = $2`, [this.tenantId, name]);
      if (change.kind === "write") await this.writeBreaker(tx, change.state);
      if (change.kind !== "keep") breaker = change.change ?? undefined;
    }
    // Turned on: within the tenant's limit, this one counted.
    if (mayTurnOn && !before?.breaker && after.breaker) {
      const max = opts.breakerMaxQueues ?? DEFAULT_BREAKER_MAX_QUEUES;
      const n = Number((await tx.query<{ n: number }>(`SELECT count(*) AS n FROM ${this.t.queues} WHERE tenant_id = $1 AND breaker_failure_rate IS NOT NULL`, [this.tenantId])).rows[0]!.n);
      if (n > max) throw new ConflictError(breakerLimitReached(name, max));
    }
    if (audit) await this.writeAudit(tx, audit.action === "queue.update" ? { ...audit, changes: queueChanges(before, after, patch) } : audit);
    // Resumed, given a higher limit, or its breaker reset or turned off: its waiting jobs may be
    // claimable now.
    if (!after.paused) await this.wake(tx, [name]);
    return { before, after, events: await this.recordEvents(tx, { kind: "queue-update", tenantId: this.tenantId, before, after, patch, at: now, breaker }) };
  }

  async listQueues(): Promise<QueueSettings[]> {
    // Including queues that only exist through their jobs, with the default settings.
    const rows = (
      await this.db.query(
        `SELECT name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at,
                group_concurrency, group_rate_limit_max, group_rate_limit_interval_ms, aging_ms, default_expire_after_ms,
                breaker_failure_rate, breaker_min_calls, breaker_window_ms, breaker_cooldown_ms, breaker_max_cooldown_ms, breaker_probes, hours
           FROM ${this.t.queues} WHERE tenant_id = $1
         UNION ALL
         SELECT j.queue, false, 0, 0, 0, 3, min(j.created_at), min(j.created_at), 0, 0, 0, 0, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL
           FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND NOT EXISTS (SELECT 1 FROM ${this.t.queues} q WHERE q.tenant_id = j.tenant_id AND q.name = j.queue)
          GROUP BY j.queue
         ORDER BY name`,
        [this.tenantId],
      )
    ).rows;
    return rows.map(toQueue);
  }

  async getQueueRetention(name: string): Promise<QueueRetention> {
    return toQueueRetention((await this.db.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, name])).rows[0]);
  }

  /** Like updateQueue: the queue's advisory lock exclusively, then its row FOR UPDATE; only the patched columns are written. */
  async updateQueueRetention(name: string, patch: QueueRetentionPatch, now: number, audit?: AuditInput): Promise<QueueRetentionUpdate> {
    return this.db.transaction(async (tx) => {
      await this.lockQueue(tx, name, true);
      const row = (await tx.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2 FOR UPDATE`, [this.tenantId, name])).rows[0];
      const before = toQueueRetention(row);
      const after = mergeQueueRetention(before, patch);
      if (!row) {
        // No row yet: nothing else inserts one while this holds the queue's lock.
        const q = defaultQueue(name, now);
        await tx.query(
          `INSERT INTO ${this.t.queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id,
                                         completed_max_age_ms, cancelled_max_age_ms, dead_max_age_ms, completed_max_count, cancelled_max_count, dead_max_count, archive)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
          [
            name,
            q.paused,
            q.concurrency,
            q.rateLimitMax,
            q.rateLimitIntervalMs,
            q.defaultMaxAttempts,
            q.createdAt,
            q.updatedAt,
            this.tenantId,
            after.completedMaxAgeMs,
            after.cancelledMaxAgeMs,
            after.deadMaxAgeMs,
            after.completedMaxCount,
            after.cancelledMaxCount,
            after.deadMaxCount,
            after.archive ? 1 : 0,
          ],
        );
      } else {
        const keys = retentionPatchedKeys(patch);
        const sets = [...keys.map((k, i) => `${RETENTION_COLUMNS[k]} = $${i + 1}`), `updated_at = $${keys.length + 1}`];
        await tx.query(`UPDATE ${this.t.queues} SET ${sets.join(", ")} WHERE name = $${keys.length + 2} AND tenant_id = $${keys.length + 3}`, [
          ...keys.map((k) => retentionColumnValue(after, k)),
          now,
          name,
          this.tenantId,
        ]);
      }
      if (audit) await this.writeAudit(tx, audit);
      return { before, after };
    });
  }

  async listArchivedJobs(queue: string, page: { cursor?: string; limit?: number; archivedBefore?: number }): Promise<Page<ArchivedJob>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const after = archiveCursor(page.cursor);
    const rows = (
      await this.db.query(
        `SELECT * FROM ${this.t.archive} WHERE tenant_id = $1 AND queue = $2 AND archived_at < $6 AND (archived_at, id) < ($3, $4)
          ORDER BY archived_at DESC, id DESC LIMIT $5`,
        [this.tenantId, queue, after?.archivedAt ?? Number.MAX_SAFE_INTEGER, after?.id ?? "", limit + 1, page.archivedBefore ?? Number.MAX_SAFE_INTEGER],
      )
    ).rows;
    const items = rows.slice(0, limit).map(toArchivedJob);
    return { items, nextCursor: rows.length > limit ? archiveCursorOf(items[items.length - 1]!) : null };
  }

  /**
   * One transaction. The archived row is locked first (a second restore of it waits, then finds
   * nothing); a unique key takes its advisory lock (as an insert does) before the check for a
   * job holding it. A flow job takes its flow's lock (as verdicts do) and locks the flow's verdict
   * row: a retention pass deleting that verdict either goes first (and the check then finds it
   * gone) or skips it. The insert refuses an id, or a flow key, any job has. Then the fresh finish
   * time, the edges, and the archive row goes.
   */
  async restoreArchivedJob(id: string, now: number, audit?: AuditInput): Promise<Job> {
    return this.db.transaction(async (tx) => {
      // The tenant's row first, if it has a job quota (see quotaLock): a restore is admitted like an enqueue.
      const quotas = await this.quotaLock(tx, ["maxUnfinishedJobs"]);
      const row = (await tx.query(`SELECT * FROM ${this.t.archive} WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, [id, this.tenantId])).rows[0];
      if (!row) throw new NotFoundError(archivedJobNotFound(id));
      const { job, dependencies } = toArchivedJob(row);
      await this.admit(tx, quotas, ["maxUnfinishedJobs"], now);
      if (job.uniqueKey !== null) {
        await this.lockKey(tx, job.queue, job.uniqueKey);
        const other = (
          await tx.query<{ id: string }>(`SELECT id FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND unique_key = $3 LIMIT 1`, [this.tenantId, job.queue, job.uniqueKey])
        ).rows[0];
        if (other) throw new ConflictError(restoreKeyTaken(id, other.id, job.queue, job.uniqueKey));
      }
      if (job.flowId !== null) {
        await this.lockFlow(tx, job.flowId);
        if (job.flowKey !== null) {
          const other = (
            await tx.query<{ id: string }>(`SELECT id FROM ${this.t.jobs} WHERE flow_id = $1 AND flow_key = $2 AND tenant_id = $3`, [job.flowId, job.flowKey, this.tenantId])
          ).rows[0];
          if (other) throw new ConflictError(restoreFlowKeyTaken(id, job.flowId, job.flowKey, other.id));
        }
        const verdict = (await tx.query(`SELECT 1 FROM ${this.t.flowEvents} WHERE flow_id = $1 AND tenant_id = $2 FOR UPDATE`, [job.flowId, this.tenantId])).rows[0];
        const live = (await tx.query(`SELECT 1 FROM ${this.t.jobs} WHERE flow_id = $1 AND tenant_id = $2 LIMIT 1`, [job.flowId, this.tenantId])).rows[0];
        if (!live && !verdict) throw new ConflictError(restoreFlowGone(id, job.flowId));
      }
      // The id, and a flow id with its key, are keys across tenants: taken by any job, the restore can't be.
      let inserted: { rowCount: number };
      try {
        inserted = await tx.query(
          `INSERT INTO ${this.t.jobs} (${ARCHIVED_JOB_COLUMNS}) SELECT ${ARCHIVED_JOB_COLUMNS} FROM ${this.t.archive} WHERE id = $1 AND tenant_id = $2 ON CONFLICT (id) DO NOTHING`,
          [id, this.tenantId],
        );
      } catch (err) {
        if (sqlState(err) === "23505" && (err as { constraint?: string }).constraint === "idx_jobs_flow") throw new ConflictError(restoreFlowKeyTaken(id, job.flowId!, job.flowKey));
        throw err;
      }
      if (inserted.rowCount === 0) throw new ConflictError(restoreIdTaken(id));
      // A fresh finish time: retention measures the restored job from now (docs/retention.md).
      await tx.query(`UPDATE ${this.t.jobs} SET finished_at = $1, updated_at = $1 WHERE id = $2 AND tenant_id = $3`, [now, id, this.tenantId]);
      if (dependencies.length > 0) {
        await tx.query(
          `INSERT INTO ${this.t.deps} (child_id, parent_id, on_failure, tenant_id) SELECT $1, u.parent_id, u.on_failure, $2 FROM unnest($3::text[], $4::text[]) AS u(parent_id, on_failure)`,
          [id, this.tenantId, dependencies.map((d) => d.parentId), dependencies.map((d) => d.onFailure)],
        );
      }
      await tx.query(`DELETE FROM ${this.t.archive} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId]);
      await this.log.addMetricSamples(tx, { samples: archiveOutSamples(METRICS.restored, this.tenantId, { [job.state]: 1 }), maxQueues: 0 });
      if (audit) await this.writeAudit(tx, { ...audit, details: { queue: job.queue, state: job.state } });
      return { ...job, finishedAt: now, updatedAt: now };
    });
  }

  /**
   * The replay filter's conditions on dead job `j` (each optional), numbered from `$first`, with
   * their parameters. Death order and the cursor: (finished_at, id), on idx_jobs_retention (the
   * literal state list lets the planner use the partial index).
   */
  private deadJobsFilter(filter: ReplayFilter, first: number): { sql: string; params: unknown[] } {
    const sql: string[] = [];
    const params: unknown[] = [];
    const next = () => `$${first + params.length}`;
    if (filter.errorContains !== undefined) (sql.push(` AND strpos(j.last_error, ${next()}) > 0`), params.push(filter.errorContains));
    if (filter.minAttempts !== undefined) (sql.push(` AND j.attempts >= ${next()}`), params.push(filter.minAttempts));
    if (filter.diedBefore !== undefined) (sql.push(` AND j.finished_at < ${next()}`), params.push(filter.diedBefore));
    if (filter.diedAfter !== undefined) (sql.push(` AND j.finished_at > ${next()}`), params.push(filter.diedAfter));
    if (filter.jobIds !== undefined) (sql.push(` AND j.id = ANY(${next()}::text[])`), params.push(filter.jobIds));
    return { sql: sql.join(""), params };
  }

  async findDeadJobs(queue: string, filter: ReplayFilter, after: RetentionKey | undefined, sample: number): Promise<{ matched: number; jobIds: string[] }> {
    const f = this.deadJobsFilter(filter, 5);
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    const where = `j.tenant_id = $1 AND j.queue = $2 AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > ($3, $4)${f.sql}`;
    const params = [this.tenantId, queue, from.finishedAt, from.id, ...f.params];
    const matched = Number((await this.db.query<{ n: string }>(`SELECT count(*) AS n FROM ${this.t.jobs} j WHERE ${where}`, params)).rows[0]!.n);
    const ids = (
      await this.db.query<{ id: string }>(`SELECT j.id FROM ${this.t.jobs} j WHERE ${where} ORDER BY j.finished_at, j.id LIMIT $${params.length + 1}`, [...params, sample])
    ).rows.map((r) => r.id);
    return { matched, jobIds: ids };
  }

  /**
   * One transaction. The queue's replay lock first (an advisory lock per tenant and queue): a
   * second replay of the queue waits, then reads candidates in a new statement and finds the jobs
   * this one replayed no longer dead. Then the tenant's quota lock, as retryJob takes it. Each job
   * under a savepoint, through retryJob's transition (which locks it and checks it is still dead);
   * a refusal rolls back only that job. A key taken by a concurrent insert mid-way is run again,
   * as retryJob does, and then refused with the usual reason.
   */
  async replayDeadJobs(p: ReplayParams): Promise<ReplayBatch> {
    if (p.dryRun) {
      // The same batch, rolled back at the end (by throwing it out of the transaction): its
      // events never happened.
      try {
        await this.db.transaction(async (tx) => {
          throw new DryRunDone(await this.replayBatch(tx, p));
        });
      } catch (err) {
        if (err instanceof DryRunDone) return { ...(err.result as ReplayBatch), events: [] };
        throw err;
      }
      throw new Error("unreachable");
    }
    return this.db.transaction((tx) => this.replayBatch(tx, p));
  }

  private async replayBatch(tx: Queryable, p: ReplayParams): Promise<ReplayBatch> {
    await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:replay'), hashtext($1 || chr(1) || $2 || chr(1) || $3))", [this.schema, this.tenantId, p.queue]);
    const quotas = await this.quotaLock(tx, ["maxUnfinishedJobs"]);
    const f = this.deadJobsFilter(p.filter, 5);
    const from = p.after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    const params = [this.tenantId, p.queue, from.finishedAt, from.id, ...f.params, p.limit];
    const candidates = (
      await tx.query<{ id: string; finished_at: string | number }>(
        `SELECT j.id, j.finished_at FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > ($3, $4)${f.sql}
          ORDER BY j.finished_at, j.id LIMIT $${params.length}`,
        params,
      )
    ).rows.map((r) => ({ id: r.id, finishedAt: Number(r.finished_at) }));
    const out: ReplayBatch = { replayed: [], skipped: [], events: [], examined: 0, last: undefined, exhausted: candidates.length < p.limit, quotaReached: false };
    jobs: for (const c of candidates) {
      for (let attempt = 1; ; attempt++) {
        // A refusal undoes this job\'s retry alone (its quota check comes after its writes).
        await savepointStart(tx);
        try {
          const res = await this.retryInTx(tx, c.id, p.now, quotas, ["dead"]);
          await savepointRelease(tx);
          if (res) {
            out.replayed.push(res.job);
            out.events.push(...res.events);
          }
          break;
        } catch (err) {
          await savepointRollback(tx);
          if (isKeyTaken(err) && attempt < 3) continue;
          if (err instanceof QuotaExceededError) {
            out.skipped.push({ jobId: c.id, error: err.message });
            out.quotaReached = true;
            out.exhausted = false;
            break jobs;
          }
          if (!(err instanceof ConflictError)) throw err;
          out.skipped.push({ jobId: c.id, error: err.message });
          break;
        }
      }
      out.examined++;
      out.last = { finishedAt: c.finishedAt, id: c.id };
    }
    await this.log.addMetricSamples(tx, { samples: labelledSamples(METRICS.replayed, this.tenantId, "outcome", { replayed: out.replayed.length, skipped: out.skipped.length }), maxQueues: 0 });
    // The batch's own entry, committed with what it describes.
    const entry = batchEntry(p, out.examined, { replayed: out.replayed.length, skipped: out.skipped.length, quotaReached: out.quotaReached });
    if (entry) await this.writeAudit(tx, entry);
    return out;
  }

  /** A dead job `j` an unfinished job depends on (a purge keeps it). */

  private async purgeCount(q: Queryable, queue: string, filter: ReplayFilter, after: RetentionKey | undefined): Promise<{ matched: number; kept: number }> {
    const f = this.deadJobsFilter(filter, 5);
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    const row = (
      await q.query<{ matched: string; kept: string }>(
        `SELECT count(*) FILTER (WHERE NOT ${heldSql(this.t)}) AS matched, count(*) FILTER (WHERE ${heldSql(this.t)}) AS kept
           FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > ($3, $4)${f.sql}`,
        [this.tenantId, queue, from.finishedAt, from.id, ...f.params],
      )
    ).rows[0]!;
    return { matched: Number(row.matched), kept: Number(row.kept) };
  }

  async countPurgeable(queue: string, filter: ReplayFilter, after: RetentionKey | undefined): Promise<{ matched: number; kept: number }> {
    return this.purgeCount(this.db, queue, filter, after);
  }

  /**
   * One transaction, all or nothing. The queue's purge lock first (an advisory lock per tenant and
   * queue): purges of it take turns, and a retention pass that tries it leaves the queue alone.
   * Then the count is checked against the confirmation and the limit; the deletable jobs are
   * read, locked (SKIP LOCKED: a row a replay or retry holds isn't waited for), and deleted by a
   * later statement that checks again for unfinished dependents (it sees one whose insert
   * committed meanwhile). Unless exactly the counted jobs were deleted, it throws, and the
   * transaction (and so the whole purge) rolls back.
   */
  async purgeDeadJobs(p: PurgeParams): Promise<PurgeDone> {
    return this.db.transaction(async (tx) => {
      await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:purge'), hashtext($1 || chr(1) || $2 || chr(1) || $3))", [this.schema, this.tenantId, p.queue]);
      const { matched, kept } = await this.purgeCount(tx, p.queue, p.filter, undefined);
      if (matched !== p.expect) throw new ConflictError(purgeCountChanged(p.expect, matched));
      if (matched > p.max) throw new ConflictError(purgeTooLarge(matched, p.max));
      const f = this.deadJobsFilter(p.filter, 3);
      const params = [this.tenantId, p.queue, ...f.params, matched + 1];
      const ids = (
        await tx.query<{ id: string }>(
          `SELECT j.id FROM ${this.t.jobs} j
            WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired')${f.sql} AND NOT ${heldSql(this.t)}
            ORDER BY j.finished_at, j.id LIMIT $${params.length}`,
          params,
        )
      ).rows.map((r) => r.id);
      let deleted = 0;
      if (ids.length > 0) {
        const locked = (
          await tx.query<{ id: string }>(`SELECT j.id FROM ${this.t.jobs} j WHERE j.id = ANY($1::text[]) AND j.tenant_id = $2 AND j.state = 'dead' ORDER BY j.id FOR UPDATE OF j SKIP LOCKED`, [
            ids,
            this.tenantId,
          ])
        ).rows.map((r) => r.id);
        if (locked.length > 0) {
          deleted = (
            await tx.query(`DELETE FROM ${this.t.jobs} j WHERE j.id = ANY($1::text[]) AND j.tenant_id = $2 AND j.state = 'dead' AND NOT ${heldSql(this.t)}`, [locked, this.tenantId])
          ).rowCount;
        }
      }
      if (deleted !== matched) throw new ConflictError(purgeChanged(matched, deleted));
      await this.log.addMetricSamples(tx, { samples: labelledSamples(METRICS.purged, this.tenantId, "state", { dead: deleted }), maxQueues: 0 });
      if (p.audit) await this.writeAudit(tx, { ...p.audit, details: { ...((p.audit.details ?? {}) as Record<string, Json>), deleted, kept } });
      return { deleted, kept };
    });
  }

  private async archiveCount(q: Queryable, queue: string, archivedBefore: number | undefined, after: RetentionKey | undefined): Promise<number> {
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    return Number(
      (
        await q.query<{ n: string }>(`SELECT count(*) AS n FROM ${this.t.archive} WHERE tenant_id = $1 AND queue = $2 AND archived_at < $3 AND (archived_at, id) > ($4, $5)`, [
          this.tenantId,
          queue,
          archivedBefore ?? Number.MAX_SAFE_INTEGER,
          from.finishedAt,
          from.id,
        ])
      ).rows[0]!.n,
    );
  }

  async countArchive(queue: string, archivedBefore: number | undefined, after: RetentionKey | undefined): Promise<number> {
    return this.archiveCount(this.db, queue, archivedBefore, after);
  }

  /** As purgeDeadJobs, for the archive, all or nothing: under the same lock; a row a restore holds waits for it. */
  async purgeArchive(p: ArchivePurgeParams): Promise<PurgeDone> {
    return this.db.transaction(async (tx) => {
      // The queue's purge lock, as purgeDeadJobs takes it: purges of a queue, and retention passes on it, take turns.
      await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:purge'), hashtext($1 || chr(1) || $2 || chr(1) || $3))", [this.schema, this.tenantId, p.queue]);
      const matched = await this.archiveCount(tx, p.queue, p.archivedBefore, undefined);
      if (matched !== p.expect) throw new ConflictError(purgeCountChanged(p.expect, matched));
      if (matched > p.max) throw new ConflictError(purgeTooLarge(matched, p.max));
      const ids = (
        await tx.query<{ id: string }>(`SELECT id FROM ${this.t.archive} WHERE tenant_id = $1 AND queue = $2 AND archived_at < $3 ORDER BY archived_at, id LIMIT $4`, [
          this.tenantId,
          p.queue,
          p.archivedBefore ?? Number.MAX_SAFE_INTEGER,
          matched + 1,
        ])
      ).rows.map((r) => r.id);
      const gone =
        ids.length === 0 ? [] : (await tx.query<{ state: string }>(`DELETE FROM ${this.t.archive} WHERE id = ANY($1::text[]) AND tenant_id = $2 RETURNING state`, [ids, this.tenantId])).rows;
      const deleted = gone.length;
      if (deleted !== matched) throw new ConflictError(purgeChanged(matched, deleted));
      const byState: Record<string, number> = {};
      for (const g of gone) byState[g.state] = (byState[g.state] ?? 0) + 1;
      await this.log.addMetricSamples(tx, { samples: archiveOutSamples(METRICS.archivePurged, this.tenantId, byState), maxQueues: 0 });
      if (p.audit) await this.writeAudit(tx, { ...p.audit, details: { ...((p.audit.details ?? {}) as Record<string, Json>), deleted } });
      return { deleted, kept: 0 };
    });
  }

  async importArchivedJobs(items: ArchivedJob[], audit?: AuditInput): Promise<{ imported: string[]; skipped: { jobId: string; reason: string }[] }> {
    for (const a of items) checkOwnTenant(a.job, this.tenantId, `archived job ${a.job.id}`);
    return this.db.transaction(async (tx) => {
      const imported: string[] = [];
      const skipped: { jobId: string; reason: string }[] = [];
      for (const a of items) {
        // Never live and archived at once.
        if ((await tx.query(`SELECT 1 FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2`, [a.job.id, this.tenantId])).rows[0]) {
          skipped.push({ jobId: a.job.id, reason: IMPORT_SKIP.live });
          continue;
        }
        const res = await tx.query(
          `INSERT INTO ${this.t.archive} (${ARCHIVE_JOB_COLUMNS.join(", ")}, dependencies, archived_at, archive_reason)
           VALUES (${placeholders(ARCHIVE_JOB_COLUMNS.length + 3)}) ON CONFLICT (id) DO NOTHING`,
          archivedJobValues(a.job, this.tenantId).concat([JSON.stringify(a.dependencies), a.archivedAt, a.reason]),
        );
        if (res.rowCount === 0) skipped.push({ jobId: a.job.id, reason: IMPORT_SKIP.archived });
        else imported.push(a.job.id);
      }
      const byState: Record<string, number> = {};
      for (const a of items) if (imported.includes(a.job.id)) byState[a.job.state] = (byState[a.job.state] ?? 0) + 1;
      await this.log.addMetricSamples(tx, { samples: labelledSamples(METRICS.archiveSize, this.tenantId, "state", byState), maxQueues: 0 });
      const queues = [...new Set(items.map((a) => a.job.queue))].sort();
      const entry = batchEntry({ audit, auditIfEmpty: true }, items.length, { imported: imported.length, skipped: skipped.length, queues: queues.slice(0, 50), queueCount: queues.length });
      if (entry) await this.writeAudit(tx, entry);
      return { imported, skipped };
    });
  }

  /**
   * Index seeks and ranges only: the tenant's queues with jobs (a loose scan of
   * idx_jobs_queue_state), with archived jobs (of idx_job_archive_queue) or with stored settings;
   * per queue, one statement: the counts by state, the archive's size, and the oldest finished and
   * dead jobs (a seek each on idx_jobs_retention).
   */
  async retentionUsage(queue: string | undefined): Promise<QueueRetentionUsage[]> {
    let queues: string[];
    if (queue !== undefined) queues = [queue];
    else {
      queues = (
        await this.db.query<{ queue: string }>(
          `WITH RECURSIVE jq AS (
             (SELECT j.queue FROM ${this.t.jobs} j WHERE j.tenant_id = $1 ORDER BY j.queue LIMIT 1)
             UNION ALL
             SELECT n.queue FROM jq CROSS JOIN LATERAL (SELECT j.queue FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue > jq.queue ORDER BY j.queue LIMIT 1) n),
           aq AS (
             (SELECT a.queue FROM ${this.t.archive} a WHERE a.tenant_id = $1 ORDER BY a.queue LIMIT 1)
             UNION ALL
             SELECT n.queue FROM aq CROSS JOIN LATERAL (SELECT a.queue FROM ${this.t.archive} a WHERE a.tenant_id = $1 AND a.queue > aq.queue ORDER BY a.queue LIMIT 1) n)
           SELECT queue FROM jq UNION SELECT queue FROM aq UNION SELECT q.name FROM ${this.t.queues} q WHERE q.tenant_id = $1
           ORDER BY queue`,
          [this.tenantId],
        )
      ).rows.map((r) => r.queue);
    }
    const out: QueueRetentionUsage[] = [];
    for (const q of queues) {
      const oldest = (state: FinishedGroupState) =>
        `(SELECT min(j.finished_at) FROM ${this.t.jobs} j WHERE j.tenant_id = $1 AND j.queue = $2 AND j.state = '${state}' AND j.state IN ('completed', 'cancelled', 'dead', 'expired'))`;
      const row = (
        await this.db.query<{ counts: Record<string, string> | null; archived: string; completed: string | null; cancelled: string | null; expired: string | null; dead: string | null }>(
          `SELECT (SELECT json_object_agg(state, n) FROM (SELECT state, count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 GROUP BY state) c) AS counts,
                  (SELECT count(*) FROM ${this.t.archive} WHERE tenant_id = $1 AND queue = $2) AS archived,
                  ${oldest("completed")} AS completed, ${oldest("cancelled")} AS cancelled, ${oldest("expired")} AS expired, ${oldest("dead")} AS dead`,
          [this.tenantId, q],
        )
      ).rows[0]!;
      const counts = emptyCounts();
      for (const [state, n] of Object.entries(row.counts ?? {})) counts[state as JobState] = Number(n);
      const finished = [row.completed, row.cancelled, row.expired].filter((t) => t !== null).map(Number);
      out.push({
        queue: q,
        counts,
        archived: Number(row.archived),
        oldestFinishedAt: finished.length === 0 ? null : Math.min(...finished),
        oldestDeadAt: row.dead === null ? null : Number(row.dead),
      });
    }
    return out;
  }

  // ---------------------------------------------------------------------------------------------
  // Concurrency group limits (docs/concurrency-groups.md). A change takes the queue's lock
  // exclusively, as claims of a queue with group limits do.

  /**
   * Under the queue's lock, exclusively: claims in flight finish first, and every claim after this
   * commits sees the new limit. The limit before is read under it (a new statement), then
   * one upsert (the limit is replaced in place, keeping its createdAt), the audit entry, and the
   * event, with a wake-up of the queue's workers if the limit was raised.
   */
  async setGroupLimit(queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate> {
    checkGroupLimit(queue, concurrencyKey, limit);
    return this.db.transaction(async (tx) => {
      await this.lockQueue(tx, queue, true);
      const old = (
        await tx.query(`SELECT * FROM ${this.t.groupLimits} WHERE tenant_id = $1 AND queue = $2 AND concurrency_key = $3`, [this.tenantId, queue, concurrencyKey])
      ).rows[0];
      const before = old ? toGroupLimit(old) : undefined;
      const row = (
        await tx.query(
          `INSERT INTO ${this.t.groupLimits} (queue, concurrency_key, max_active, created_at, updated_at, tenant_id) VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (tenant_id, queue, concurrency_key) DO UPDATE SET max_active = excluded.max_active, updated_at = excluded.updated_at
           RETURNING *`,
          [queue, concurrencyKey, limit, now, now, this.tenantId],
        )
      ).rows[0]!;
      const after = toGroupLimit(row);
      if (audit) await this.writeAudit(tx, { ...audit, details: groupLimitDetail(concurrencyKey, before, after) });
      const t: Transition = { kind: "group-limit-set", before, after, at: now };
      return { before, after, events: await this.recordEvents(tx, t, { wake: this.payloads(groupLimitFrees(t) ? [queue] : []) }) };
    });
  }

  async getGroupLimit(queue: string, concurrencyKey: string): Promise<GroupLimit | undefined> {
    const row = (
      await this.db.query(`SELECT * FROM ${this.t.groupLimits} WHERE tenant_id = $1 AND queue = $2 AND concurrency_key = $3`, [this.tenantId, queue, concurrencyKey])
    ).rows[0];
    return row ? toGroupLimit(row) : undefined;
  }

  /** Through the primary key (tenant_id, queue, concurrency_key), in its order (COLLATE "C": byte order, as in SQLite). */
  async listGroupLimits(filter: GroupLimitFilter = {}): Promise<Page<GroupLimit>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const after = parseGroupLimitCursor(filter.cursor);
    const rows = (
      await this.db.query(
        `SELECT * FROM ${this.t.groupLimits}
          WHERE tenant_id = $1 AND ($2::text IS NULL OR queue = $2) AND ($3::text IS NULL OR (queue, concurrency_key) > ($3, $4::text))
          ORDER BY queue, concurrency_key LIMIT $5`,
        [this.tenantId, filter.queue ?? null, after?.[0] ?? null, after?.[1] ?? null, limit + 1],
      )
    ).rows;
    const items = rows.slice(0, limit).map(toGroupLimit);
    return { items, nextCursor: rows.length > limit ? groupLimitCursor(items[items.length - 1]!) : null };
  }

  /** As SqliteTenantStore.heldGroups: one statement, through the groups' indexes only. */
  async heldGroups(queue: string, opts: { limit?: number; countCap?: number } = {}): Promise<HeldBack> {
    const { limit, countCap } = heldBounds(opts);
    const rows = (
      await this.db.query(
        `SELECT f.concurrency_key, f.max_active, f.active,
                (SELECT count(*) FROM (SELECT 1 FROM ${this.t.jobs} w
                   WHERE w.tenant_id = $1 AND w.queue = $2 AND w.concurrency_key = f.concurrency_key
                     AND w.concurrency_key IS NOT NULL AND w.state = 'waiting' LIMIT $3) capped) AS waiting
           FROM (SELECT g.concurrency_key, g.max_active, x.active
                   FROM (SELECT r.concurrency_key, count(*) AS active FROM ${this.t.jobs} r
                          WHERE r.tenant_id = $1 AND r.queue = $2 AND r.concurrency_key IS NOT NULL AND r.state = 'active'
                          GROUP BY r.concurrency_key) x
                   JOIN ${this.t.groupLimits} g ON g.tenant_id = $1 AND g.queue = $2 AND g.concurrency_key = x.concurrency_key
                  WHERE x.active >= g.max_active
                  ORDER BY g.concurrency_key LIMIT $4) f
          ORDER BY f.concurrency_key`,
        [this.tenantId, queue, countCap, limit + 1],
      )
    ).rows;
    return { queue, groups: rows.slice(0, limit).map((r) => toHeldGroup(r, countCap)), truncated: rows.length > limit };
  }

  /** As SqliteTenantStore.groupGauges: one bounded statement, and a bounded count of the limits. */
  async groupGauges(opts: { limit: number; countCap: number }): Promise<GroupGauges> {
    const { limit, countCap } = gaugeBounds(opts);
    const rows = (
      await this.db.query(
        `SELECT c.queue, c.concurrency_key, c.max_active,
                (SELECT count(*) FROM ${this.t.jobs} a
                  WHERE a.tenant_id = $1 AND a.queue = c.queue AND a.concurrency_key = c.concurrency_key
                    AND a.concurrency_key IS NOT NULL AND a.state = 'active') AS active,
                (SELECT count(*) FROM (SELECT 1 FROM ${this.t.jobs} w
                  WHERE w.tenant_id = $1 AND w.queue = c.queue AND w.concurrency_key = c.concurrency_key
                    AND w.concurrency_key IS NOT NULL AND w.state = 'waiting' LIMIT $2) capped) AS waiting
           FROM (SELECT u.queue, u.concurrency_key, u.max_active, max(u.is_full) AS is_full
                   FROM ((SELECT g.queue, g.concurrency_key, g.max_active, 1 AS is_full
                            FROM (SELECT r.queue, r.concurrency_key, count(*) AS active FROM ${this.t.jobs} r
                                   WHERE r.tenant_id = $1 AND r.concurrency_key IS NOT NULL AND r.state = 'active'
                                   GROUP BY r.queue, r.concurrency_key) x
                            JOIN ${this.t.groupLimits} g ON g.tenant_id = $1 AND g.queue = x.queue AND g.concurrency_key = x.concurrency_key
                           WHERE x.active >= g.max_active
                           ORDER BY g.queue, g.concurrency_key LIMIT $3)
                         UNION ALL
                         (SELECT l.queue, l.concurrency_key, l.max_active, 0 AS is_full FROM ${this.t.groupLimits} l
                           WHERE l.tenant_id = $1 ORDER BY l.queue, l.concurrency_key LIMIT $3)) u
                  GROUP BY u.queue, u.concurrency_key, u.max_active
                  ORDER BY is_full DESC, u.queue, u.concurrency_key LIMIT $3) c
          ORDER BY c.queue, c.concurrency_key`,
        [this.tenantId, countCap, limit],
      )
    ).rows;
    const more = Number(
      (await this.db.query<{ n: number }>(`SELECT count(*) AS n FROM (SELECT 1 FROM ${this.t.groupLimits} WHERE tenant_id = $1 LIMIT $2) l`, [this.tenantId, limit + 1])).rows[0]!.n,
    );
    return { groups: rows.map(toGroupGauge), truncated: more > rows.length };
  }

  async countGroupActive(queue: string, concurrencyKey: string): Promise<number> {
    const row = (
      await this.db.query<{ n: number }>(
        `SELECT count(*) AS n FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND concurrency_key = $3 AND concurrency_key IS NOT NULL AND state = 'active'`,
        [this.tenantId, queue, concurrencyKey],
      )
    ).rows[0]!;
    return Number(row.n);
  }

  /** The claim index (idx_jobs_claim), in claim order, at most cap + 1 entries (see TenantStore.waitingAhead). */
  async waitingAhead(job: Pick<Job, "id" | "queue">, now: number, cap: number): Promise<{ ahead: number; capped: boolean }> {
    const ids = (
      await this.db.query<{ id: string }>(
        `SELECT id FROM ${this.t.jobs} WHERE tenant_id = $1 AND queue = $2 AND state = 'waiting' AND run_at <= $3
          ORDER BY priority DESC, run_at, id LIMIT $4`,
        [this.tenantId, job.queue, now, cap + 1],
      )
    ).rows.map((r) => r.id);
    return positionIn(ids, job.id, cap);
  }

  /** Under the queue's lock, exclusively, like setGroupLimit; the queue's workers are woken. */
  async deleteGroupLimit(queue: string, concurrencyKey: string, now: number, audit?: AuditInput): Promise<GroupLimitRemoval> {
    return this.db.transaction(async (tx) => {
      await this.lockQueue(tx, queue, true);
      const row = (
        await tx.query(`DELETE FROM ${this.t.groupLimits} WHERE tenant_id = $1 AND queue = $2 AND concurrency_key = $3 RETURNING *`, [this.tenantId, queue, concurrencyKey])
      ).rows[0];
      if (!row) return { removed: undefined, events: [] };
      const removed = toGroupLimit(row);
      if (audit) await this.writeAudit(tx, { ...audit, details: groupLimitDetail(concurrencyKey, removed, undefined) });
      return { removed, events: await this.recordEvents(tx, { kind: "group-limit-delete", removed, at: now }, { wake: this.payloads([queue]) }) };
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Circuit breakers

  async getBreaker(queue: string): Promise<BreakerState | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.breakers} WHERE tenant_id = $1 AND queue = $2`, [this.tenantId, queue])).rows[0];
    return row ? toBreakerState(row) : undefined;
  }

  /** The breaker's state row, locked until the transaction ends; undefined if there is none. */
  private async lockedBreaker(tx: Queryable, queue: string): Promise<BreakerState | undefined> {
    const row = (await tx.query(`SELECT * FROM ${this.t.breakers} WHERE tenant_id = $1 AND queue = $2 FOR UPDATE`, [this.tenantId, queue])).rows[0];
    return row ? toBreakerState(row) : undefined;
  }

  /** Insert or replace a breaker's state row. */
  private async writeBreaker(tx: Queryable, state: BreakerState): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.breakers} (tenant_id, ${BREAKER_STATE_COLUMNS.join(", ")}) VALUES ($1, ${BREAKER_STATE_COLUMNS.map((_, i) => `$${i + 2}`).join(", ")})
       ON CONFLICT (tenant_id, queue) DO UPDATE SET ${BREAKER_STATE_COLUMNS.filter((c) => c !== "queue").map((c) => `${c} = EXCLUDED.${c}`).join(", ")}`,
      [this.tenantId, ...breakerStateValues(state)],
    );
  }

  /**
   * Count a finished attempt for its queue's circuit breaker (decideBreaker), in the transition's
   * transaction, after its job rows: the state row is locked first, so outcomes in other
   * transactions wait for this one and then see its write (no count is lost, and one trip or close
   * is decided once); then the settings are read in a new statement, so a change of them (the
   * breaker turned off, its row deleted) that committed while this waited is seen. A breaker with
   * no state row (imported) is closed, counting every job: the row is inserted (unless another
   * transaction just did) and then locked like any other. A probe's outcome is added to
   * conveyor_breaker_probes_total in the same transaction.
   */
  private async countForBreaker(tx: Queryable, job: Job, outcome: BreakerOutcome, now: number, opts: TransitionOptions): Promise<BreakerChange | undefined> {
    let state = await this.lockedBreaker(tx, job.queue);
    const q = (await tx.query(`SELECT ${Object.values(BREAKER_COLUMNS).join(", ")} FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, job.queue])).rows[0];
    const settings = q ? toBreakerSettings(q) : null;
    if (!settings) return undefined;
    if (!state) {
      const fresh = closedBreaker(job.queue, now, 0);
      await tx.query(
        `INSERT INTO ${this.t.breakers} (tenant_id, ${BREAKER_STATE_COLUMNS.join(", ")}) VALUES ($1, ${BREAKER_STATE_COLUMNS.map((_, i) => `$${i + 2}`).join(", ")})
         ON CONFLICT (tenant_id, queue) DO NOTHING`,
        [this.tenantId, ...breakerStateValues(fresh)],
      );
      state = await this.lockedBreaker(tx, job.queue);
      if (!state) return undefined;
    }
    const next = breakerDecision(settings, state, outcome, job.startedAt, now);
    if (!next) return undefined;
    await this.writeBreaker(tx, next.state);
    // A probe's outcome: conveyor_breaker_probes_total, in this transaction (after the state row:
    // the last lock, a metric_samples row no other kind of transaction writes).
    if (next.probe) await this.log.addMetricSamples(tx, { samples: [probeSample(this.tenantId, job.queue, next.probe)], maxQueues: opts.metricsMaxQueues ?? DEFAULT_MAX_QUEUE_LABELS });
    return next.change ?? undefined;
  }

  // ---------------------------------------------------------------------------------------------
  // Webhooks

  async insertWebhook(w: Unscoped<Webhook>, audit?: AuditInput): Promise<void> {
    checkOwnTenant(w, this.tenantId, `webhook ${w.id}`);
    checkStorableTagFilter(w);
    await this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, ["maxWebhooks"]);
      await tx.query(
        `INSERT INTO ${this.t.webhooks} (id, url, secret, events, queues, tags, tag_match, enabled, created_at, previous_secret, previous_secret_expires_at, tenant_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
        [
          w.id,
          w.url,
          w.secret,
          JSON.stringify(w.events),
          JSON.stringify(w.queues),
          JSON.stringify(w.tags ?? []),
          w.tagMatch ?? "all",
          w.enabled,
          w.createdAt,
          w.previousSecret ?? null,
          w.previousSecretExpiresAt ?? null,
          this.tenantId,
        ],
      );
      await this.enforce(tx, quotas, ["maxWebhooks"], w.createdAt);
      // Its cursor, after the last position given: it is sent only what happens from now on.
      await tx.query(
        `INSERT INTO ${this.t.consumers} (tenant_id, name, position, updated_at) SELECT $1, $2, ${this.log.lastPositionSql}, $3 ON CONFLICT (tenant_id, name) DO NOTHING`,
        [this.tenantId, webhookConsumer(w.id), w.createdAt],
      );
      if (audit) await this.writeAudit(tx, audit);
    });
  }

  async rotateWebhookSecret(id: string, secret: string, previousExpiresAt: number | null, audit?: AuditInput): Promise<Webhook | undefined> {
    return this.db.transaction(async (tx) => {
      // One statement: SET reads the row's secret as it is when the UPDATE applies to it (after any
      // concurrent rotation has committed), so the secret kept as "previous" is the one replaced.
      const row = (
        await tx.query(
          `UPDATE ${this.t.webhooks} SET previous_secret = CASE WHEN $1::bigint IS NULL THEN NULL ELSE secret END,
                  previous_secret_expires_at = $1, secret = $2
            WHERE id = $3 AND tenant_id = $4 RETURNING *`,
          [previousExpiresAt, secret, id, this.tenantId],
        )
      ).rows[0];
      if (row && audit) await this.writeAudit(tx, audit);
      return row ? toWebhook(row) : undefined;
    });
  }

  async listWebhooks(): Promise<Webhook[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.webhooks} WHERE tenant_id = $1 ORDER BY created_at, id`, [this.tenantId])).rows.map(toWebhook);
  }

  async getWebhook(id: string): Promise<Webhook | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.webhooks} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rows[0];
    return row ? toWebhook(row) : undefined;
  }

  async deleteWebhook(id: string, audit?: AuditInput): Promise<boolean> {
    return this.db.transaction(async (tx) => {
      const deleted = (await tx.query(`DELETE FROM ${this.t.webhooks} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rowCount > 0;
      await tx.query(`DELETE FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, webhookConsumer(id)]);
      return this.audited(tx, deleted, audit);
    });
  }

  async getDelivery(webhookId: string, deliveryId: string): Promise<WebhookDelivery | undefined> {
    const row = (
      await this.db.query(
        `SELECT d.* FROM ${this.t.deliveries} d JOIN ${this.t.webhooks} w ON w.id = d.webhook_id
          WHERE d.webhook_id = $1 AND d.id = $2 AND w.tenant_id = $3`,
        [webhookId, deliveryId, this.tenantId],
      )
    ).rows[0];
    return row ? toDelivery(row) : undefined;
  }

  async finishDelivery(d: WebhookDelivery, leaseToken: string, metrics?: MetricIncrements): Promise<boolean> {
    const update = `UPDATE ${this.t.deliveries} SET status = $1, last_status_code = $2, last_error = $3, next_attempt_at = $4, updated_at = $5,
              lease_token = NULL, lease_expires_at = NULL
        WHERE id = $6 AND lease_token = $7 AND status = 'pending' AND webhook_id IN (SELECT id FROM ${this.t.webhooks} WHERE tenant_id = $8)`;
    const params = [d.status, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.updatedAt, d.id, leaseToken, this.tenantId];
    if (!metrics || metrics.samples.length === 0) return (await this.db.query(update, params)).rowCount > 0;
    return this.db.transaction(async (tx) => {
      const done = (await tx.query(update, params)).rowCount > 0;
      if (done) await this.log.addMetricSamples(tx, metrics);
      return done;
    });
  }

  // ---------------------------------------------------------------------------------------------
  // The event log, this tenant's events

  listEvents(opts: { after?: number; limit?: number } = {}): Promise<StoredEvent[]> {
    return this.log.listEvents(this.tenantId, opts);
  }

  lastEventPosition(): Promise<number> {
    return this.log.lastPosition();
  }

  registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    return this.log.registerConsumer(this.tenantId, name, from, now);
  }

  listConsumers(): Promise<EventConsumer[]> {
    return this.log.listConsumers(this.tenantId);
  }

  async deleteConsumer(name: string): Promise<boolean> {
    return (await this.db.query(`DELETE FROM ${this.t.consumers} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, name])).rowCount > 0;
  }

  consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.log.consumeEvents(this.tenantId, name, limit, handle, now);
  }

  listMetricSamples(): Promise<MetricSample[]> {
    return this.log.listMetricSamples(this.tenantId);
  }

  async countDeliveries(): Promise<Record<string, number>> {
    const rows = (
      await this.db.query<{ status: string; n: number }>(
        `SELECT d.status, count(*) AS n FROM ${this.t.deliveries} d JOIN ${this.t.webhooks} w ON w.id = d.webhook_id WHERE w.tenant_id = $1 GROUP BY d.status`,
        [this.tenantId],
      )
    ).rows;
    return Object.fromEntries(rows.map((r) => [r.status, Number(r.n)]));
  }

  async insertDelivery(d: WebhookDelivery): Promise<void> {
    await this.insertDeliveryRow(this.db, d);
  }

  private insertDeliveryRow(q: Queryable, d: WebhookDelivery): Promise<void> {
    return this.log.insertDeliveryRow(q, d, this.tenantId);
  }

  async updateDelivery(d: WebhookDelivery): Promise<void> {
    await this.db.query(
      `UPDATE ${this.t.deliveries} SET status = $1, attempts = $2, last_status_code = $3, last_error = $4, next_attempt_at = $5, updated_at = $6
        WHERE id = $7 AND webhook_id IN (SELECT id FROM ${this.t.webhooks} WHERE tenant_id = $8)`,
      [d.status, d.attempts, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.updatedAt, d.id, this.tenantId],
    );
  }

  async listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]> {
    return (
      await this.db.query(
        `SELECT d.* FROM ${this.t.deliveries} d JOIN ${this.t.webhooks} w ON w.id = d.webhook_id
          WHERE d.webhook_id = $1 AND w.tenant_id = $2 ORDER BY d.created_at DESC, d.id DESC LIMIT $3`,
        [webhookId, this.tenantId, limit],
      )
    ).rows.map(toDelivery);
  }

  // ---------------------------------------------------------------------------------------------
  // API tokens

  async insertToken(t: Unscoped<ApiToken>, audit?: AuditInput): Promise<void> {
    await this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, ["maxTokens"]);
      await this.insertTokenRow(tx, t);
      await this.enforce(tx, quotas, ["maxTokens"], t.createdAt);
      if (audit) await this.writeAudit(tx, audit);
    });
  }

  private async insertTokenRow(q: Queryable, t: Unscoped<ApiToken>): Promise<void> {
    checkOwnTenant(t, this.tenantId, `token ${t.id}`);
    await q.query(
      `INSERT INTO ${this.t.tokens} (id, name, hash, scopes, created_at, last_used_at, revoked_at, expires_at, replaced_by, tenant_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
      [t.id, t.name, t.hash, JSON.stringify(t.scopes), t.createdAt, t.lastUsedAt, t.revokedAt, t.expiresAt ?? null, t.replacedBy ?? null, this.tenantId],
    );
  }

  /**
   * The conditional UPDATE takes the old token's row lock: a second rotation at the same moment
   * waits, then re-checks `replaced_by IS NULL` against the committed row and changes nothing.
   */
  async rotateToken(id: string, replacement: Unscoped<ApiToken>, expiresAt: number, now: number, audit?: AuditInput): Promise<boolean> {
    return this.db.transaction(async (tx) => {
      const res = await tx.query(
        `UPDATE ${this.t.tokens} SET replaced_by = $1,
                expires_at = CASE WHEN expires_at IS NULL OR expires_at > $2 THEN $2 ELSE expires_at END
          WHERE id = $3 AND tenant_id = $5 AND revoked_at IS NULL AND replaced_by IS NULL AND (expires_at IS NULL OR expires_at > $4)`,
        [replacement.id, expiresAt, id, now, this.tenantId],
      );
      if (res.rowCount === 0) return false;
      // A replacement, not a new token: not held to maxTokens.
      await this.insertTokenRow(tx, replacement);
      return this.audited(tx, true, audit);
    });
  }

  async listTokens(): Promise<ApiToken[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.tokens} WHERE tenant_id = $1 ORDER BY created_at, id`, [this.tenantId])).rows.map(toToken);
  }

  async revokeToken(id: string, now: number, audit?: AuditInput): Promise<boolean> {
    return this.db.transaction(async (tx) =>
      this.audited(
        tx,
        (await tx.query(`UPDATE ${this.t.tokens} SET revoked_at = $1 WHERE id = $2 AND tenant_id = $3 AND revoked_at IS NULL`, [now, id, this.tenantId])).rowCount > 0,
        audit,
      ),
    );
  }

  async touchToken(id: string, now: number): Promise<void> {
    await this.db.query(`UPDATE ${this.t.tokens} SET last_used_at = $1 WHERE id = $2 AND tenant_id = $3`, [now, id, this.tenantId]);
  }

  // ---------------------------------------------------------------------------------------------
  // Flows

  /**
   * Cancel every unfinished job of a flow directly (so none is instead cancelled or released by
   * its dependency's cancellation), then settle their dependents outside the flow. The flow's
   * jobs are locked first, in id order.
   */
  async cancelFlow(flowId: string, now: number): Promise<FlowCancellation | undefined> {
    return this.db.transaction(async (tx) => {
      const jobs = (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE flow_id = $1 AND tenant_id = $2 ORDER BY id FOR UPDATE`, [flowId, this.tenantId])).rows.map(toJob);
      if (jobs.length === 0) return undefined;
      const cancelled: JobTransition[] = [];
      for (const job of jobs.filter((j) => UNFINISHED_STATES.includes(j.state))) {
        const row = (
          await tx.query(
            `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
              WHERE id = $2 AND tenant_id = $3 RETURNING *`,
            [now, job.id, this.tenantId],
          )
        ).rows[0]!;
        await this.insertEvent(tx, job.id, "cancelled", { previousState: job.state, flowId }, now);
        cancelled.push({ job: toJob(row), from: job.state, cause: null });
      }
      const dependents: JobTransition[] = [];
      for (const t of cancelled) dependents.push(...(await this.settleDependents(tx, t.job.id, now)));
      const flowOutcomes: FlowOutcome[] = [];
      if (cancelled.length > 0) {
        await this.lockFlow(tx, flowId);
        const own = await this.insertFlowOutcome(tx, flowId, "flow.failed", "cancelled", null, now);
        if (own) flowOutcomes.push(own);
      }
      // Dependents outside the flow may have finished their own flows.
      flowOutcomes.push(...(await this.recordFlowOutcomes(tx, dependents.map((t) => t.job), now)));
      const freed = await Promise.all(cancelled.filter((t) => t.from === "active").map((t) => this.queuesToWake(tx, [], t.job)));
      await this.wake(tx, [...(await this.queuesToWake(tx, dependents.map((t) => t.job))), ...freed.flat()]);
      const events = await this.recordEvents(tx, { kind: "cancel-flow", jobs: cancelled, dependents, flowOutcomes, at: now });
      return { jobs: cancelled, dependents, flowOutcomes, events };
    });
  }

  async listFlowJobs(flowId: string): Promise<Job[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.jobs} WHERE flow_id = $1 AND tenant_id = $2 ORDER BY id`, [flowId, this.tenantId])).rows.map(toJob);
  }

  async listFlowDependencies(flowId: string): Promise<DependencyEdge[]> {
    const rows = (
      await this.db.query<{ child_id: string; parent_id: string; on_failure: FailurePolicy }>(
        `SELECT d.child_id, d.parent_id, d.on_failure FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
          WHERE c.flow_id = $1 AND d.tenant_id = $2 ORDER BY d.child_id, d.parent_id`,
        [flowId, this.tenantId],
      )
    ).rows;
    return rows.map((r) => ({ childId: r.child_id, parentId: r.parent_id, onFailure: r.on_failure }));
  }

  async getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.flowEvents} WHERE flow_id = $1 AND tenant_id = $2`, [flowId, this.tenantId])).rows[0];
    return row ? toFlowOutcome(row) : undefined;
  }

  // ---------------------------------------------------------------------------------------------
  // Dependencies (reads)

  async listDependencies(jobId: string): Promise<Dependency[]> {
    const rows = (
      await this.db.query<{ parent_id: string; on_failure: FailurePolicy }>(`SELECT parent_id, on_failure FROM ${this.t.deps} WHERE child_id = $1 AND tenant_id = $2 ORDER BY parent_id`, [
        jobId,
        this.tenantId,
      ])
    ).rows;
    return rows.map((r) => ({ jobId: r.parent_id, onFailure: r.on_failure }));
  }

  async listDependencyJobs(jobId: string, opts: { after?: string; limit?: number; visibleOnly?: boolean } = {}): Promise<LinkedJob[]> {
    const rows = (
      await this.db.query(
        `SELECT d.on_failure AS edge_on_failure, p.* FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
          WHERE d.child_id = $1 AND d.tenant_id = $5 AND ($2::text IS NULL OR d.parent_id > $2)
            AND (NOT $3 OR d.on_failure <> 'ignore' OR p.state NOT IN (${FAILED_SQL}))
          ORDER BY d.parent_id LIMIT $4`,
        [jobId, opts.after ?? null, opts.visibleOnly ?? false, opts.limit ?? null, this.tenantId],
      )
    ).rows;
    return rows.map((r) => ({ onFailure: r.edge_on_failure as FailurePolicy, job: toJob(r) }));
  }

  async listDependentJobs(jobId: string, page: { cursor?: string; limit?: number }): Promise<Page<LinkedJob>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = (
      await this.db.query(
        `SELECT d.on_failure AS edge_on_failure, c.* FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
          WHERE d.parent_id = $1 AND d.tenant_id = $4 AND ($2::text IS NULL OR d.child_id < $2)
          ORDER BY d.child_id DESC LIMIT $3`,
        [jobId, page.cursor ?? null, limit + 1, this.tenantId],
      )
    ).rows;
    const items = rows.slice(0, limit).map((r) => ({ onFailure: r.edge_on_failure as FailurePolicy, job: toJob(r) }));
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.job.id : null };
  }

  // ---------------------------------------------------------------------------------------------
  // Schedules

  async insertSchedule(s: Unscoped<Schedule>, audit?: AuditInput): Promise<void> {
    checkStorableScheduleKey(s.concurrencyKey);
    checkTagList(s.tags, `schedule ${s.id}`);
    await this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, ["maxSchedules"]);
      try {
        await this.insertScheduleRow(tx, s);
      } catch (err) {
        throw nameTaken(err, s.name);
      }
      await this.enforce(tx, quotas, ["maxSchedules"], s.createdAt);
      if (audit) await this.writeAudit(tx, audit);
    });
  }

  /**
   * Run a write that may give a schedule a name another one has, turning the unique constraint's
   * refusal into a ConflictError: two creates (or renames) racing both pass any earlier check.
   */
  private async scheduleNameFree<T>(name: string, write: () => Promise<T>): Promise<T> {
    try {
      return await write();
    } catch (err) {
      throw nameTaken(err, name);
    }
  }

  private async insertScheduleRow(q: Queryable, s: Unscoped<Schedule>): Promise<void> {
    checkOwnTenant(s, this.tenantId, `schedule ${s.id}`);
    await q.query(
      `INSERT INTO ${this.t.schedules} (id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at, tenant_id, concurrency_key, tags)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`,
      [s.id, s.name, s.queue, s.jobName, JSON.stringify(s.payload ?? null), s.cron, s.timezone, s.enabled, s.overlap, s.nextRunAt, s.lastRunAt, s.lastJobId, s.createdAt, s.updatedAt, this.tenantId, s.concurrencyKey ?? null, JSON.stringify(s.tags ?? [])],
    );
  }

  /** Only the given columns, in one UPDATE, so an edit and a tick never undo each other. */
  async updateSchedule(id: string, patch: SchedulePatch, audit?: AuditInput): Promise<boolean> {
    checkStorableScheduleKey(patch.concurrencyKey);
    if (patch.tags !== undefined) checkTagList(patch.tags, `schedule ${id}`);
    const sets: string[] = [];
    const params: unknown[] = [];
    for (const [key, value] of Object.entries(patch) as [keyof SchedulePatch, unknown][]) {
      if (value === undefined) continue;
      const column = SCHEDULE_COLUMNS[key];
      if (!column) throw new Error(`schedule has no column for ${String(key)}`);
      params.push(key === "payload" ? JSON.stringify(value ?? null) : key === "enabled" ? Boolean(value) : key === "tags" ? JSON.stringify(value ?? []) : value);
      sets.push(`${column} = $${params.length}`);
    }
    if (sets.length === 0) return (await this.getSchedule(id)) !== undefined;
    params.push(id, this.tenantId);
    return this.db.transaction(async (tx) =>
      this.audited(
        tx,
        await this.scheduleNameFree(
          String(patch.name),
          async () => (await tx.query(`UPDATE ${this.t.schedules} SET ${sets.join(", ")} WHERE id = $${params.length - 1} AND tenant_id = $${params.length}`, params)).rowCount > 0,
        ),
        audit,
      ),
    );
  }

  /**
   * The schedule row is locked FOR UPDATE, with the slot (and cron, timezone, enabled) in the
   * WHERE clause: a compare-and-set on next_run_at. A second scheduler firing the same slot
   * waits for the lock, and once the first has committed the row no longer matches (PostgreSQL
   * re-checks the condition on the latest version): stale. The overlap check, the insert and the
   * move to the next slot happen under the same lock, so no other fire can land in between.
   */
  async fireSchedule(p: FireScheduleParams): Promise<FireResult> {
    checkUnbatched([p.job]);
    p = { ...p, job: storableJob(p.job) };
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const row = (
        await tx.query<{ overlap: string }>(
          `SELECT overlap FROM ${this.t.schedules} WHERE id = $1 AND enabled AND next_run_at = $2 AND cron = $3 AND timezone = $4 AND tenant_id = $5 FOR UPDATE`,
          [p.scheduleId, p.slot, p.cron, p.timezone, this.tenantId],
        )
      ).rows[0];
      if (!row) return { outcome: "stale", events: [] };
      const skip =
        row.overlap === "skip" &&
        (await tx.query(`SELECT 1 FROM ${this.t.jobs} WHERE schedule_id = $1 AND tenant_id = $2 AND state IN (${UNFINISHED_SQL}) LIMIT 1`, [p.scheduleId, this.tenantId])).rows.length > 0;
      // At a job quota the slot is passed over (and the schedule moves on), rather than failing
      // every tick until there is room.
      const atQuota = !skip && (await this.atQuota(tx, quotas, JOB_QUOTAS, p.now));
      if (!skip && !atQuota) {
        await this.insertJobRow(tx, p.job);
        await this.insertEvent(tx, p.job.id, "enqueued", { state: p.job.state }, p.now);
        await this.wake(tx, await this.queuesToWake(tx, [p.job]));
      }
      // Only the timing columns: an edit made meanwhile to anything else is kept.
      await tx.query(
        `UPDATE ${this.t.schedules} SET last_run_at = $1, next_run_at = $2, updated_at = $3,
                last_job_id = CASE WHEN $4 THEN last_job_id ELSE $5 END
          WHERE id = $6 AND tenant_id = $7`,
        [p.slot, p.nextRunAt, p.now, skip || atQuota, p.job.id, p.scheduleId, this.tenantId],
      );
      if (skip) return { outcome: "skipped", events: [] };
      if (atQuota) return { outcome: "quota", events: [] };
      return { outcome: "fired", events: await this.recordEvents(tx, { kind: "schedule-fire", scheduleId: p.scheduleId, job: { ...p.job, tenantId: this.tenantId }, at: p.now }) };
    });
  }

  async getSchedule(id: string): Promise<Schedule | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rows[0];
    return row ? toSchedule(row) : undefined;
  }

  async getScheduleByName(name: string): Promise<Schedule | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, name])).rows[0];
    return row ? toSchedule(row) : undefined;
  }

  async listSchedules(): Promise<Schedule[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE tenant_id = $1 ORDER BY name`, [this.tenantId])).rows.map(toSchedule);
  }

  async deleteSchedule(id: string, audit?: AuditInput): Promise<boolean> {
    return this.db.transaction(async (tx) =>
      this.audited(tx, (await tx.query(`DELETE FROM ${this.t.schedules} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rowCount > 0, audit),
    );
  }

  // ---------------------------------------------------------------------------------------------
  // Quotas, usage and the audit log

  /**
   * The first statement of every transaction a quota limits: the tenant's quotas, and, when one
   * of `names` is set, its tenants row locked FOR UPDATE until the transaction ends. Two writes
   * held to a quota then take turns: the second one's count (after its write) sees the first's
   * committed rows, so they can't both take the last slot. Without a quota set nothing is locked.
   * First, so that it is always the first lock taken (no deadlock with the other row locks).
   */
  private async quotaLock(tx: Queryable, names: QuotaName[], defaults?: QuotaDefaults): Promise<TenantQuotas> {
    const row = (await tx.query(`SELECT ${QUOTA_SELECT} FROM ${this.t.tenants} WHERE id = $1`, [this.tenantId])).rows[0];
    const q = effectiveQuotas(row ? toQuotas(row) : NO_QUOTAS, defaults);
    if (limitedQuotas(q, names).length === 0) return q;
    const locked = (await tx.query(`SELECT ${QUOTA_SELECT} FROM ${this.t.tenants} WHERE id = $1 FOR UPDATE`, [this.tenantId])).rows[0];
    return effectiveQuotas(locked ? toQuotas(locked) : NO_QUOTAS, defaults);
  }

  /** Fail the transaction (QuotaExceededError) if the tenant is now over one of `names`, its own writes counted. */
  private async enforce(tx: Queryable, q: TenantQuotas, names: QuotaName[], now: number): Promise<void> {
    for (const name of limitedQuotas(q, names)) overQuota(name, q[name]!, await this.count(tx, name, now, q[name]! + 1));
  }

  /**
   * Admission of something that doesn't itself raise a count (a restored job is finished): refused,
   * with enqueue's QuotaExceededError, while the tenant is at (or over) one of `names`.
   */
  private async admit(tx: Queryable, q: TenantQuotas, names: QuotaName[], now: number): Promise<void> {
    for (const name of limitedQuotas(q, names)) overQuota(name, q[name]!, (await this.count(tx, name, now, q[name]! + 1)) + 1);
  }

  /** Whether the tenant is at (or over) one of `names` already: one more would exceed it. */
  private async atQuota(tx: Queryable, q: TenantQuotas, names: QuotaName[], now: number): Promise<boolean> {
    for (const name of limitedQuotas(q, names)) if ((await this.count(tx, name, now, q[name]!)) >= q[name]!) return true;
    return false;
  }

  /** How much of a quota the tenant uses at `now`, through an index. With a cap, counting stops there. */
  private async count(q: Queryable, name: QuotaName, now: number, cap: number | null = null): Promise<number> {
    const n = (rows: { n: number }[]) => Number(rows[0]!.n);
    switch (name) {
      case "maxUnfinishedJobs":
        return n(
          (await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $1 AND state IN (${UNFINISHED_SQL}) LIMIT $2) c`, [this.tenantId, cap]))
            .rows,
        );
      case "maxEnqueuePerMinute":
        return n(
          (
            await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $1 AND created_at > $2 LIMIT $3) c`, [
              this.tenantId,
              now - ENQUEUE_RATE_WINDOW_MS,
              cap,
            ])
          ).rows,
        );
      case "maxSchedules":
        return n((await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.schedules} WHERE tenant_id = $1 LIMIT $2) c`, [this.tenantId, cap])).rows);
      case "maxWebhooks":
        return n((await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.webhooks} WHERE tenant_id = $1 LIMIT $2) c`, [this.tenantId, cap])).rows);
      case "maxOpenBatches":
        return n(
          (await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.batches} WHERE tenant_id = $1 AND state IN ('open', 'running') LIMIT $2) c`, [this.tenantId, cap])).rows,
        );
      case "maxJobsPerBatch":
        // Per batch: here, the largest open one (its own total is checked when jobs are added: fillBatch).
        return n(
          (
            await q.query<{ n: number }>(
              `SELECT COALESCE(max(jobs_blocked + jobs_delayed + jobs_waiting + jobs_active + jobs_completed + jobs_dead + jobs_cancelled + jobs_expired), 0)::bigint AS n
                 FROM ${this.t.batches} WHERE tenant_id = $1 AND state IN ('open', 'running')`,
              [this.tenantId],
            )
          ).rows,
        );
      case "maxTokens":
        return n(
          (
            await q.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.tokens} WHERE tenant_id = $1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > $2) LIMIT $3) c`,
              [this.tenantId, now, cap],
            )
          ).rows,
        );
      case "maxWorkers":
        // Through the index of active and draining workers (stale and left ones pile up).
        return n(
          (await q.query<{ n: number }>(`SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.workers} WHERE tenant_id = $1 AND state IN ('active', 'draining') LIMIT $2) c`, [this.tenantId, cap])).rows,
        );
      case "maxLabelsPerJob":
        throw new Error("maxLabelsPerJob limits each job, not a count");
    }
  }

  async usage(now: number): Promise<TenantUsage> {
    return {
      unfinishedJobs: await this.count(this.db, "maxUnfinishedJobs", now),
      schedules: await this.count(this.db, "maxSchedules", now),
      webhooks: await this.count(this.db, "maxWebhooks", now),
      tokens: await this.count(this.db, "maxTokens", now),
      enqueuesLastMinute: await this.count(this.db, "maxEnqueuePerMinute", now),
      openBatches: await this.count(this.db, "maxOpenBatches", now),
      largestOpenBatch: await this.count(this.db, "maxJobsPerBatch", now),
      workers: await this.count(this.db, "maxWorkers", now),
      ...(await this.deadlineUsage()),
    };
  }

  /** Expired jobs (idx_jobs_expired) and jobs that can still expire (idx_jobs_expiring), each only when there are some. */
  private async deadlineUsage(): Promise<Pick<TenantUsage, "expiredJobs" | "jobsWithDeadline" | "deadlineCountsCapped">> {
    // Each counted up to the cap: a bounded read (see deadlineUsageOf).
    const r = (
      await this.db.query<{ expired: number; with_deadline: number }>(
        `SELECT (SELECT count(*) FROM (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $1 AND state = 'expired' LIMIT $2) e) AS expired,
                (SELECT count(*) FROM (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $1 AND state IN (${EXPIRABLE_SQL}) AND expires_at IS NOT NULL LIMIT $2) d) AS with_deadline`,
        [this.tenantId, USAGE_COUNT_CAP + 1],
      )
    ).rows[0]!;
    return deadlineUsageOf(Number(r.expired), Number(r.with_deadline));
  }

  /** The audit entry of a change made in the caller's transaction. */
  private async writeAudit(tx: Queryable, a: AuditInput): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.audit} (tenant_id, actor_kind, token_id, action, target_id, at, request_id, changes, details) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [this.tenantId, a.actor.kind, a.actor.tokenId, a.action, a.targetId, a.at, a.actor.requestId, a.changes ? JSON.stringify(a.changes) : null, a.details === undefined ? null : JSON.stringify(a.details)],
    );
  }

  /** `changed`, after writing the audit entry if there is one and something changed. */
  private async audited(tx: Queryable, changed: boolean, audit: AuditInput | undefined): Promise<boolean> {
    if (changed && audit) await this.writeAudit(tx, audit);
    return changed;
  }

  async listAudit(page: { cursor?: string; limit?: number }): Promise<Page<AuditEntry>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = (
      await this.db.query(`SELECT * FROM ${this.t.audit} WHERE tenant_id = $1 AND id < $2 ORDER BY id DESC LIMIT $3`, [
        this.tenantId,
        auditCursor(page.cursor) ?? Number.MAX_SAFE_INTEGER,
        limit + 1,
      ])
    ).rows;
    const items = rows.slice(0, limit).map(toAuditEntry);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }
}

export interface ConnectOptions {
  schema?: string;
  poolSize?: number;
  /** How long to wait for a connection (to open, or to be free in the pool). */
  connectTimeoutMs?: number;
  /** statement_timeout of every connection; 0 or unset: no limit. */
  statementTimeoutMs?: number;
  /** idle_in_transaction_session_timeout of every connection; 0 or unset: no limit. */
  idleInTransactionTimeoutMs?: number;
  /** Errors of connections outside any call (a server restart, say). */
  onError?: (err: Error) => void;
  /** A transaction that runs again after a deadlock or serialization failure. */
  onRetry?: (err: unknown, attempt: number) => void;
  /** LISTEN/NOTIFY wake-ups (true by default); see PostgresStoreOptions.listen. */
  listen?: boolean;
  /** See PostgresStoreOptions.tenantCheckMs. */
  tenantCheckMs?: number;
}

/** Open a PostgresStore on a database URL, with a `pg` pool (`pg` is imported only now). */
export async function connectPostgresStore(url: string, options: ConnectOptions = {}): Promise<PostgresStore> {
  const schema = checkSchemaName(options.schema ?? DEFAULT_SCHEMA); // before connecting
  const { connectPg } = await import("./pg-db.js");
  const db = await connectPg(url, {
    poolSize: options.poolSize,
    connectTimeoutMs: options.connectTimeoutMs,
    statementTimeoutMs: options.statementTimeoutMs,
    idleInTransactionTimeoutMs: options.idleInTransactionTimeoutMs,
    onError: options.onError,
    onRetry: options.onRetry,
  });
  return new PostgresStore({ db, schema, listen: options.listen, tenantCheckMs: options.tenantCheckMs });
}

/** Rows as returned; exported for tests. */
export type { Row };

/** Quotas every job insert is held to. */
const JOB_QUOTAS: QuotaName[] = ["maxUnfinishedJobs", "maxEnqueuePerMinute"];

/** The latest creation time among jobs being written (the enqueue rate's "now"). */
function latest(jobs: { createdAt: number }[]): number {
  return jobs.reduce((t, j) => Math.max(t, j.createdAt), 0);
}

/** The schedule-name unique constraint's refusal as a ConflictError; any other error as it is. */
function nameTaken(err: unknown, name: string): unknown {
  if (sqlState(err) === "23505" && (err as { constraint?: string }).constraint === SCHEDULE_NAME_KEY) return new ConflictError(`schedule ${name} already exists`);
  return err;
}
