import { randomUUID } from "node:crypto";
import { DatabaseSync, type SQLInputValue, type StatementSync } from "node:sqlite";
import { ConflictError, NotFoundError, QuotaExceededError, ValidationError } from "../core/errors.js";
import { domainEventTenant, type DomainEvent, type RecordedEvent } from "../core/events.js";
import { capQueues, DEFAULT_MAX_QUEUE_LABELS, labelledSamples, METRICS, probeSample, type MetricSample } from "../metrics/fold.js";
import { DEFAULT_BREAKER_MAX_QUEUES } from "../core/breaker.js";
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
  FinishedGroupState,
  BreakerChange,
  BreakerState,
  ArchivedJob,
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
} from "../core/types.js";
import { BATCH_STATES, FINISHED_BATCH_STATES, MAX_TAG_CHANGES_PER_JOB, SYSTEM_ACTOR, UNFINISHED_STATES, WORKER_STATES, type BulkAction, type BulkFilter, type BulkSkipReason, type WorkerStatus } from "../core/types.js";
import { checkRegistryWorkerId } from "../util/validate.js";
import { queueHoursText } from "../core/hours.js";
import type { Json } from "../util/json.js";
import { jobId } from "../util/ids.js";
import { isDone, migrationStatus, runMigrations, type Migration, type MigrationState, type MigrationStatus } from "./migrate.js";
import { SQLITE_SCHEMA_MIGRATIONS, sqliteMigrations } from "./migrations.js";
import {
  nothingToRetry,
  batchJobRefused,
  batchOperationTooLarge,
  callbackHistory,
  batchCallbackJob,
  batchFinishEvents,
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
  errorText,
  decideChild,
  decideRelease,
  decideFlowVerdict,
  defaultQueue,
  dependencyAlreadyFailed,
  EventOutsideTransactionError,
  eventRow,
  eventsFor,
  mergeQueueRetention,
  mergeQueueSettings,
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
  toConsumer,
  toStoredEvent,
  checkSynchronous,
  type Transition,
  dependencyNotFound,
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
  str as s,
  toDelivery,
  toFlowOutcome,
  toJob,
  toJobEvent,
  toParentState,
  toQueue,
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
  toQuotas,
  limitedQuotas,
  overQuota,
  ENQUEUE_RATE_WINDOW_MS,
  toAuditEntry,
  auditCursor,
  checkQuotas,
  QUOTA_COLUMNS,
  checkGroupLimit,
  checkStorableScheduleKey,
  toGroupLimit,
  groupLimitDetail,
  groupLimitCursor,
  parseGroupLimitCursor,
  heldBounds,
  toHeldGroup,
  gaugeBounds,
  toGroupGauge,
  positionIn,
  JOB_LOG_CAP_SELECT,
  checkJobLogAppend,
  jobLogQuery,
  leaseKey,
  toJobLogAttempt,
  jobLogPageOf,
  type StoredJobLogInput,
  checkJobLogPruneLimits,
  pruneBatch,
  JOB_LOG_CAP_COLUMNS,
  toTenantJobLogCaps,
  toJobLogUsage,
} from "./shared.js";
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
  type QueuePatch,
  type QueueUpdate,
  type StoredEvent,
  type ReconcileResult,
  type JobTransition,
  type NewFlow,
  type NewJobEvent,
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
  tenantShare,
  webhookConsumer,
  Credential,
  type WorkerChange,
  type WorkerFilter,
  type WorkerRegisterOptions,
  type WorkerRelease,
  type WorkerSweep,
  type WorkerSweepParams,
} from "./store.js";
import { effectiveQuotas, isTenantId, JOB_LOG_CAP_NAMES, NO_JOB_LOG_CAPS, NO_QUOTAS, QUOTA_NAMES, USAGE_COUNT_CAP, type NewTenant, type QuotaDefaults, type QuotaName, type Tenant, type TenantId, type TenantJobLogCaps, type TenantQuotas, type TenantStatus, type TenantUsage } from "../core/tenant.js";
import { TenantGate } from "./tenant-gate.js";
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
} from "../core/job-logs.js";

type Row = Record<string, SQLInputValue>;

const SQLITE_BUSY = 5;
/** Extended result code of a UNIQUE (or PRIMARY KEY on a rowid table) constraint failure. */
const SQLITE_CONSTRAINT_UNIQUE = 2067;
/** Extended result code of a PRIMARY KEY constraint failure (a text key). */
const SQLITE_CONSTRAINT_PRIMARYKEY = 1555;

/**
 * A delivery (d) that claimDeliveries may lease; parameters: now, now, maxAttempts. Not behind an
 * earlier pending delivery of the same webhook and order key (the earlier one is being sent or
 * waiting for its retry: later events of the same job wait for it; a dead one doesn't hold them).
 */
const DUE_DELIVERY = `d.status = 'pending' AND COALESCE(d.next_attempt_at, 0) <= ?
  AND (d.lease_expires_at IS NULL OR d.lease_expires_at < ?) AND d.attempts < ?
  AND (d.order_key IS NULL OR NOT EXISTS (
    SELECT 1 FROM webhook_deliveries e
     WHERE e.webhook_id = d.webhook_id AND e.order_key = d.order_key AND e.seq < d.seq AND e.status = 'pending'))`;

/** A transition's result before its events are recorded. */
type Changed = Omit<TransitionResult, "events">;

/**
 * The tokens in a rate-limited queue's bucket at `?` (now), refilled from its settings: q is the
 * queue's row, b its rate_limit_buckets row (none: a full bucket). NULL for a queue without a
 * rate limit. Refill: elapsed time (never negative, so a clock behind refilled_at adds nothing)
 * times max / interval, capped at max. See docs/fairness.md.
 */
const BUCKET_TOKENS = `CASE WHEN q.rate_limit_max <= 0 OR q.rate_limit_interval_ms <= 0 THEN NULL
     WHEN b.tokens IS NULL THEN q.rate_limit_max
     ELSE min(q.rate_limit_max, b.tokens + max(0, ? - b.refilled_at) * 1.0 * q.rate_limit_max / q.rate_limit_interval_ms) END`;
/** job_archive's columns: a job row's (JOB_ROW_COLUMNS in shared.ts, spelled out so the SQL audit sees tenant_id), then the archive's own. */
const ARCHIVE_COLUMNS =
  "id, queue, name, payload, state, priority, attempts, max_attempts, backoff, timeout_ms, run_at, created_at, updated_at, started_at, finished_at, " +
  "worker_id, lease_token, lease_expires_at, progress, result, last_error, unique_key, schedule_id, flow_id, flow_key, terminated_by, tenant_id, traceparent, group_key, batch_id, required_labels, tags, " +
  "dependencies, archived_at, archive_reason";

const sqlList = (states: JobState[]) => states.map((st) => `'${st}'`).join(", ");
const UNFINISHED_SQL = sqlList(UNFINISHED_STATES);
const FAILED_SQL = sqlList(FAILED_STATES);
/** The states idx_jobs_expiring covers, written as its WHERE is, so that the planner can use it. */
const EXPIRABLE_SQL = sqlList(EXPIRABLE_STATES);
/** The finished states retention deletes (idx_jobs_finished's WHERE). */
const RETAINED_SQL = sqlList(FINISHED_RETAINED_STATES);
/**
 * In the statement that makes a job runnable: a relative deadline counted from its parameter (when
 * the job becomes runnable; NULL while it is blocked, which has no deadline yet), an absolute one
 * left as it is. See "Deadlines" in shared.ts.
 */
const DEADLINE_FROM = "expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at ELSE ? + expire_after_ms END";

export interface SqliteStoreOptions {
  /** Busy timeout for concurrent writers (other processes). */
  busyTimeoutMs?: number;
  /**
   * Open the file read-only, changing nothing (not even switching it to WAL): for looking at a
   * database, as `conveyor migrate --status` does. Every write fails.
   */
  readOnly?: boolean;
  /** How long a tenant seen active is trusted before its views check it again (ms; see tenant-gate.ts). */
  tenantCheckMs?: number;
}

/**
 * The connection, and what every statement goes through: a cache of prepared statements and the
 * write transaction. Shared by the store and every tenant view of it.
 */
class SqliteConnection {
  private statements = new Map<string, StatementSync>();
  /** True while tx() runs its function: the only time events may be written (recordEvents). */
  private writing = false;

  /** What this process's claims ran into (SystemStore.claimStats), counted by every tenant's view. */
  readonly claimStats: ClaimStats = newClaimStats();

  constructor(readonly db: DatabaseSync) {}

  stmt(sql: string): StatementSync {
    let s = this.statements.get(sql);
    if (!s) {
      s = this.db.prepare(sql);
      this.statements.set(sql, s);
    }
    return s;
  }

  run(sql: string, ...params: SQLInputValue[]) {
    return this.stmt(sql).run(...params);
  }

  get(sql: string, ...params: SQLInputValue[]): Row | undefined {
    return this.stmt(sql).get(...params) as Row | undefined;
  }

  all(sql: string, ...params: SQLInputValue[]): Row[] {
    return this.stmt(sql).all(...params) as Row[];
  }

  changed(sql: string, ...params: SQLInputValue[]): boolean {
    return Number(this.run(sql, ...params).changes) > 0;
  }

  /**
   * Run `fn` in a write transaction and return its result.
   *
   * BEGIN IMMEDIATE takes the database's write lock before the first read, so the transaction
   * reads the latest committed data and nothing can commit between its reads and its writes.
   * (With a deferred BEGIN, a transaction that reads and then writes fails with SQLITE_BUSY if
   * another connection committed in between; busy_timeout doesn't help with that.) Another
   * process's transaction waits for the lock, up to busy_timeout.
   *
   * `fn` must be synchronous. This connection is shared by every caller in the process, and an
   * await inside would let another caller's statements run inside this transaction.
   */
  tx<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.writing = true;
      let result: T;
      try {
        result = fn();
      } finally {
        this.writing = false;
      }
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // SQLite already rolled back; report the original error.
      }
      throw err;
    }
  }
  /**
   * Run `fn` under a savepoint of the transaction tx() holds: if it throws, its writes (events
   * included) are undone and the error is rethrown; the rest of the transaction goes on. Transaction
   * control lives here, with BEGIN and COMMIT, never in a tenant view's own SQL.
   */
  savepoint<T>(fn: () => T): T {
    this.db.exec("SAVEPOINT conveyor_step");
    try {
      const result = fn();
      this.db.exec("RELEASE conveyor_step");
      return result;
    } catch (err) {
      this.db.exec("ROLLBACK TO conveyor_step");
      this.db.exec("RELEASE conveyor_step");
      throw err;
    }
  }

  /** tx(), but rolled back at the end whatever `fn` does: it sees its own writes, and leaves nothing (a dry run). */
  txRolledBack<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.writing = true;
      try {
        return fn();
      } finally {
        this.writing = false;
      }
    } finally {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // SQLite already rolled back after an error; that one is what is thrown.
      }
    }
  }

  clear(): void {
    this.statements.clear();
  }

  // ---------------------------------------------------------------------------------------------
  // The event log (shared by the store and every tenant view)

  /**
   * Write a transition's events (eventsFor) to the log, in the transaction that made the change:
   * refuses to run anywhere else. Under the write lock that BEGIN IMMEDIATE holds, so positions
   * are given in commit order and never twice. Each event carries its tenant (tenant_id).
   *
   * An event's position is its row id (id = position: the rowid is the table's only index, so an
   * event costs one page written per commit, not three): the next one is one past the highest
   * given, which is the highest row left or, if the newest rows were deleted, the high-water mark
   * a trigger saved in event_sequence as they went. Both reads are of pages already in cache.
   */
  recordEvents(t: Transition): RecordedEvent[] {
    if (!this.writing) throw new EventOutsideTransactionError();
    // The batches' counts move with the jobs, before the events: one place for every transition.
    // A batch this finishes adds its event and its callback job's, after the transition's own.
    const finishes: DomainEvent[] = [];
    for (const m of batchMovesFor(t)) finishes.push(...this.moveBatch(m.tenantId, m.batchId, m.delta, m.at));
    // A close, or a cancel, may finish a batch no job move settled (none had to move): settled here.
    // (After moves that finished it, its state is no longer the one read: the update matches nothing.)
    if (t.kind === "batch-closed" || t.kind === "cancel-batch") finishes.push(...this.settleBatch(t.batch.tenantId, t.batch, t.at).events);
    return this.writeEvents([...eventsFor(t), ...finishes]);
  }

  /**
   * Add a transition's moves to one batch's counts, then move the batch to the state they call
   * for (settleBatch). Under the write lock, so no other transaction's moves interleave. Returns
   * the events of a finish it made.
   */
  private moveBatch(tenant: TenantId, batchId: string, d: Record<JobState, number>, now: number): DomainEvent[] {
    const row = this.get(
      `UPDATE batches SET jobs_blocked = jobs_blocked + ?, jobs_delayed = jobs_delayed + ?, jobs_waiting = jobs_waiting + ?,
         jobs_active = jobs_active + ?, jobs_completed = jobs_completed + ?, jobs_dead = jobs_dead + ?,
         jobs_cancelled = jobs_cancelled + ?, jobs_expired = jobs_expired + ?, updated_at = MAX(updated_at, ?)
       WHERE tenant_id = ? AND id = ? RETURNING *`,
      d.blocked,
      d.delayed,
      d.waiting,
      d.active,
      d.completed,
      d.dead,
      d.cancelled,
      d.expired,
      now,
      tenant,
      batchId,
    );
    // The job's foreign key makes this impossible; a count moved nowhere must not pass silently.
    if (!row) throw new Error(`batch ${batchId} not found`);
    return this.settleBatch(tenant, toBatch(row), now).events;
  }

  /**
   * Move a batch to the state its counts call for (nextBatchState), if it isn't in it: finished
   * once closed with no unfinished job, running again when a finished one's job is retried. Only
   * if the state is still the one read (the write lock makes that certain here). A finish inserts
   * the callback job (if the batch has one) and returns the finish's events (batchFinishEvents):
   * one finish, one event and one callback, in the transaction that made the finish.
   */
  private settleBatch(tenant: TenantId, batch: Batch, now: number): { batch: Batch; events: DomainEvent[] } {
    const next = nextBatchState(batch.state, batch.counts, batch.cancelledAt !== null);
    if (next === undefined) return { batch, events: [] };
    // Running again (a retry) forgets the cancel: the next finish is decided by the jobs.
    const row = this.get(
      `UPDATE batches SET state = ?, finished_at = ?, cancelled_at = CASE WHEN ? = 'running' THEN NULL ELSE cancelled_at END,
         updated_at = MAX(updated_at, ?) WHERE tenant_id = ? AND id = ? AND state = ? RETURNING *`,
      next,
      next === "running" ? null : now,
      next,
      now,
      tenant,
      batch.id,
      batch.state,
    );
    if (!row) return { batch, events: [] };
    const after = toBatch(row);
    if (next === "running") return { batch: after, events: [] };
    const callback = after.callback ? this.insertCallbackJob(tenant, batchCallbackJob(after, next as BatchOutcome, jobId(now), now)) : null;
    return { batch: after, events: batchFinishEvents(after, callback, now) };
  }

  /** A batch's callback job (batchCallbackJob) and its history row, in the finishing transaction. No quota applies. */
  private insertCallbackJob(tenant: TenantId, job: Job): Job {
    const row = this.get(
      `INSERT INTO jobs (id, queue, name, payload, state, max_attempts, backoff, run_at, created_at, updated_at, tenant_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *`,
      job.id,
      job.queue,
      job.name,
      JSON.stringify(job.payload),
      job.state,
      job.maxAttempts,
      job.backoff ? JSON.stringify(job.backoff) : null,
      job.runAt,
      job.createdAt,
      job.updatedAt,
      tenant,
    )!;
    this.run(
      "INSERT INTO job_events (job_id, type, data, at) SELECT id, ?, ?, ? FROM jobs WHERE id = ? AND tenant_id = ?",
      "enqueued",
      JSON.stringify(callbackHistory(job)),
      job.createdAt,
      job.id,
      tenant,
    );
    return toJob(row);
  }

  /**
   * Every event in one statement (rows of a JSON array), however many a transition records: a
   * batch cancel of thousands of jobs costs what one of a few does.
   */
  private writeEvents(events: DomainEvent[]): RecordedEvent[] {
    if (events.length === 0) return [];
    let position = this.lastPosition();
    const recorded = events.map((e) => {
      const row = eventRow(e);
      position++;
      return { e, row, tenantId: domainEventTenant(e), uid: randomUUID(), position };
    });
    this.run(
      `INSERT INTO events (id, position, uid, type, job_id, queue, flow_id, order_key, data, traceparent, at, tenant_id)
       SELECT e.value ->> '$.p', e.value ->> '$.p', e.value ->> '$.uid', e.value ->> '$.type', e.value ->> '$.jobId', e.value ->> '$.queue',
              e.value ->> '$.flowId', e.value ->> '$.orderKey', e.value ->> '$.data', e.value ->> '$.traceparent', e.value ->> '$.at', e.value ->> '$.tenantId'
         FROM json_each(?) e ORDER BY e.key`,
      JSON.stringify(recorded.map((r) => ({ p: r.position, uid: r.uid, ...r.row, tenantId: r.tenantId }))),
    );
    return recorded.map((r) => ({ ...r.e, id: r.position, tenantId: r.tenantId, uid: r.uid, position: r.position, traceparent: r.row.traceparent }));
  }

  /**
   * The last position given: 0 before any event. The highest event left, or the high-water mark
   * saved when the newest events were deleted (event_sequence is written only then).
   */
  lastPosition(): number {
    return Number(
      this.get(
        `SELECT max(COALESCE((SELECT max(id) FROM events), 0), COALESCE((SELECT last_position FROM event_sequence WHERE id = 1), 0)) AS p`,
      )!.p,
    );
  }

  /** Events after a position, by position: one tenant's, or (undefined) every tenant's. By id: it is the position here. */
  listEvents(tenant: TenantId | undefined, opts: { after?: number; limit?: number }): StoredEvent[] {
    const after = opts.after ?? 0;
    const limit = opts.limit ?? -1;
    return (
      tenant === undefined
        ? this.all("SELECT * FROM events WHERE id > ? ORDER BY id LIMIT ?", after, limit)
        : this.all("SELECT * FROM events WHERE id > ? AND tenant_id = ? ORDER BY id LIMIT ?", after, tenant, limit)
    ).map(toStoredEvent);
  }

  /** A consumer's cursor, created unless it exists. `tenant` "" is a system consumer (every tenant's events). */
  registerConsumer(tenant: TenantId | "", name: string, from: "start" | "end", now: number): EventConsumer {
    return this.tx(() => {
      const existing = this.get("SELECT * FROM event_consumers WHERE tenant_id = ? AND name = ?", tenant, name);
      if (existing) return toConsumer(existing);
      const oldest = this.get("SELECT min(id) AS p FROM events")?.p;
      const position = from === "start" && oldest !== null && oldest !== undefined ? Number(oldest) - 1 : this.lastPosition();
      this.run("INSERT INTO event_consumers (tenant_id, name, position, updated_at) VALUES (?, ?, ?, ?)", tenant, name, position, now);
      return { tenantId: tenant, name, position, updatedAt: now };
    });
  }

  /** One tenant's consumers, or (undefined) all of them. */
  listConsumers(tenant: TenantId | "" | undefined): EventConsumer[] {
    return (
      tenant === undefined
        ? this.all("SELECT * FROM event_consumers ORDER BY tenant_id, name")
        : this.all("SELECT * FROM event_consumers WHERE tenant_id = ? ORDER BY name", tenant)
    ).map(toConsumer);
  }

  /**
   * BEGIN IMMEDIATE: a second process consuming under the same name waits for the write lock,
   * then reads the cursor this one left, and gets the next range. A tenant's consumer is handed
   * its tenant's events only; once it has caught up (or fallen a whole batch behind), its cursor
   * moves past the other tenants' events too, so that it never reads them again.
   */
  consumeEvents(tenant: TenantId | "", name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): ConsumeResult {
    return this.tx(() => {
      const row = this.get("SELECT position FROM event_consumers WHERE tenant_id = ? AND name = ?", tenant, name);
      if (!row) throw new NotFoundError(`event consumer ${name} is not registered`);
      const from = Number(row.position);
      const events = this.listEvents(tenant === "" ? undefined : tenant, { after: from, limit });
      let position = events.length > 0 ? events.at(-1)!.position! : from;
      if (tenant !== "" && events.length < limit) {
        const last = this.lastPosition();
        if (events.length > 0 || last - from >= limit) position = Math.max(position, last);
      }
      if (position === from) return { status: "consumed", events, position };
      if (events.length > 0) {
        const writes = checkSynchronous(handle(events)) ?? {};
        for (const d of writes.deliveries ?? []) this.insertDeliveryRow(d, tenant);
        if (writes.metrics) this.addMetricSamples(writes.metrics);
      }
      this.run("UPDATE event_consumers SET position = ?, updated_at = ? WHERE tenant_id = ? AND name = ?", position, now, tenant, name);
      return { status: "consumed", events, position };
    });
  }

  /**
   * webhook_deliveries has no tenant column: a delivery is written only for one of the tenant's
   * webhooks (INSERT ... SELECT from the webhook's row). Throws if the webhook isn't found.
   */
  insertDeliveryRow(d: WebhookDelivery, tenant: TenantId | ""): void {
    const res = this.run(
      `INSERT INTO webhook_deliveries (id, webhook_id, event, body, status, attempts, last_status_code,
         last_error, next_attempt_at, created_at, updated_at, event_uid, order_key, seq, traceparent)
       SELECT ?, id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM webhooks WHERE id = ? AND tenant_id = ?`,
      d.id,
      d.event,
      d.body,
      d.status,
      d.attempts,
      d.lastStatusCode,
      d.lastError,
      d.nextAttemptAt,
      d.createdAt,
      d.updatedAt,
      d.eventUid ?? null,
      d.orderKey ?? null,
      d.seq ?? null,
      d.traceparent ?? null,
      d.webhookId,
      tenant,
    );
    if (Number(res.changes) !== 1) throw new Error(`webhook ${d.webhookId} not found`);
  }

  /** Add increments to metric_samples, capping each tenant's queue labels against those it has stored (capQueues). */
  addMetricSamples(m: MetricIncrements): void {
    if (m.samples.length === 0) return;
    const byTenant = new Map<string, MetricSample[]>();
    for (const x of m.samples) byTenant.set(x.tenantId, [...(byTenant.get(x.tenantId) ?? []), x]);
    for (const [tenant, samples] of byTenant) {
      // Samples without a queue label (a bulk action's) have no cap to check.
      const known = samples.every((x) => x.queue === "") ? [] : this.all("SELECT DISTINCT queue FROM metric_samples WHERE tenant_id = ?", tenant).map((r) => s(r.queue));
      for (const x of capQueues(samples, known, m.maxQueues)) {
        this.run(
          `INSERT INTO metric_samples (tenant_id, name, queue, labels, le, value) VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (tenant_id, name, queue, labels, le) DO UPDATE SET value = value + excluded.value`,
          tenant,
          x.name,
          x.queue,
          x.labels,
          x.le,
          x.value,
        );
      }
    }
  }

  listMetricSamples(tenant: TenantId | undefined): MetricSample[] {
    return (
      tenant === undefined
        ? this.all("SELECT * FROM metric_samples ORDER BY tenant_id, name, queue, labels, le")
        : this.all("SELECT * FROM metric_samples WHERE tenant_id = ? ORDER BY name, queue, labels, le", tenant)
    ).map((r) => ({
      tenantId: s(r.tenant_id) as TenantId,
      name: s(r.name),
      queue: s(r.queue),
      labels: s(r.labels),
      le: s(r.le),
      value: Number(r.value),
    }));
  }
}

/**
 * The SQLite store: the schema, the connection, and the sweeps across tenants (see SystemStore).
 * Everything else is done through a tenant's view, forTenant(id).
 */
export class SqliteStore implements SystemStore {
  /** One writer at a time: positions are given on insert, in commit order. */
  readonly positionsOnInsert = true;
  get claimStats(): ClaimStats {
    return this.c.claimStats;
  }

  async addMetricSamples(samples: MetricSample[]): Promise<void> {
    // No queue labels here to cap (the claim counts have none); the cap applies as everywhere.
    this.c.tx(() => this.c.addMetricSamples({ samples, maxQueues: Number.MAX_SAFE_INTEGER }));
  }
  readonly db: DatabaseSync;
  private readonly c: SqliteConnection;
  private readonly views = new Map<TenantId, SqliteTenantStore>();
  private readonly gate: TenantGate;

  constructor(path = ":memory:", options: SqliteStoreOptions = {}) {
    this.gate = new TenantGate(async (id) => this.tenantStatus(id), options.tenantCheckMs);
    const busyTimeoutMs = options.busyTimeoutMs ?? 5000;
    this.db = new DatabaseSync(path, options.readOnly ? { readOnly: true } : {});
    try {
      this.db.exec(`PRAGMA busy_timeout = ${busyTimeoutMs}`);
      if (path !== ":memory:" && !options.readOnly) this.retryWhileBusy(() => this.db.exec("PRAGMA journal_mode = WAL"), busyTimeoutMs);
      this.db.exec("PRAGMA foreign_keys = ON");
      this.db.exec("PRAGMA synchronous = NORMAL");
      this.c = new SqliteConnection(this.db);
    } catch (err) {
      this.db.close();
      throw err;
    }
  }

  /**
   * Switching a new file to WAL needs an exclusive lock, and SQLite reports SQLITE_BUSY at once
   * (without waiting out busy_timeout) when another connection holds a lock, as happens when
   * several processes open a new database at the same moment. Retry for up to the busy timeout,
   * as any other statement would wait. (Synchronous, like busy_timeout itself: the constructor
   * can't await.)
   */
  private retryWhileBusy(fn: () => void, timeoutMs: number): void {
    const deadline = Date.now() + timeoutMs;
    for (let waitMs = 2; ; waitMs = Math.min(waitMs * 2, 50)) {
      try {
        return fn();
      } catch (err) {
        const busy = (err as { errcode?: number }).errcode === SQLITE_BUSY;
        if (!busy || Date.now() >= deadline) throw err;
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, waitMs);
      }
    }
  }

  /** The tenant's view; every call first passes the gate (the tenant exists and is active). */
  forTenant(id: TenantId): TenantStore {
    return this.gate.view(id, () => this.view(id));
  }

  /** The ungated view, for the sweeps' own transactions (which only pick active tenants' rows). */
  private view(id: TenantId): SqliteTenantStore {
    if (!isTenantId(id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(id)}`);
    let v = this.views.get(id);
    if (!v) this.views.set(id, (v = new SqliteTenantStore(this.c, id)));
    return v;
  }

  private tx<T>(fn: () => T): T {
    return this.c.tx(fn);
  }

  private run(sql: string, ...params: SQLInputValue[]) {
    return this.c.run(sql, ...params);
  }

  private all(sql: string, ...params: SQLInputValue[]): Row[] {
    return this.c.all(sql, ...params);
  }

  private get(sql: string, ...params: SQLInputValue[]): Row | undefined {
    return this.c.get(sql, ...params);
  }

  /**
   * Bring the schema up to date with the shared runner (see migrate.ts). Safe when several
   * processes (say `serve` and workers starting together on a new file) migrate at once: each
   * step runs in a BEGIN IMMEDIATE transaction that re-reads the version under the write lock,
   * so a process that waited for the lock sees the migration another one just applied and skips
   * it. The step's body is synchronous, like every transaction on this shared connection.
   */
  async migrate(): Promise<number> {
    const migrations = sqliteMigrations();
    return runMigrations(
      {
        // The version and the recorded rows must come from one snapshot: read one after the
        // other outside a transaction, another process can commit a migration in between.
        readState: async () => this.readTx(() => this.migrationState()),
        step: async (plan) =>
          this.tx(() => {
            const p = plan(this.migrationState());
            if (isDone(p)) return p;
            this.db.exec(SQLITE_SCHEMA_MIGRATIONS);
            for (const m of p.record) this.recordMigration(m, null);
            if (p.apply) {
              this.db.exec(p.apply.sql);
              this.recordMigration(p.apply, Date.now());
              this.db.exec(`PRAGMA user_version = ${p.apply.version}`);
            }
            return p;
          }),
      },
      migrations,
    );
  }

  async migrationStatus(): Promise<MigrationStatus> {
    return migrationStatus(sqliteMigrations(), this.readTx(() => this.migrationState()));
  }

  private migrationState(): MigrationState {
    const version = Number((this.db.prepare("PRAGMA user_version").get() as Row).user_version);
    const table = this.db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'").get();
    const recorded = table
      ? (this.db.prepare("SELECT version, name, checksum, applied_at FROM schema_migrations ORDER BY version").all() as Row[]).map((r) => ({
          version: Number(r.version),
          checksum: String(r.checksum),
          name: String(r.name),
          appliedAt: r.applied_at === null ? null : Number(r.applied_at),
        }))
      : [];
    return { version, recorded };
  }

  /** Run synchronous reads in one deferred transaction, so they all see one snapshot. */
  private readTx<T>(fn: () => T): T {
    this.db.exec("BEGIN");
    try {
      return fn();
    } finally {
      this.db.exec("COMMIT");
    }
  }

  private recordMigration(m: Migration, appliedAt: number | null): void {
    this.db.prepare("INSERT INTO schema_migrations (version, name, checksum, applied_at) VALUES (?, ?, ?, ?)").run(m.version, m.name, m.checksum, appliedAt);
  }

  async close(): Promise<void> {
    this.c.clear();
    this.db.close();
  }

  // ---------------------------------------------------------------------------------------------
  // Tenants

  private tenantStatus(id: TenantId): TenantStatus | undefined {
    const row = this.get("SELECT status FROM tenants WHERE id = ?", id);
    return row ? (s(row.status) as TenantStatus) : undefined;
  }

  async insertTenant(t: NewTenant, audit?: AuditInput): Promise<void> {
    if (!isTenantId(t.id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(t.id)}`);
    const quotas: TenantQuotas = { ...NO_QUOTAS, ...t.quotas };
    checkQuotas(quotas);
    const caps: TenantJobLogCaps = { ...NO_JOB_LOG_CAPS, ...t.jobLogCaps };
    checkTenantJobLogCaps(caps);
    try {
      this.tx(() => {
        this.run(
          `INSERT INTO tenants (id, name, status, created_at, updated_at, ${QUOTA_SELECT}, ${JOB_LOG_CAP_SELECT}) VALUES (?, ?, ?, ?, ?, ${[...QUOTA_NAMES, ...JOB_LOG_CAP_NAMES].map(() => "?").join(", ")})`,
          t.id,
          t.name,
          t.status,
          t.createdAt,
          t.updatedAt,
          ...QUOTA_NAMES.map((q) => quotas[q]),
          ...JOB_LOG_CAP_NAMES.map((c) => caps[c]),
        );
        if (audit) this.writeAudit(t.id, audit);
      });
    } catch (err) {
      if ((err as { errcode?: number }).errcode === SQLITE_CONSTRAINT_PRIMARYKEY) throw new ConflictError(`tenant ${t.id} already exists`);
      throw err;
    }
  }

  async getTenant(id: TenantId): Promise<Tenant | undefined> {
    const row = this.get("SELECT * FROM tenants WHERE id = ?", id);
    return row ? toTenant(row) : undefined;
  }

  async listTenants(): Promise<Tenant[]> {
    return this.all("SELECT * FROM tenants ORDER BY id").map(toTenant);
  }

  async setTenantStatus(id: TenantId, status: TenantStatus, now: number, audit?: AuditInput): Promise<boolean> {
    return (await this.updateTenant(id, { status }, now, audit ? [audit] : [])) !== undefined;
  }

  async updateTenant(id: TenantId, patch: { status?: TenantStatus; quotas?: Partial<TenantQuotas> }, now: number, audit: AuditInput[] = []): Promise<Tenant | undefined> {
    const quotas = patch.quotas ?? {};
    checkQuotas(quotas);
    // One statement whatever is changed: each quota column is set only if the patch names it.
    const sets = QUOTA_NAMES.flatMap((q) => [q in quotas ? 1 : 0, quotas[q] ?? null]);
    const row = this.tx(() => {
      const updated = this.get(
        `UPDATE tenants SET status = COALESCE(?, status),
           ${QUOTA_COLUMNS.maxUnfinishedJobs} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxUnfinishedJobs} END,
           ${QUOTA_COLUMNS.maxSchedules} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxSchedules} END,
           ${QUOTA_COLUMNS.maxWebhooks} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxWebhooks} END,
           ${QUOTA_COLUMNS.maxTokens} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxTokens} END,
           ${QUOTA_COLUMNS.maxEnqueuePerMinute} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxEnqueuePerMinute} END,
           ${QUOTA_COLUMNS.maxOpenBatches} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxOpenBatches} END,
           ${QUOTA_COLUMNS.maxJobsPerBatch} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxJobsPerBatch} END,
           ${QUOTA_COLUMNS.maxWorkers} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxWorkers} END,
           ${QUOTA_COLUMNS.maxLabelsPerJob} = CASE WHEN ? THEN ? ELSE ${QUOTA_COLUMNS.maxLabelsPerJob} END,
           updated_at = ?
         WHERE id = ? RETURNING *`,
        patch.status ?? null,
        ...sets,
        now,
        id,
      );
      if (updated) for (const a of audit) this.writeAudit(id, a);
      return updated;
    });
    this.gate.forget(id);
    return row ? toTenant(row) : undefined;
  }

  async tenantUsage(id: TenantId, now: number): Promise<TenantUsage> {
    return this.view(id).usage(now);
  }

  // A tenant's group limits, whatever its status: its ungated view's, like tenantUsage. No SQL of
  // its own here, so every statement stays in the view, bound to the tenant.

  async setGroupLimit(id: TenantId, queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate> {
    const view = this.view(id);
    // Tenants are never deleted, so one that exists now still does when the limit is written.
    if (this.tenantStatus(id) === undefined) throw new NotFoundError(`tenant ${id} not found`);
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

  async setTenantJobLogCaps(id: TenantId, caps: Partial<TenantJobLogCaps>, now: number, audit?: AuditInput): Promise<{ tenant: Tenant; events: RecordedEvent[] } | undefined> {
    // Through the tenant's own (ungated: a suspended tenant's caps can be set too) view, whose
    // statements are all the tenant's; the audit entry only if the caps changed.
    const res = this.tx(() => {
      const done = this.view(id).writeJobLogCaps(caps, now);
      if (done && done.events.length > 0 && audit) this.writeAudit(id, audit);
      return done;
    });
    return res && { tenant: toTenant(res.row), events: res.events };
  }

  /** An audit entry about a tenant (its creation, status or quotas), in the caller's transaction. */
  private writeAudit(tenant: TenantId, a: AuditInput): void {
    this.run(
      "INSERT INTO audit_log (tenant_id, actor_kind, token_id, action, target_id, at, request_id, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
      tenant,
      a.actor.kind,
      a.actor.tokenId,
      a.action,
      a.targetId,
      a.at,
      a.actor.requestId,
      a.details === undefined ? null : JSON.stringify(a.details),
    );
  }

  async listAudit(filter: { tenantId?: TenantId; action?: AuditAction; cursor?: string; limit?: number }): Promise<Page<AuditEntry>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const rows = this.all(
      "SELECT * FROM audit_log WHERE (? IS NULL OR tenant_id = ?) AND (? IS NULL OR action = ?) AND id < ? ORDER BY id DESC LIMIT ?",
      filter.tenantId ?? null,
      filter.tenantId ?? null,
      filter.action ?? null,
      filter.action ?? null,
      auditCursor(filter.cursor) ?? Number.MAX_SAFE_INTEGER,
      limit + 1,
    );
    const items = rows.slice(0, limit).map(toAuditEntry);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }

  /**
   * The retention sweep: moves the retention cutoff forward to `ts` (never back), which is what lets
   * the database's guard allow the delete, then deletes at most `limit` entries older than it.
   */
  async deleteAuditBefore(ts: number, limit: number): Promise<number> {
    return this.tx(() => {
      this.run("UPDATE audit_retention SET cutoff = MAX(cutoff, ?) WHERE id = 1", ts);
      return Number(this.run("DELETE FROM audit_log WHERE id IN (SELECT id FROM audit_log WHERE at < ? ORDER BY at, id LIMIT ?)", ts, limit).changes);
    });
  }

  async assertTenant(id: TenantId): Promise<void> {
    return this.gate.check(id);
  }


  // ---------------------------------------------------------------------------------------------
  // Sweeps, across tenants: each row carries its tenant, and writes that follow go through its view.

  async findExpiredLeases(now: number, limit: number): Promise<Job[]> {
    return this.all(
      `SELECT j.* FROM jobs j JOIN tenants t ON t.id = j.tenant_id AND t.status = 'active'
        WHERE j.state = 'active' AND j.lease_expires_at < ?
        ORDER BY j.lease_expires_at, j.id LIMIT ?`,
      now,
      limit,
    ).map(toJob);
  }

  /** Fair between tenants (see SystemStore.promoteDelayed): each active tenant with due jobs gets its share. */
  async promoteDelayed(now: number, limit: number): Promise<PromoteResult> {
    return this.tx(() => {
      const tenants = this.all(
        `SELECT t.id FROM tenants t WHERE t.status = 'active'
            AND EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = t.id AND j.state = 'delayed' AND j.run_at <= ?)
          ORDER BY t.id`,
        now,
      );
      const share = tenantShare(limit, tenants.length);
      const jobs: Job[] = [];
      for (const t of tenants) {
        jobs.push(
          ...this.all(
            `UPDATE jobs SET state = 'waiting', updated_at = ?
              WHERE id IN (SELECT id FROM jobs WHERE tenant_id = ? AND state = 'delayed' AND run_at <= ? ORDER BY run_at, id LIMIT ?)
            RETURNING *`,
            now,
            s(t.id),
            now,
            share,
          ).map(toJob),
        );
      }
      jobs.sort((a, b) => a.runAt - b.runAt || (a.id < b.id ? -1 : 1));
      return { jobs, events: this.c.recordEvents({ kind: "promote", jobs, at: now }) };
    });
  }

  /**
   * The expiry sweep across active tenants, in one transaction, a fair share each (see
   * SystemStore.expireOverdue). The tenants come from the registry's read (listTenants); every
   * statement after it is one tenant's (its view's), and checks again that the tenant is active.
   */
  async expireOverdue(now: number, limit: number): Promise<ExpireResult> {
    const tenants = (await this.listTenants()).filter((t) => t.status === "active").map((t) => t.id);
    return this.tx(() => {
      const due = tenants.map((id) => this.view(id)).filter((v) => v.hasOverdue(now));
      const share = tenantShare(limit, due.length);
      const result: Omit<ExpireResult, "events"> = { jobs: [], dependents: [], flowOutcomes: [] };
      for (const v of due) {
        const r = v.expireDue(now, share);
        result.jobs.push(...r.jobs);
        result.dependents.push(...r.dependents);
        result.flowOutcomes.push(...r.flowOutcomes);
      }
      result.jobs.sort((a, b) => a.job.expiresAt! - b.job.expiresAt! || (a.job.id < b.job.id ? -1 : 1));
      return { ...result, events: this.c.recordEvents({ kind: "expire", ...result, at: now }) };
    });
  }

  /**
   * Retention: deletes completed, cancelled and expired jobs. Dead jobs are kept for inspection, and so is
   * any job with an unfinished dependent, which may still read its result or state, and any job of
   * an unfinished (open or running) batch, however old. Then finished batches finished before `ts`
   * that have no job left (their counts and outcome are on the row, so they outlive their jobs),
   * each tenant a fair share of `limit` again. Nothing else goes with them, and nothing is recorded.
   */
  async deleteFinishedBefore(ts: number, limit: number): Promise<number> {
    const deleted = this.tx(() => {
      // Fair between tenants, like promoteDelayed: each active tenant with expired jobs gets its share.
      const tenants = this.all(
        `SELECT t.id FROM tenants t WHERE t.status = 'active'
            AND EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = t.id AND j.state IN (${RETAINED_SQL}) AND j.finished_at < ?)
          ORDER BY t.id`,
        ts,
      );
      const share = tenantShare(limit, tenants.length);
      let deleted = 0;
      for (const t of tenants) {
        const res = this.run(
          `DELETE FROM jobs WHERE id IN (
             SELECT j.id FROM jobs j
              WHERE j.tenant_id = ? AND j.state IN (${RETAINED_SQL}) AND j.finished_at < ?
                AND NOT EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
                                 WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id AND c.state IN (${UNFINISHED_SQL}))
                AND NOT EXISTS (SELECT 1 FROM batches b WHERE b.id = j.batch_id AND b.tenant_id = j.tenant_id AND b.state IN ('open', 'running'))
              ORDER BY j.finished_at, j.id LIMIT ?)`,
          s(t.id),
          ts,
          share,
        );
        deleted += Number(res.changes);
      }
      // A verdict goes once its flow has no jobs left: while any remain, it must stay, or a later
      // transition could record a second one.
      this.run(
        `DELETE FROM flow_events WHERE at < ?
            AND tenant_id IN (SELECT id FROM tenants WHERE status = 'active')
            AND NOT EXISTS (SELECT 1 FROM jobs WHERE jobs.flow_id = flow_events.flow_id AND jobs.tenant_id = flow_events.tenant_id)`,
        ts,
      );
      return deleted;
    });
    await this.deleteFinishedBatches(ts, limit);
    return deleted;
  }

  /**
   * Finished batches finished before \`ts\` with no job left, live or archived (retention): each
   * active tenant that has some, through its own view (every statement of it bound to the
   * tenant), a fair share of \`limit\` each.
   */
  private async deleteFinishedBatches(ts: number, limit: number): Promise<void> {
    const due: TenantId[] = [];
    for (const t of await this.listTenants()) if (t.status === "active" && this.view(t.id).hasFinishedBatchesBefore(ts)) due.push(t.id);
    const share = tenantShare(limit, due.length);
    for (const id of due) this.view(id).deleteFinishedBatchesBefore(ts, share);
  }


  /**
   * One retention pass (docs/retention.md), under the write lock: passes from several processes
   * run one after another, and each deletes only what is still there.
   */
  async deleteExpiredJobs(now: number, defaults: RetentionDefaults, limit: number): Promise<RetentionResult> {
    const result = this.expireJobs(now, defaults, limit);
    // Then the finished batches the global window has passed, with no job left (as deleteFinishedBefore).
    if (defaults.completedMaxAgeMs > 0) await this.deleteFinishedBatches(now - defaults.completedMaxAgeMs, limit);
    return result;
  }

  private expireJobs(now: number, defaults: RetentionDefaults, limit: number): RetentionResult {
    return this.tx(() => {
      const active = new Set(this.all("SELECT id FROM tenants WHERE status = 'active'").map((r) => s(r.id)));
      // Each (tenant, queue, state) group of finished jobs: one seek each on idx_jobs_retention.
      // INDEXED BY: without statistics SQLite may pick another index and sort; the literal state
      // list is what lets it use the partial index (and INDEXED BY fails loudly if it can't).
      const groups: { tenant: string; queue: string; state: FinishedGroupState; bound: RetentionKey; limits: { maxAgeMs: number }; archive: boolean }[] = [];
      let at: [string, string, string] = ["", "", ""];
      for (;;) {
        const g = this.get(
          `SELECT tenant_id, queue, state FROM jobs INDEXED BY idx_jobs_retention
            WHERE state IN ('completed', 'cancelled', 'dead', 'expired') AND (tenant_id, queue, state) > (?, ?, ?)
            ORDER BY tenant_id, queue, state LIMIT 1`,
          ...at,
        );
        if (!g) break;
        at = [s(g.tenant_id), s(g.queue), s(g.state)];
        const [tenant, queue, state] = at as [string, string, FinishedGroupState];
        if (!active.has(tenant)) continue;
        const settings = toQueueRetention(this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", tenant, queue));
        const limits = retentionLimits(state, settings, defaults);
        if (limits.maxAgeMs === 0 && limits.maxCount === null) continue;
        const nth =
          limits.maxCount === null
            ? undefined
            : this.get(
                `SELECT finished_at, id FROM jobs INDEXED BY idx_jobs_retention
                  WHERE tenant_id = ? AND queue = ? AND state = ? AND state IN ('completed', 'cancelled', 'dead', 'expired') AND finished_at IS NOT NULL
                  ORDER BY finished_at DESC, id DESC LIMIT 1 OFFSET ?`,
                tenant,
                queue,
                state,
                limits.maxCount - 1,
              );
        const bound = retentionBound(now, limits, nth && { finishedAt: Number(nth.finished_at), id: s(nth.id) });
        if (bound) groups.push({ tenant, queue, state, bound, limits, archive: settings.archive });
      }
      // Fair between tenants, like promoteDelayed: each one with something past a limit gets its share.
      // The dependents check is index probes only: CROSS JOIN makes SQLite find the job's dependents
      // by idx_job_deps_parent first, and the unary + each dependent by its primary key. Without
      // them (and without statistics) it walks the tenant's jobs in idx_jobs_claim for each
      // candidate: seconds per pass with a few thousand waiting jobs.
      const candidates = (g: (typeof groups)[number], take: number) =>
        this.all(
          `SELECT j.id, j.finished_at FROM jobs j INDEXED BY idx_jobs_retention
            WHERE j.tenant_id = ? AND j.queue = ? AND j.state = ? AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) < (?, ?)
              AND NOT EXISTS (SELECT 1 FROM job_dependencies d CROSS JOIN jobs c
                               WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id
                                 AND c.id = d.child_id AND +c.tenant_id = d.tenant_id AND c.state IN (${UNFINISHED_SQL}))
              AND NOT EXISTS (SELECT 1 FROM batches b WHERE b.id = j.batch_id AND b.tenant_id = j.tenant_id AND b.state IN ('open', 'running'))
            ORDER BY j.finished_at, j.id LIMIT ?`,
          g.tenant,
          g.queue,
          g.state,
          g.bound.finishedAt,
          g.bound.id,
          take,
        ).map((r) => ({ id: s(r.id), finishedAt: Number(r.finished_at), group: g }));
      const byTenant = new Map<string, typeof groups>();
      for (const g of groups) if (candidates(g, 1).length > 0) byTenant.set(g.tenant, [...(byTenant.get(g.tenant) ?? []), g]);
      const share = tenantShare(limit, byTenant.size);
      let deleted = 0;
      let archived = 0;
      for (const [tenant, due] of byTenant) {
        const tally = new CleanupTally();
        // The tenant's oldest first, across its groups.
        const picked = due
          .flatMap((g) => candidates(g, share))
          .sort((a, b) => a.finishedAt - b.finishedAt || (a.id < b.id ? -1 : 1))
          .slice(0, share);
        for (const { id, finishedAt, group } of picked) {
          // Archive first, then delete, in this transaction: if either fails, both roll back.
          const archiving = group.archive && group.state !== "expired"; // expired jobs are deleted, never archived
          if (archiving) {
            const copied = this.run(
              `INSERT INTO job_archive (${ARCHIVED_JOB_COLUMNS}, dependencies, archived_at, archive_reason)
               SELECT ${ARCHIVED_JOB_COLUMNS},
                      (SELECT json_group_array(json_object('parentId', parent_id, 'onFailure', on_failure))
                         FROM (SELECT d.parent_id, d.on_failure FROM job_dependencies d WHERE d.child_id = jobs.id AND d.tenant_id = jobs.tenant_id ORDER BY d.parent_id)),
                      ?, ?
                 FROM jobs WHERE id = ? AND tenant_id = ?
               ON CONFLICT (id) DO NOTHING`,
              now,
              archiveReason(now, group.limits, finishedAt),
              id,
              tenant,
            );
            if (Number(copied.changes) === 0) continue; // its id is in the archive already: left live
            archived++;
          }
          const gone = Number(this.run("DELETE FROM jobs WHERE id = ? AND tenant_id = ?", id, tenant).changes);
          deleted += gone;
          if (gone > 0) tally.add(group.queue, group.state, archiving);
        }
        // The pass's trail in the tenant, in this transaction: one summary entry, and the metrics.
        if (!tally.empty) {
          this.writeAudit(tenant as TenantId, tally.audit(now));
          this.c.addMetricSamples({ samples: tally.samples(tenant as TenantId), maxQueues: 0 });
        }
      }
      // Flow verdicts as in deleteFinishedBefore, by the global window (kept while it is off).
      if (defaults.completedMaxAgeMs > 0) {
        this.run(
          `DELETE FROM flow_events WHERE at < ?
              AND tenant_id IN (SELECT id FROM tenants WHERE status = 'active')
              AND NOT EXISTS (SELECT 1 FROM jobs WHERE jobs.flow_id = flow_events.flow_id AND jobs.tenant_id = flow_events.tenant_id)`,
          now - defaults.completedMaxAgeMs,
        );
      }
      return { deleted, archived };
    });
  }

  /**
   * Find blocked jobs whose parents (in their own tenant) no longer keep them blocked, then settle
   * each through its tenant's view, all in one transaction.
   */
  async reconcileBlocked(now: number, limit: number): Promise<ReconcileResult> {
    return this.tx(() => {
      const rows = this.all(
        `SELECT j.tenant_id, j.id FROM jobs j JOIN tenants t ON t.id = j.tenant_id AND t.status = 'active'
          WHERE j.state = 'blocked' AND (
           NOT EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
                        WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id AND p.state IN (${UNFINISHED_SQL}))
           OR EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
                       WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id AND d.on_failure = 'fail' AND p.state IN (${FAILED_SQL}))
           OR EXISTS (SELECT 1 FROM job_dependencies d
                       WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id
                         AND NOT EXISTS (SELECT 1 FROM jobs p WHERE p.id = d.parent_id AND p.tenant_id = d.tenant_id)))
         ORDER BY j.id LIMIT ?`,
        limit,
      );
      const byTenant = new Map<TenantId, string[]>();
      for (const r of rows) {
        const tenant = s(r.tenant_id) as TenantId;
        byTenant.set(tenant, [...(byTenant.get(tenant) ?? []), s(r.id)]);
      }
      const result: Omit<ReconcileResult, "events"> = { jobs: [], flowOutcomes: [] };
      for (const [tenant, ids] of byTenant) {
        const settled = this.view(tenant).settleBlocked(ids, now);
        result.jobs.push(...settled.jobs);
        result.flowOutcomes.push(...settled.flowOutcomes);
      }
      return { ...result, events: this.c.recordEvents({ kind: "reconcile", jobs: result.jobs, flowOutcomes: result.flowOutcomes, at: now }) };
    });
  }

  async findDueSchedules(now: number, limit: number): Promise<Schedule[]> {
    return this.all(
      `SELECT s.* FROM schedules s JOIN tenants t ON t.id = s.tenant_id AND t.status = 'active'
        WHERE s.enabled = 1 AND s.next_run_at <= ? ORDER BY s.next_run_at, s.id LIMIT ?`,
      now,
      limit,
    ).map(toSchedule);
  }

  async findPendingDeliveries(limit: number): Promise<TenantDelivery[]> {
    return this.all(
      `SELECT d.*, w.tenant_id FROM webhook_deliveries d JOIN webhooks w ON w.id = d.webhook_id
         JOIN tenants t ON t.id = w.tenant_id AND t.status = 'active'
        WHERE d.status = 'pending'
        ORDER BY d.next_attempt_at, d.created_at, d.id LIMIT ?`,
      limit,
    ).map((r) => ({ ...toDelivery(r), tenantId: s(r.tenant_id) as TenantId }));
  }

  // ---------------------------------------------------------------------------------------------
  // The event log, across tenants

  /** Positions are assigned on insert here (one writer at a time): nothing to do. */
  async sequenceEvents(_limit: number): Promise<number> {
    return 0;
  }

  async listEvents(opts: { after?: number; limit?: number } = {}): Promise<StoredEvent[]> {
    return this.c.listEvents(undefined, opts);
  }

  async lastEventPosition(): Promise<number> {
    return this.c.lastPosition();
  }

  async registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    return this.c.registerConsumer("", name, from, now);
  }

  async listConsumers(): Promise<EventConsumer[]> {
    return this.c.listConsumers(undefined);
  }

  async deleteConsumer(name: string): Promise<boolean> {
    return this.c.changed("DELETE FROM event_consumers WHERE tenant_id = '' AND name = ?", name);
  }

  async consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.c.consumeEvents("", name, limit, handle, now);
  }

  async eventLogStats(): Promise<EventLogStats> {
    return this.readTx(() => {
      const totals = this.get("SELECT count(*) AS n, 0 AS unsequenced, min(id) AS oldest FROM events")!;
      const lastPosition = this.c.lastPosition();
      const unsequenced = Number(totals.unsequenced);
      // Positions are given on insert here: nothing is ever waiting for one.
      const oldestUnsequencedAt: number | null = null;
      const consumers = this.c.listConsumers(undefined).map((c) => {
        const first = this.get("SELECT at FROM events WHERE id > ? ORDER BY id LIMIT 1", c.position)?.at;
        const times = [first, oldestUnsequencedAt].filter((t) => t !== undefined && t !== null).map(Number);
        return { ...c, backlog: Math.max(0, lastPosition - c.position) + unsequenced, oldestUnprocessedAt: times.length ? Math.min(...times) : null };
      });
      return {
        rows: Number(totals.n),
        unsequenced,
        oldestUnsequencedAt,
        lastPosition,
        oldestPosition: totals.oldest === null ? null : Number(totals.oldest),
        consumers,
      };
    });
  }

  async pruneEvents(before: number, limit: number, maxRows: number): Promise<PruneResult> {
    return this.tx(() => {
      // Processed: at or below every consumer's cursor (any tenant's). Without consumers, nothing
      // waits for an event, and any sequenced one is processed. (SQLite sequences on insert.)
      const min = this.get("SELECT min(position) AS p FROM event_consumers")!.p;
      const ceiling = min === null ? Number.MAX_SAFE_INTEGER : Number(min);
      // (Deleting the newest event saves its position first: the events_high_water trigger.)
      const expired = Number(
        this.run(
          `DELETE FROM events WHERE id IN (
             SELECT id FROM events WHERE id <= ? AND at < ? ORDER BY id LIMIT ?)`,
          ceiling,
          before,
          limit,
        ).changes,
      );
      let rows = Number(this.get("SELECT count(*) AS n FROM events")!.n);
      let trimmed = 0;
      if (maxRows > 0 && rows > maxRows) {
        trimmed = Number(
          this.run(
            `DELETE FROM events WHERE id IN (
               SELECT id FROM events WHERE id <= ? ORDER BY id LIMIT ?)`,
            ceiling,
            Math.min(rows - maxRows, limit),
          ).changes,
        );
        rows -= trimmed;
      }
      return { expired, trimmed, rows, overCap: maxRows > 0 ? Math.max(0, rows - maxRows) : 0 };
    });
  }

  async listAllWebhooks(): Promise<Webhook[]> {
    return this.all(
      `SELECT w.* FROM webhooks w JOIN tenants t ON t.id = w.tenant_id AND t.status = 'active' ORDER BY w.created_at, w.id`,
    ).map(toWebhook);
  }

  /** One write transaction: the picks can't be taken by another claim in between. */
  async claimDeliveries(p: ClaimDeliveriesParams): Promise<TenantDelivery[]> {
    return this.tx(() => {
      this.run(
        `UPDATE webhook_deliveries SET status = 'dead', next_attempt_at = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = ?,
           last_error = COALESCE(last_error, 'the sender of the last attempt lost its lease')
         WHERE status = 'pending' AND attempts >= ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
           AND webhook_id IN (SELECT w.id FROM webhooks w JOIN tenants t ON t.id = w.tenant_id AND t.status = 'active')`,
        p.now,
        p.maxAttempts,
        p.now,
      );
      const picks = this.all(
        `SELECT d.id, w.tenant_id FROM webhook_deliveries d
           JOIN webhooks w ON w.id = d.webhook_id AND w.enabled = 1
           JOIN tenants t ON t.id = w.tenant_id AND t.status = 'active'
          WHERE ${DUE_DELIVERY}
          ORDER BY COALESCE(d.next_attempt_at, 0), d.seq, d.id LIMIT ?`,
        p.now,
        p.now,
        p.maxAttempts,
        p.limit,
      );
      return picks.map((pick) => ({
        ...toDelivery(
          this.get(
            `UPDATE webhook_deliveries SET lease_token = ?, lease_expires_at = ?, attempts = attempts + 1, updated_at = ?
              WHERE id = ? RETURNING *`,
            p.leaseToken,
            p.now + p.leaseMs,
            p.now,
            s(pick.id),
          )!,
        ),
        tenantId: s(pick.tenant_id) as TenantId,
      }));
    });
  }

  async listMetricSamples(): Promise<MetricSample[]> {
    return this.c.listMetricSamples(undefined);
  }

  async countDeliveries(): Promise<Record<string, number>> {
    return Object.fromEntries(this.all("SELECT status, count(*) AS n FROM webhook_deliveries GROUP BY status").map((r) => [s(r.status), Number(r.n)]));
  }

  async findTokenByHash(hash: string): Promise<ApiToken | undefined> {
    const row = this.get("SELECT * FROM api_tokens WHERE hash = ?", hash);
    return row ? toToken(row) : undefined;
  }

  async findCredential(hash: string): Promise<Credential | undefined> {
    // One statement: a tenant token with its tenant's status (NULL: no such tenant), or a system token.
    const row = this.get(
      `SELECT 'tenant' AS kind, k.id, k.name, k.hash, k.scopes, k.created_at, k.last_used_at, k.revoked_at, k.expires_at, k.replaced_by, k.tenant_id, t.status AS tenant_status
         FROM api_tokens k LEFT JOIN tenants t ON t.id = k.tenant_id WHERE k.hash = ?
       UNION ALL
       SELECT 'system', s.id, s.name, s.hash, NULL, s.created_at, s.last_used_at, s.revoked_at, s.expires_at, NULL, NULL, NULL
         FROM system_tokens s WHERE s.hash = ?`,
      hash,
      hash,
    );
    return row ? toCredential(row) : undefined;
  }

  async insertSystemToken(token: SystemToken): Promise<void> {
    this.run(
      "INSERT INTO system_tokens (id, name, hash, created_at, last_used_at, revoked_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
      token.id,
      token.name,
      token.hash,
      token.createdAt,
      token.lastUsedAt,
      token.revokedAt,
      token.expiresAt,
    );
  }

  async listSystemTokens(): Promise<SystemToken[]> {
    return this.all("SELECT * FROM system_tokens ORDER BY created_at, id").map(toSystemToken);
  }

  async revokeSystemToken(id: string, now: number): Promise<boolean> {
    return this.c.changed("UPDATE system_tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL", now, id);
  }

  async touchSystemToken(id: string, now: number): Promise<void> {
    this.run("UPDATE system_tokens SET last_used_at = ? WHERE id = ?", now, id);
  }
}

/** One tenant's view of a SqliteStore: every statement binds the tenant (see TenantStore). */
/**
 * A job's tag in slot k, written exactly as its index is (migration 14): SQLite uses an index on
 * an expression only for that same expression.
 */
const tagSlot = (k: number) => `json_extract(tags, '$[${k}]')`;
/** Whether the job being read has the tag bound to the placeholder. */
const HAS_TAG = "EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE value = ?)";

class SqliteTenantStore implements TenantStore {
  constructor(
    private readonly c: SqliteConnection,
    readonly tenantId: TenantId,
  ) {}

  private tx<T>(fn: () => T): T {
    return this.c.tx(fn);
  }

  private run(sql: string, ...params: SQLInputValue[]) {
    return this.c.run(sql, ...params);
  }

  private get(sql: string, ...params: SQLInputValue[]): Row | undefined {
    return this.c.get(sql, ...params);
  }

  private all(sql: string, ...params: SQLInputValue[]): Row[] {
    return this.c.all(sql, ...params);
  }


  /** A transition's events, recorded in this transaction (see SqliteConnection.recordEvents). */
  private recordEvents(t: Transition): RecordedEvent[] {
    return this.c.recordEvents(t);
  }

  /** A transition's result with its events recorded. */
  private withEvents(changed: Changed, t: Transition): TransitionResult {
    return { ...changed, events: this.recordEvents(t) };
  }

  async insertJob(input: Unscoped<Job>, options: InsertOptions = {}): Promise<RecordedEvent[]> {
    const job = storableJob(input);
    checkUnbatched([job]);
    return this.tx(() => {
      this.labelQuota([job], options);
      this.insertJobRow(job);
      this.enforce(JOB_QUOTAS, job.createdAt);
      return this.recordEvents({ kind: "insert", inserted: [{ ...job, tenantId: this.tenantId }], settled: [] });
    });
  }

  async insertJobs(jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: InsertOptions = {}): Promise<InsertResult> {
    checkUnbatched(jobs);
    return this.tx(() => {
      this.labelQuota(jobs, options);
      const { stored, inserted, settled } = this.insertBatch(jobs, events, dependencies, true);
      this.enforce(JOB_QUOTAS, latest(jobs));
      return { jobs: stored, settled, events: this.recordEvents({ kind: "insert", inserted, settled, firedSchedule: options.firedSchedule }) };
    });
  }

  async insertFlow(flow: NewFlow, options: InsertOptions = {}): Promise<InsertFlowResult> {
    return this.tx(() => {
      checkFlow(flow);
      checkUnbatched(flow.jobs);
      this.labelQuota(flow.jobs, options);
      const { inserted, settled } = this.insertBatch(flow.jobs, flow.events, flow.dependencies, false);
      this.enforce(JOB_QUOTAS, latest(flow.jobs));
      return { settled, events: this.recordEvents({ kind: "insert", inserted, settled }) };
    });
  }

  /** The tenant's maxLabelsPerJob, for jobs that require labels (the tenant's row is read only then). */
  private labelQuota(jobs: Pick<Job, "requiredLabels">[], options: InsertOptions): void {
    if (jobs.some((j) => j.requiredLabels !== undefined)) checkLabelQuota(jobs, this.quotas(), options.defaults);
  }

  /**
   * insertJobs' and insertFlow's work, inside their transaction. With `checkKeys`, a job whose
   * unique key is held by an unfinished job isn't inserted (the key check and the insert are in
   * one transaction under the write lock, so no other connection or process can insert the same
   * key in between; the unique index would refuse it anyway, this turns that into "here is the
   * existing job" instead of an error), and neither are its events and edges.
   */
  private insertBatch(
    jobs: Unscoped<Job>[],
    events: NewJobEvent[],
    dependencies: DependencyEdge[],
    checkKeys: boolean,
  ): { stored: Job[]; inserted: Job[]; settled: JobTransition[] } {
    jobs = jobs.map(storableJob);
    const notInserted = new Set<string>();
    const stored = jobs.map((job) => {
      const holder =
        checkKeys && job.uniqueKey !== null && UNFINISHED_STATES.includes(job.state) ? this.holderOfKey(job.queue, job.uniqueKey) : undefined;
      if (holder) {
        notInserted.add(job.id);
        return holder;
      }
      this.insertJobRow(job);
      return { ...job, tenantId: this.tenantId };
    });
    for (const e of events) if (!notInserted.has(e.jobId)) this.insertEventRow(e.jobId, e.type, e.data, e.at);
    const children = new Set<string>();
    for (const d of dependencies) {
      if (notInserted.has(d.childId)) continue;
      // Read inside the transaction: a parent that finishes after this read can't commit
      // until this insert has, and then it sees the new edge and settles the child itself.
      // A parent in another tenant is not found, exactly like one that doesn't exist.
      const parent = this.get("SELECT state FROM jobs WHERE id = ? AND tenant_id = ?", d.parentId, this.tenantId);
      if (!parent) throw new ValidationError(dependencyNotFound(d.parentId));
      if (d.onFailure === "fail" && FAILED_STATES.includes(parent.state as JobState)) {
        throw new ConflictError(dependencyAlreadyFailed(d.parentId, parent.state as JobState));
      }
      this.run(
        "INSERT INTO job_dependencies (child_id, parent_id, on_failure, tenant_id) VALUES (?, ?, ?, ?)",
        d.childId,
        d.parentId,
        d.onFailure,
        this.tenantId,
      );
      children.add(d.childId);
    }
    const settled: JobTransition[] = [];
    for (const id of children) {
      const job = this.jobRow(id);
      const t = job && this.settleChild(id, job.updatedAt, null);
      if (t) settled.push(t);
    }
    return { stored, inserted: stored.filter((j, i) => j.id === jobs[i]!.id && !notInserted.has(j.id)), settled };
  }

  /** The unfinished job holding a queue's unique key, if any. */
  private holderOfKey(queue: string, uniqueKey: string): Job | undefined {
    const row = this.get(
      `SELECT * FROM jobs WHERE tenant_id = ? AND queue = ? AND unique_key = ? AND state IN (${UNFINISHED_SQL}) ORDER BY id LIMIT 1`,
      this.tenantId,
      queue,
      uniqueKey,
    );
    return row ? toJob(row) : undefined;
  }

  // ---------------------------------------------------------------------------------------------
  // Batches. Their counts and states move in recordEvents (SqliteConnection.moveBatch), with the
  // transitions of their jobs; here they are created, filled, closed and read.

  async createBatch(b: NewBatch): Promise<BatchInsertResult> {
    checkBatchJobs(b.id, b.jobs);
    return this.tx(() => {
      this.run(
        "INSERT INTO batches (id, name, metadata, state, created_at, updated_at, closed_at, callback, tenant_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        b.id,
        b.name,
        JSON.stringify(b.metadata ?? null),
        b.open ? "open" : "running",
        b.createdAt,
        b.createdAt,
        b.open ? null : b.createdAt,
        b.callback ? JSON.stringify(b.callback) : null,
        this.tenantId,
      );
      const res = this.fillBatch(b.id, b.jobs, b.events, b.dependencies ?? [], b.createdAt, b.quotaDefaults);
      // One more batch not finished (unless it finished at once): counted with this one.
      this.enforce(["maxOpenBatches"], b.createdAt, b.quotaDefaults);
      if (b.audit) this.writeAudit(b.audit);
      return res;
    });
  }

  async addBatchJobs(batchId: string, jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: BatchAddOptions = {}): Promise<BatchInsertResult> {
    checkBatchJobs(batchId, jobs);
    return this.tx(() => {
      // Under the write lock: a close can't commit between this check and the insert.
      const batch = this.batchRow(batchId);
      if (!batch) throw new NotFoundError(`batch ${batchId} not found`);
      if (batch.state !== "open") throw new ConflictError(`batch ${batchId} is closed (${batch.state}): jobs can only be added while it is open`);
      return this.fillBatch(batchId, jobs, events, dependencies, latest(jobs), options.quotaDefaults);
    });
  }

  /**
   * createBatch's and addBatchJobs' work, in their transaction: insert the jobs like insertJobs
   * (their recorded insert moves the batch's counts, and settles it), and check the job quotas.
   * Without jobs nothing moves the batch: it is settled as a close would (a closed empty batch
   * finishes here, with its event and callback).
   */
  private fillBatch(batchId: string, jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[], now: number, defaults?: QuotaDefaults): BatchInsertResult {
    const { inserted, settled } = this.insertBatch(jobs, events, dependencies, false);
    if (jobs.length > 0) this.enforce(JOB_QUOTAS, latest(jobs));
    const recorded =
      jobs.length > 0 ? this.recordEvents({ kind: "insert", inserted, settled }) : this.recordEvents({ kind: "batch-closed", batch: this.batchRow(batchId)!, at: now });
    const batch = this.batchRow(batchId)!;
    // Its total, with these jobs (the moves just counted them), against maxJobsPerBatch.
    const perBatch = effectiveQuotas(this.quotas(), defaults).maxJobsPerBatch;
    if (perBatch !== null) overQuota("maxJobsPerBatch", perBatch, batch.total);
    const latestJob = new Map(settled.map((t) => [t.job.id, t.job]));
    return { batch, jobs: inserted.map((j) => latestJob.get(j.id) ?? j), settled, events: recorded };
  }

  async closeBatch(batchId: string, now: number, audit?: AuditInput): Promise<(BatchTransition & Recorded) | undefined> {
    return this.tx(() => {
      const row = this.get(
        "UPDATE batches SET state = 'running', closed_at = ?, updated_at = MAX(updated_at, ?) WHERE id = ? AND tenant_id = ? AND state = 'open' RETURNING *",
        now,
        now,
        batchId,
        this.tenantId,
      );
      if (!row) return undefined;
      if (audit) this.writeAudit(audit);
      const events = this.recordEvents({ kind: "batch-closed", batch: toBatch(row), at: now });
      return { batch: this.batchRow(batchId)!, from: "open", events };
    });
  }

  async cancelBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchCancellation | undefined> {
    return this.tx(() => {
      const batch = this.batchRow(batchId);
      if (!batch) return undefined;
      if (FINISHED_BATCH_STATES.includes(batch.state)) throw new ConflictError(`batch ${batchId} has already finished (${batch.state}): nothing to cancel`);
      const jobs = this.all(
        `SELECT * FROM jobs WHERE tenant_id = ? AND batch_id = ? AND state IN (${UNFINISHED_SQL}) ORDER BY id LIMIT ?`,
        this.tenantId,
        batchId,
        op.limit + 1,
      ).map(toJob);
      if (jobs.length > op.limit) throw batchOperationTooLarge("cancel", batchId, op.limit);
      // Marked cancelled (and closed: nothing can be added any more) before its jobs move, so that
      // their moves finish it, as cancelled, through the usual path.
      const marked = this.get(
        `UPDATE batches SET state = 'running', closed_at = COALESCE(closed_at, ?), cancelled_at = ?, updated_at = MAX(updated_at, ?)
         WHERE id = ? AND tenant_id = ? RETURNING *`,
        now,
        now,
        now,
        batchId,
        this.tenantId,
      )!;
      // Every job directly first (as cancelFlow), so that none is cancelled by another's cascade: all
      // in one statement, so that a batch of any size costs the same number of statements (the write
      // lock makes them exactly the jobs just read).
      let rows: Row[];
      try {
        rows = this.all(
          `UPDATE jobs SET state = 'cancelled', finished_at = ?, updated_at = ?, lease_token = NULL, lease_expires_at = NULL
           WHERE tenant_id = ? AND batch_id = ? AND state IN (${UNFINISHED_SQL}) RETURNING *`,
          now,
          now,
          this.tenantId,
          batchId,
        );
      } catch (err) {
        // A job refused (its write failed, and SQLite undid the statement): found one by one, to name it.
        throw this.refusingJob(jobs, batchId, now, err);
      }
      const from = new Map(jobs.map((j) => [j.id, j.state]));
      const updated = new Set(rows.map((r) => s(r.id)));
      const missing = jobs.find((j) => !updated.has(j.id));
      if (rows.length !== jobs.length || missing) throw batchJobRefused("cancelled", batchId, missing?.id ?? s(rows[0]!.id), new Error("it changed meanwhile"));
      const cancelled: JobTransition[] = rows
        .map(toJob)
        .sort((a, b) => (a.id < b.id ? -1 : 1))
        .map((job) => ({ job, from: from.get(job.id)!, cause: null }));
      // Their history, in one statement: written only for this tenant's jobs (joined on tenant_id).
      this.run(
        `INSERT INTO job_events (job_id, type, data, at)
         SELECT j.id, 'cancelled', json_object('previousState', e.value ->> '$.from', 'batchId', ?), ?
           FROM json_each(?) e JOIN jobs j ON j.id = e.value ->> '$.id' AND j.tenant_id = ?
          ORDER BY e.key`,
        batchId,
        now,
        JSON.stringify(cancelled.map((t) => ({ id: t.job.id, from: t.from }))),
        this.tenantId,
      );
      // Dependents, of those jobs that have any (one look for the whole batch), settled by their policies.
      const parents = new Set(
        this.all(
          `SELECT DISTINCT d.parent_id FROM job_dependencies d JOIN jobs p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
            WHERE d.tenant_id = ? AND p.batch_id = ?`,
          this.tenantId,
          batchId,
        ).map((r) => s(r.parent_id)),
      );
      const dependents = cancelled.filter((t) => parents.has(t.job.id)).flatMap((t) => this.settleDependents(t.job.id, now));
      const flowOutcomes = this.recordFlowOutcomes(dependents.map((t) => t.job.id), now);
      if (op.audit) this.writeAudit(op.audit);
      const events = this.recordEvents({ kind: "cancel-batch", batch: toBatch(marked), jobs: cancelled, dependents, flowOutcomes, at: now });
      return { batch: this.batchRow(batchId)!, jobs: cancelled, dependents, flowOutcomes, events };
    });
  }

  /**
   * The job of a batch cancel that refused: each job's update, one by one, until one fails (its
   * error, naming it). The transaction is rolled back after, whatever these changed.
   */
  private refusingJob(jobs: Job[], batchId: string, now: number, err: unknown): Error {
    for (const job of jobs) {
      try {
        this.run(
          `UPDATE jobs SET state = 'cancelled', finished_at = ?, updated_at = ?, lease_token = NULL, lease_expires_at = NULL
           WHERE id = ? AND state = ? AND tenant_id = ?`,
          now,
          now,
          job.id,
          job.state,
          this.tenantId,
        );
      } catch (e) {
        return batchJobRefused("cancelled", batchId, job.id, e);
      }
    }
    return err as Error;
  }

  async retryBatch(batchId: string, now: number, op: BatchOperation): Promise<BatchRetry | undefined> {
    return this.tx(() => {
      const batch = this.batchRow(batchId);
      if (!batch) return undefined;
      const ids = this.all(
        `SELECT id FROM jobs WHERE tenant_id = ? AND batch_id = ? AND state IN (${FAILED_SQL}) ORDER BY id LIMIT ?`,
        this.tenantId,
        batchId,
        op.limit + 1,
      ).map((r) => s(r.id));
      if (ids.length === 0) throw new ConflictError(nothingToRetry(batch));
      if (ids.length > op.limit) throw batchOperationTooLarge("retry", batchId, op.limit);
      // In id order: a job's dependencies in the batch come back before it (they were created first).
      const retried: Extract<Transition, { kind: "retry-batch" }>["retried"] = [];
      for (const id of ids) {
        let changed: Changed | undefined;
        try {
          changed = this.retryOne(id, now);
        } catch (err) {
          throw batchJobRefused("retried", batchId, id, err);
        }
        // Undefined: an earlier job's retry brought it back already (it was cancelled because of it).
        if (changed) retried.push({ job: changed.job, from: changed.from, dependents: changed.dependents });
      }
      this.enforce(["maxUnfinishedJobs"], now);
      if (op.audit) this.writeAudit(op.audit);
      const events = this.recordEvents({ kind: "retry-batch", batch, retried, at: now });
      return {
        batch: this.batchRow(batchId)!,
        jobs: retried.map((r) => ({ job: r.job, from: r.from, cause: null })),
        dependents: retried.flatMap((r) => r.dependents),
        events,
      };
    });
  }

  async getBatch(batchId: string): Promise<Batch | undefined> {
    return this.batchRow(batchId);
  }

  private batchRow(batchId: string): Batch | undefined {
    const row = this.get("SELECT * FROM batches WHERE id = ? AND tenant_id = ?", batchId, this.tenantId);
    return row ? toBatch(row) : undefined;
  }

  async listBatches(page: { cursor?: string; limit?: number; state?: BatchState }): Promise<Page<Batch>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = this.all(
      "SELECT * FROM batches WHERE tenant_id = ? AND (? IS NULL OR id < ?) AND (? IS NULL OR state = ?) ORDER BY id DESC LIMIT ?",
      this.tenantId,
      page.cursor ?? null,
      page.cursor ?? null,
      page.state ?? null,
      page.state ?? null,
      limit + 1,
    );
    const items = rows.slice(0, limit).map(toBatch);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }

  async cancelFlow(flowId: string, now: number): Promise<FlowCancellation | undefined> {
    return this.tx(() => {
      const jobs = this.all("SELECT * FROM jobs WHERE flow_id = ? AND tenant_id = ? ORDER BY id", flowId, this.tenantId).map(toJob);
      if (jobs.length === 0) return undefined;
      const cancelled: JobTransition[] = [];
      // Cancel every unfinished job directly first, so that none of them is instead cancelled
      // (or released) by its dependency's cancellation.
      for (const job of jobs.filter((j) => UNFINISHED_STATES.includes(j.state))) {
        this.run(
          `UPDATE jobs SET state = 'cancelled', finished_at = ?, updated_at = ?,
             lease_token = NULL, lease_expires_at = NULL
           WHERE id = ? AND state = ? AND tenant_id = ?`,
          now,
          now,
          job.id,
          job.state,
          this.tenantId,
        );
        this.insertEventRow(job.id, "cancelled", { previousState: job.state, flowId }, now);
        cancelled.push({ job: this.jobRow(job.id)!, from: job.state, cause: null });
      }
      const dependents = cancelled.flatMap((t) => this.settleDependents(t.job.id, now));
      const flowOutcomes: FlowOutcome[] = [];
      if (cancelled.length > 0) {
        const own = this.insertFlowOutcome(flowId, "flow.failed", "cancelled", null, now);
        if (own) flowOutcomes.push(own);
      }
      // Dependents outside the flow may have finished their own flows.
      flowOutcomes.push(...this.recordFlowOutcomes(dependents.map((t) => t.job.id), now));
      const events = this.recordEvents({ kind: "cancel-flow", jobs: cancelled, dependents, flowOutcomes, at: now });
      return { jobs: cancelled, dependents, flowOutcomes, events };
    });
  }

  async listFlowJobs(flowId: string): Promise<Job[]> {
    return this.all("SELECT * FROM jobs WHERE flow_id = ? AND tenant_id = ? ORDER BY id", flowId, this.tenantId).map(toJob);
  }

  async listFlowDependencies(flowId: string): Promise<DependencyEdge[]> {
    return this.all(
      `SELECT d.child_id, d.parent_id, d.on_failure FROM job_dependencies d
         JOIN jobs c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
        WHERE c.flow_id = ? AND d.tenant_id = ? ORDER BY d.child_id, d.parent_id`,
      flowId,
      this.tenantId,
    ).map((r) => ({ childId: s(r.child_id), parentId: s(r.parent_id), onFailure: s(r.on_failure) as FailurePolicy }));
  }

  private insertJobRow(job: Unscoped<Job>): void {
    checkOwnTenant(job, this.tenantId, `job ${job.id}`);
    this.run(
      `INSERT INTO jobs (id, queue, name, payload, state, priority, attempts, max_attempts, backoff,
        timeout_ms, run_at, created_at, updated_at, started_at, finished_at, worker_id, lease_token,
        lease_expires_at, progress, result, last_error, unique_key, schedule_id, flow_id, flow_key,
        terminated_by, tenant_id, traceparent, group_key, batch_id, required_labels, expires_at, expire_after_ms, concurrency_key, tags)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
      job.result === null ? null : JSON.stringify(job.result),
      job.lastError,
      job.uniqueKey,
      job.scheduleId,
      job.flowId ?? null,
      job.flowKey ?? null,
      job.terminatedBy ?? null,
      this.tenantId,
      job.traceparent ?? null,
      job.group ?? "",
      job.batchId ?? null,
      requiredLabelsColumn(job),
      job.expiresAt ?? null,
      job.expireAfterMs ?? null,
      job.concurrencyKey ?? null,
      storedTags(job),
    );
  }

  async getJob(id: string): Promise<Job | undefined> {
    return this.jobRow(id);
  }

  private jobRow(id: string): Job | undefined {
    const row = this.get("SELECT * FROM jobs WHERE id = ? AND tenant_id = ?", id, this.tenantId);
    return row ? toJob(row) : undefined;
  }

  async listDependencies(jobId: string): Promise<Dependency[]> {
    return this.all("SELECT parent_id, on_failure FROM job_dependencies WHERE child_id = ? AND tenant_id = ? ORDER BY parent_id", jobId, this.tenantId).map(
      (r) => ({ jobId: s(r.parent_id), onFailure: s(r.on_failure) as FailurePolicy }),
    );
  }

  async listDependencyJobs(jobId: string, opts: { after?: string; limit?: number; visibleOnly?: boolean } = {}): Promise<LinkedJob[]> {
    return this.all(
      `SELECT d.on_failure AS edge_on_failure, p.* FROM job_dependencies d
         JOIN jobs p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
        WHERE d.child_id = ? AND d.tenant_id = ? AND (? IS NULL OR d.parent_id > ?)
          AND (? = 0 OR d.on_failure <> 'ignore' OR p.state NOT IN (${FAILED_SQL}))
        ORDER BY d.parent_id LIMIT ?`,
      jobId,
      this.tenantId,
      opts.after ?? null,
      opts.after ?? null,
      opts.visibleOnly ? 1 : 0,
      opts.limit ?? -1,
    ).map((r) => ({ onFailure: s(r.edge_on_failure) as FailurePolicy, job: toJob(r) }));
  }

  async listDependentJobs(jobId: string, page: { cursor?: string; limit?: number }): Promise<Page<LinkedJob>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = this.all(
      `SELECT d.on_failure AS edge_on_failure, c.* FROM job_dependencies d
         JOIN jobs c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
        WHERE d.parent_id = ? AND d.tenant_id = ? AND (? IS NULL OR d.child_id < ?)
        ORDER BY d.child_id DESC LIMIT ?`,
      jobId,
      this.tenantId,
      page.cursor ?? null,
      page.cursor ?? null,
      limit + 1,
    );
    const items = rows.slice(0, limit).map((r) => ({ onFailure: s(r.edge_on_failure) as FailurePolicy, job: toJob(r) }));
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.job.id : null };
  }

  async listJobs(filter: JobFilter): Promise<Page<Job>> {
    const f = checkJobFilter(filter);
    const rows = this.matching(f, null, f.limit + 1, "*");
    const items = rows.slice(0, f.limit).map(toJob);
    const nextCursor = rows.length > f.limit ? items[items.length - 1]!.id : null;
    return { items, nextCursor };
  }

  /**
   * The jobs a checked filter matches (ids below its cursor), and with `states`, only those in one
   * of them; newest first, at most `limit`: whole rows (`*`), or their ids. listJobs, previews and
   * bulk candidates all read through this.
   */
  private matching(f: CheckedJobFilter, states: JobState[] | null, limit: number, columns: "*" | "id"): Row[] {
    if (states !== null && states.length === 0) return [];
    const where: string[] = ["tenant_id = ?"];
    const params: SQLInputValue[] = [this.tenantId];
    if (f.queue) {
      where.push("queue = ?");
      params.push(f.queue);
    }
    if (f.state) {
      where.push("state = ?");
      params.push(f.state);
    }
    if (states !== null) {
      where.push(`state IN (${states.map(() => "?").join(", ")})`);
      params.push(...states);
    }
    if (f.name) {
      where.push("name = ?");
      params.push(f.name);
    }
    if (f.scheduleId) {
      where.push("schedule_id = ?");
      params.push(f.scheduleId);
    }
    if (f.batchId) {
      where.push("batch_id = ?");
      params.push(f.batchId);
    }
    if (f.concurrencyKey !== undefined) {
      where.push("concurrency_key = ?");
      params.push(f.concurrencyKey);
    }
    if (f.createdFrom !== undefined) {
      where.push("created_at >= ?");
      params.push(f.createdFrom);
    }
    if (f.createdBefore !== undefined) {
      where.push("created_at < ?");
      params.push(f.createdBefore);
    }
    if (f.cursor) {
      where.push("id < ?");
      params.push(f.cursor);
    }
    if (f.tags.length === 0) {
      return this.c.db.prepare(`SELECT ${columns} FROM jobs WHERE ${where.join(" AND ")} ORDER BY id DESC LIMIT ?`).all(...params, limit) as Row[];
    }
    // A tag filter (docs/tags.md): one walk of a tag slot's index per arm (tagArms), each with
    // every other condition, newest first and cut at `limit`; the arms are merged by id. The
    // outer query reads the rows, and its tenant condition keeps them this tenant's.
    const arms: string[] = [];
    const armParams: SQLInputValue[] = [];
    for (const arm of tagArms(f.tags, f.tagMatch)) {
      const conds = [...where, `${tagSlot(arm.slot)} = ?`, ...arm.has.map(() => HAS_TAG), ...arm.lacks.map(() => `NOT ${HAS_TAG}`)];
      arms.push(`SELECT id FROM (SELECT id FROM jobs WHERE ${conds.join(" AND ")} ORDER BY id DESC LIMIT ?)`);
      armParams.push(...params, arm.tag, ...arm.has, ...arm.lacks, limit);
    }
    return this.c.db
      .prepare(`SELECT ${columns} FROM jobs WHERE tenant_id = ? AND id IN (${arms.join(" UNION ALL ")} ORDER BY id DESC LIMIT ?) ORDER BY id DESC`)
      .all(this.tenantId, ...armParams, limit) as Row[];
  }

  async countJobs(queue?: string): Promise<QueueCounts> {
    const rows = queue
      ? this.all("SELECT state, COUNT(*) AS n FROM jobs WHERE tenant_id = ? AND queue = ? GROUP BY state", this.tenantId, queue)
      : this.all("SELECT state, COUNT(*) AS n FROM jobs WHERE tenant_id = ? GROUP BY state", this.tenantId);
    const counts = emptyCounts();
    for (const r of rows) counts[r.state as JobState] = Number(r.n);
    return counts;
  }

  async countActive(queue: string): Promise<number> {
    return this.activeIn(queue);
  }

  private activeIn(queue: string): number {
    const row = this.get("SELECT COUNT(*) AS n FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'active'", this.tenantId, queue);
    return Number(row?.n ?? 0);
  }

  async oldestWaiting(queue: string): Promise<number | null> {
    const row = this.get(
      "SELECT MIN(run_at) AS t FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting'",
      this.tenantId,
      queue,
    );
    return row?.t == null ? null : Number(row.t);
  }

  async listGroups(queue: string, page: { after?: string; limit?: number; now: number }): Promise<Page<GroupStatus>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const after = page.after ?? "";
    // The next limit + 1 names after `after` from each source: groups served before, and groups
    // with jobs waiting or running (stepping through the claim index, one probe per group).
    const keys = this.all(
      "SELECT group_key FROM job_groups WHERE tenant_id = ? AND queue = ? AND group_key > ? ORDER BY group_key LIMIT ?",
      this.tenantId,
      queue,
      after,
      limit + 1,
    ).map((r) => s(r.group_key));
    for (const state of ["waiting", "active"]) keys.push(...this.nextGroups(queue, state, after, limit + 1));
    const shown = [...new Set(keys)].sort(byteOrder).slice(0, limit + 1);
    if (shown.length === 0) return { items: [], nextCursor: null };
    const placeholders = shown.map(() => "?").join(", ");
    const counts = this.all(
      `SELECT group_key, 'waiting' AS state, count(*) AS n FROM jobs
        WHERE tenant_id = ? AND queue = ? AND state = 'waiting' AND group_key IN (${placeholders}) GROUP BY group_key
       UNION ALL
       SELECT group_key, 'active' AS state, count(*) AS n FROM jobs
        WHERE tenant_id = ? AND queue = ? AND state = 'active' AND group_key IN (${placeholders}) GROUP BY group_key`,
      this.tenantId,
      queue,
      ...shown,
      this.tenantId,
      queue,
      ...shown,
    );
    const rows = this.all(
      `SELECT group_key, served_at, tokens, refilled_at FROM job_groups WHERE tenant_id = ? AND queue = ? AND group_key IN (${placeholders})`,
      this.tenantId,
      queue,
      ...shown,
    );
    const settings = await this.getQueue(queue);
    return groupPage(shown, limit, counts, rows, settings && groupLimitsOf(settings), page.now);
  }

  /** Up to `limit` names of groups (not '') with jobs in `state` in a queue, after `after`, in order: one probe of the claim index each. */
  private nextGroups(queue: string, state: string, after: string, limit: number): string[] {
    return this.all(
      `WITH RECURSIVE g(k, n) AS (
         SELECT (SELECT group_key FROM jobs WHERE tenant_id = ? AND queue = ? AND state = ? AND group_key > ? ORDER BY group_key LIMIT 1), 1
         UNION ALL
         SELECT (SELECT j.group_key FROM jobs j WHERE j.tenant_id = ? AND j.queue = ? AND j.state = ? AND j.group_key > g.k ORDER BY j.group_key LIMIT 1), g.n + 1
           FROM g WHERE g.k IS NOT NULL AND g.n < ?)
       SELECT k FROM g WHERE k IS NOT NULL`,
      this.tenantId,
      queue,
      state,
      after,
      this.tenantId,
      queue,
      state,
      limit,
    ).map((r) => s(r.k));
  }

  async claimNext(p: ClaimParams): Promise<ClaimResult | undefined> {
    checkClaim(p);
    // A cheap look without the write lock first, so that idle workers polling empty (or full,
    // paused, or breaker-held) queues don't queue up for it. Only a hint: the decision is made again below,
    // inside the transaction, where nothing can change under it. What a claim ran into is
    // counted once, in memory (claimStats): from the look that ended it.
    let seen = newClaimSeen();
    if (this.claimable(p, seen) === undefined) {
      countClaim(this.c.claimStats, this.tenantId, seen, false);
      return undefined;
    }
    seen = newClaimSeen();
    const claimed = this.tx(() => {
      const pick = this.claimable(p, seen);
      if (pick === undefined) return undefined;
      const row = this.get(
        `UPDATE jobs SET state = 'active', attempts = attempts + 1, worker_id = ?, lease_token = ?,
           lease_expires_at = ?, started_at = ?, updated_at = ?, progress = 0
         WHERE id = ? AND state = 'waiting' AND (expires_at IS NULL OR expires_at > ?) AND tenant_id = ?
         RETURNING *`,
        p.workerId,
        p.leaseToken,
        p.leaseExpiresAt,
        p.now,
        p.now,
        pick.id,
        p.now,
        this.tenantId,
      );
      if (!row) return undefined;
      const job = toJob(row);
      // The job's queue pays one token, read above under the same write lock.
      const tokens = pick.tokens.get(job.queue);
      if (tokens !== undefined) this.takeToken(job.queue, tokens, p.now);
      // Its group has had its turn: the queue's other groups with ready jobs come before it again.
      // With a group rate limit, it also pays one of its group's tokens (read above, under the lock).
      if (pick.turn) this.recordTurn(job.queue, job.group ?? "", p.now, pick.turn.tokens);
      this.insertEventRow(job.id, "claimed", { workerId: p.workerId, attempt: job.attempts }, p.now);
      return { job, events: this.recordEvents({ kind: "claim", job, workerId: p.workerId, at: p.now, aged: pick.aged }) };
    });
    countClaim(this.c.claimStats, this.tenantId, seen, claimed !== undefined);
    return claimed;
  }

  /**
   * The id of the job claimNext would lease right now, if any; the tokens of the rate-limited
   * queues it looked in; and whether the job was taken in its group's turn (inTurn).
   *
   * A queue with grouped jobs waiting offers the next job of the group whose turn it is
   * (groupHead); the other queues, as before groups, their best job (they have only ungrouped
   * jobs waiting: group_key = '' changes nothing but lets the claim index give the order). A
   * queue with aging on offers its oldest aged job instead, if it has one (of the group whose turn
   * it is, in a grouped queue). The best of those (bestCandidate: aged first, oldest first; then
   * by priority, then run_at, then id) is the one.
   */
  private claimable(p: ClaimParams, seen: ClaimSeen): { id: string; tokens: Map<string, number>; turn?: { tokens?: number }; aged: boolean } | undefined {
    // The worker: one registered in this tenant may claim only while active (not draining, stale
    // or left); one that never registered claims as it always did. Claims and the registry's
    // changes are serialized by the write lock (the claim is decided inside the transaction), so no
    // state change slips between them.
    if (this.get("SELECT 1 AS x FROM workers me WHERE me.tenant_id = ? AND me.id = ? AND me.state <> 'active'", this.tenantId, p.workerId) !== undefined) return undefined;
    const tokens = new Map<string, number>();
    const limits = new Map<string, GroupLimits>();
    const aging = new Map<string, number>();
    const throttled: string[] = [];
    const queues = [...new Set(p.queues)].filter((q) => !p.exclude?.includes(q) && this.hasRoom(q, p.now, tokens, limits, aging, throttled));
    const found = queues.length === 0 ? undefined : this.pickClaimable(queues, p, tokens, limits, aging, seen);
    // Nothing to take, and a queue was left out for its rate limit: throttled, if it had jobs due.
    if (!found && throttled.length > 0) seen.throttled = this.anyDue(throttled, p.now);
    return found;
  }

  /** Whether any of `queues` has a due waiting job (for the throttled-claims count only). */
  private anyDue(queues: string[], now: number): boolean {
    const placeholders = queues.map(() => "?").join(", ");
    return this.get(`SELECT 1 AS x FROM jobs WHERE tenant_id = ? AND state = 'waiting' AND queue IN (${placeholders}) AND run_at <= ? LIMIT 1`, this.tenantId, ...queues, now) !== undefined;
  }

  /** claimable's choice among the queues that have room. */
  private pickClaimable(
    queues: string[],
    p: ClaimParams,
    tokens: Map<string, number>,
    limits: Map<string, GroupLimits>,
    aging: Map<string, number>,
    seen: ClaimSeen,
  ): { id: string; tokens: Map<string, number>; turn?: { tokens?: number }; aged: boolean } | undefined {
    const grouped = new Set(queues.filter((q) => this.hasGroups(q)));
    const plain = queues.filter((q) => !grouped.has(q));
    const candidates: (ClaimCandidate & { groupTokens?: number })[] = [];
    if (plain.length > 0) {
      const placeholders = plain.map(() => "?").join(", ");
      const row = this.get(
        `SELECT id, priority, run_at FROM jobs
          WHERE tenant_id = ? AND queue IN (${placeholders}) AND state = 'waiting' AND run_at <= ? AND group_key = ''
            AND (expires_at IS NULL OR expires_at > ?)
            AND ${groupHasRoom("jobs")}
            AND (required_labels IS NULL OR NOT EXISTS (SELECT 1 FROM json_each(required_labels) need WHERE need.value NOT IN (SELECT have.value FROM workers w, json_each(w.labels) have WHERE w.tenant_id = ? AND w.id = ?)))
          ORDER BY priority DESC, run_at ASC, id ASC
          LIMIT 1`,
        this.tenantId,
        ...plain,
        p.now,
        p.now,
        this.tenantId,
        p.workerId,
      );
      if (row) candidates.push({ id: String(row.id), priority: Number(row.priority), runAt: Number(row.run_at), inTurn: false });
      // Aging: a plain queue's oldest aged job, if it has one, comes before its best job.
      for (const queue of plain) {
        const agingMs = aging.get(queue);
        const aged = agingMs === undefined ? undefined : this.agedHead(queue, "", p.now - agingMs, p.workerId, p.now);
        if (aged) candidates.push({ ...aged, inTurn: false, aged: true });
      }
    }
    for (const queue of grouped) {
      const queueLimits = limits.get(queue);
      let head: { id: string; priority: number; runAt: number; group?: string } | undefined;
      let groupTokens: number | undefined;
      if (queueLimits) {
        // Per-group limits: the first group in turn order that is not at one of them.
        const open = firstOpenGroup(this.groupHeadsLimited(queue, p.now, p.workerId), queueLimits, p.now, seen.skipped);
        head = open?.head;
        groupTokens = open?.tokens;
      } else {
        head = this.groupHead(queue, p.now, p.workerId);
      }
      if (!head) continue;
      // Aging: the group whose turn it is offers its oldest aged job, if it has one.
      const agingMs = aging.get(queue);
      if (agingMs !== undefined) {
        const group = head.group ?? s(this.get("SELECT group_key FROM jobs WHERE id = ? AND tenant_id = ?", head.id, this.tenantId)!.group_key);
        const aged = this.agedHead(queue, group, p.now - agingMs, p.workerId, p.now);
        if (aged) {
          candidates.push({ ...aged, inTurn: true, aged: true, groupTokens });
          continue;
        }
      }
      candidates.push({ id: head.id, priority: head.priority, runAt: head.runAt, inTurn: true, groupTokens });
    }
    const best = bestCandidate(candidates);
    return best ? { id: best.id, tokens, aged: best.aged === true, ...(best.inTurn ? { turn: { tokens: best.groupTokens } } : {}) } : undefined;
  }

  /**
   * Priority aging: the oldest job of a queue's group ('' for jobs without one) that was ready
   * (run_at) at or before `cutoff` (now - agingMs), if any. The claim index orders each priority
   * level by run_at, so the oldest job is the first job of one of the levels: this steps through
   * the group's levels (one probe each) and takes the oldest of their first jobs. No index on
   * ready time is needed (docs/fairness.md).
   */
  private agedHead(queue: string, group: string, cutoff: number, workerId: string, now: number): { id: string; priority: number; runAt: number } | undefined {
    const row = this.get(
      `WITH RECURSIVE lv(p) AS (
         SELECT (SELECT priority FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting' AND group_key = ? ORDER BY priority DESC LIMIT 1)
         UNION ALL
         SELECT (SELECT j.priority FROM jobs j WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key = ? AND j.priority < lv.p
                  ORDER BY j.priority DESC LIMIT 1)
           FROM lv WHERE lv.p IS NOT NULL)
       SELECT h.id, h.priority, h.run_at
         FROM lv
         JOIN jobs h ON h.id = (SELECT j.id FROM jobs j
                                 WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key = ? AND j.priority = lv.p
                                   AND (j.expires_at IS NULL OR j.expires_at > ?)
                                   AND ${groupHasRoom("j")}
                                   AND (j.required_labels IS NULL OR NOT EXISTS (SELECT 1 FROM json_each(j.required_labels) need WHERE need.value NOT IN (SELECT have.value FROM workers w, json_each(w.labels) have WHERE w.tenant_id = ? AND w.id = ?)))
                                 ORDER BY j.run_at ASC, j.id ASC LIMIT 1)
        WHERE h.run_at <= ?
        ORDER BY h.run_at ASC, h.id ASC
        LIMIT 1`,
      this.tenantId,
      queue,
      group,
      this.tenantId,
      queue,
      group,
      this.tenantId,
      queue,
      group,
      now,
      this.tenantId,
      workerId,
      cutoff,
    );
    return row ? { id: String(row.id), priority: Number(row.priority), runAt: Number(row.run_at) } : undefined;
  }

  /** Whether a queue has grouped jobs waiting (one probe of the claim index). */
  private hasGroups(queue: string): boolean {
    return this.get("SELECT 1 AS x FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting' AND group_key > '' LIMIT 1", this.tenantId, queue) !== undefined;
  }

  /**
   * The next job of a grouped queue: from the group that was served longest ago (never: first),
   * among those with a job due at `now`, its best job. Ties (groups never served) go to the best
   * job. Jobs without a group are one more group (''). One probe of the claim index per group
   * with jobs waiting (the recursive part steps from one group to the next).
   */
  private groupHead(queue: string, now: number, workerId: string): { id: string; priority: number; runAt: number } | undefined {
    const row = this.get(
      `WITH RECURSIVE g(k) AS (
         SELECT (SELECT group_key FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting' ORDER BY group_key LIMIT 1)
         UNION ALL
         SELECT (SELECT j.group_key FROM jobs j WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key > g.k ORDER BY j.group_key LIMIT 1)
           FROM g WHERE g.k IS NOT NULL)
       SELECT h.id, h.priority, h.run_at
         FROM g
         JOIN jobs h ON h.id = (SELECT j.id FROM jobs j
                                 WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key = g.k AND j.run_at <= ?
                                   AND (j.expires_at IS NULL OR j.expires_at > ?)
                                   AND ${groupHasRoom("j")}
                                   AND (j.required_labels IS NULL OR NOT EXISTS (SELECT 1 FROM json_each(j.required_labels) need WHERE need.value NOT IN (SELECT have.value FROM workers w, json_each(w.labels) have WHERE w.tenant_id = ? AND w.id = ?)))
                                 ORDER BY j.priority DESC, j.run_at ASC, j.id ASC LIMIT 1)
         LEFT JOIN job_groups t ON t.tenant_id = ? AND t.queue = ? AND t.group_key = g.k
        ORDER BY t.turn IS NOT NULL, t.turn, h.priority DESC, h.run_at ASC, h.id ASC
        LIMIT 1`,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      now,
      now,
      this.tenantId,
      workerId,
      this.tenantId,
      queue,
    );
    return row ? { id: String(row.id), priority: Number(row.priority), runAt: Number(row.run_at) } : undefined;
  }

  /**
   * The groups of a queue with per-group limits (under the write lock): like groupHead, but every
   * group with a job due, in turn order, with how many of its jobs are active and its bucket, for
   * firstOpenGroup to pass over the groups at a limit. Jobs without a group ('') are not counted:
   * no group limit applies to them.
   */
  private groupHeadsLimited(queue: string, now: number, workerId: string): GroupHeadRow[] {
    return this.all(
      `WITH RECURSIVE g(k) AS (
         SELECT (SELECT group_key FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting' ORDER BY group_key LIMIT 1)
         UNION ALL
         SELECT (SELECT j.group_key FROM jobs j WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key > g.k ORDER BY j.group_key LIMIT 1)
           FROM g WHERE g.k IS NOT NULL)
       SELECT h.id, h.priority, h.run_at, g.k AS group_key, t.tokens, t.refilled_at,
              CASE WHEN g.k = '' THEN 0
                   ELSE (SELECT count(*) FROM jobs a WHERE a.tenant_id = ? AND a.queue = ? AND a.state = 'active' AND a.group_key = g.k) END AS active
         FROM g
         JOIN jobs h ON h.id = (SELECT j.id FROM jobs j
                                 WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'waiting' AND j.group_key = g.k AND j.run_at <= ?
                                   AND (j.expires_at IS NULL OR j.expires_at > ?)
                                   AND ${groupHasRoom("j")}
                                   AND (j.required_labels IS NULL OR NOT EXISTS (SELECT 1 FROM json_each(j.required_labels) need WHERE need.value NOT IN (SELECT have.value FROM workers w, json_each(w.labels) have WHERE w.tenant_id = ? AND w.id = ?)))
                                 ORDER BY j.priority DESC, j.run_at ASC, j.id ASC LIMIT 1)
         LEFT JOIN job_groups t ON t.tenant_id = ? AND t.queue = ? AND t.group_key = g.k
        ORDER BY t.turn IS NOT NULL, t.turn, h.priority DESC, h.run_at ASC, h.id ASC`,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      now,
      now,
      this.tenantId,
      workerId,
      this.tenantId,
      queue,
    ).map(toGroupHead);
  }

  /**
   * A grouped queue served `group` at `now` (under the write lock): it goes to the back of the
   * queue's turns. `tokens`: the group's tokens before this claim, if it has a rate limit; one
   * is taken.
   */
  private recordTurn(queue: string, group: string, now: number, tokens?: number): void {
    const next = Number(this.get("SELECT coalesce(max(turn), 0) + 1 AS n FROM job_groups WHERE tenant_id = ? AND queue = ?", this.tenantId, queue)!.n);
    this.run(
      `INSERT INTO job_groups (queue, group_key, turn, served_at, tokens, refilled_at, tenant_id) VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (tenant_id, queue, group_key) DO UPDATE SET turn = excluded.turn, served_at = excluded.served_at,
         tokens = coalesce(excluded.tokens, tokens),
         refilled_at = CASE WHEN excluded.tokens IS NULL THEN refilled_at ELSE max(coalesce(refilled_at, excluded.refilled_at), excluded.refilled_at) END`,
      queue,
      group,
      next,
      now,
      tokens === undefined ? null : tokens - 1,
      tokens === undefined ? null : now,
      this.tenantId,
    );
  }

  /**
   * Whether a queue may start another job at `now` (claimLimit): not paused, open by its hours,
   * its circuit breaker
   * not open, below its concurrency limit (0 = none) or, half-open, below its probes, and, with a
   * rate limit, holding at least one token. A rate-limited queue's tokens are put in `tokens`. Only
   * a queue with a breaker (breaker_probes is NULL for one without) also reads its breaker's state.
   */
  private hasRoom(queue: string, now: number, tokens: Map<string, number>, limits: Map<string, GroupLimits>, aging: Map<string, number>, throttled: string[]): boolean {
    const q = this.get(
      `SELECT q.paused, q.concurrency, q.hours, q.breaker_probes, ${BUCKET_TOKENS} AS tokens,
              q.group_concurrency, q.group_rate_limit_max, q.group_rate_limit_interval_ms, q.aging_ms
         FROM queues q LEFT JOIN rate_limit_buckets b ON b.tenant_id = q.tenant_id AND b.queue = q.name
        WHERE q.tenant_id = ? AND q.name = ?`,
      now,
      this.tenantId,
      queue,
    );
    if (!q) return true; // never configured: defaults, no limits
    const probes = q.breaker_probes === null || q.breaker_probes === undefined ? null : Number(q.breaker_probes);
    const breaker = probes === null ? undefined : this.breakerRow(queue);
    const limit = claimLimit(
      { paused: Number(q.paused) === 1, concurrency: Number(q.concurrency), breakerProbes: probes, breakerState: breaker?.state ?? null, breakerOpenUntil: breaker?.openUntil ?? null },
      now,
    );
    if (limit === null) return false;
    // Open by its hours at the claim's `now`, after the pause; hours that don't read back close it.
    if (q.hours !== null && q.hours !== undefined && !openByStoredHours(String(q.hours), now)) return false;
    const groupLimits = groupLimitsOf({ groupConcurrency: Number(q.group_concurrency), groupRateLimitMax: Number(q.group_rate_limit_max), groupRateLimitIntervalMs: Number(q.group_rate_limit_interval_ms) });
    if (groupLimits) limits.set(queue, groupLimits);
    if (Number(q.aging_ms) > 0) aging.set(queue, Number(q.aging_ms));
    if (q.tokens !== null) {
      if (Number(q.tokens) < 1) {
        throttled.push(queue);
        return false;
      }
      tokens.set(queue, Number(q.tokens));
    }
    return limit <= 0 || this.activeIn(queue) < limit;
  }

  /** Write a queue's bucket after a claim took one of its `available` tokens at `now` (under the write lock). */
  private takeToken(queue: string, available: number, now: number): void {
    this.run(
      `INSERT INTO rate_limit_buckets (queue, tokens, refilled_at, tenant_id) VALUES (?, ?, ?, ?)
       ON CONFLICT (tenant_id, queue) DO UPDATE SET tokens = excluded.tokens, refilled_at = max(refilled_at, excluded.refilled_at)`,
      queue,
      available - 1,
      now,
      this.tenantId,
    );
  }

  // ---------------------------------------------------------------------------------------------
  // The worker registry: one statement per call (see TenantStore)

  async registerWorker(worker: NewWorker, now: number, opts: WorkerRegisterOptions = {}): Promise<WorkerChange> {
    const w = workerRegistration(worker);
    return this.tx(() => {
      // Under the write lock: whether it holds a slot already, then the write, then the count.
      const limit = effectiveQuota(this.quotas(), "maxWorkers", opts.defaults);
      const held = limit !== null && this.get("SELECT 1 AS x FROM workers WHERE tenant_id = ? AND id = ? AND state IN ('active', 'draining')", this.tenantId, w.id) !== undefined;
      const row = this.get(
        `INSERT INTO workers (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id, drain_deadline, name, version, host, concurrency)
         VALUES (?, ?, ?, 'active', ?, ?, ?, ?, NULL, ?, ?, ?, ?)
         ON CONFLICT (tenant_id, id) DO UPDATE SET labels = excluded.labels, queues = excluded.queues, state = 'active',
           registered_at = excluded.registered_at, last_heartbeat_at = excluded.last_heartbeat_at, state_changed_at = excluded.state_changed_at,
           drain_deadline = NULL, name = excluded.name, version = excluded.version, host = excluded.host, concurrency = excluded.concurrency
         RETURNING *`,
        w.id,
        w.labels,
        w.queues,
        now,
        now,
        now,
        this.tenantId,
        w.name,
        w.version,
        w.host,
        w.concurrency,
      );
      if (limit !== null && !held) overQuota("maxWorkers", limit, this.count("maxWorkers", now, limit + 1));
      const registered = toWorker(row!);
      if (opts.audit) this.writeAudit(opts.audit);
      return { worker: registered, events: this.recordEvents({ kind: "worker", type: "worker.registered", worker: registered, at: now }) };
    });
  }

  async heartbeatWorker(id: string, now: number): Promise<WorkerRecord | undefined> {
    checkRegistryWorkerId(id);
    const row = this.get(
      "UPDATE workers SET last_heartbeat_at = max(last_heartbeat_at, ?) WHERE tenant_id = ? AND id = ? AND state IN ('active', 'draining') RETURNING *",
      now,
      this.tenantId,
      id,
    );
    return row ? toWorker(row) : undefined;
  }

  async drainWorker(id: string, now: number, opts: { deadline?: number | null; audit?: AuditInput } = {}): Promise<WorkerChange | undefined> {
    checkRegistryWorkerId(id);
    const deadline = drainDeadline(opts.deadline);
    // In one write transaction: the change if the worker is active, else the worker as it is if
    // it is draining already (no change, no event).
    return this.tx(() => {
      const row = this.get(
        "UPDATE workers SET state = 'draining', state_changed_at = ?, drain_deadline = ? WHERE tenant_id = ? AND id = ? AND state = 'active' RETURNING *",
        now,
        deadline,
        this.tenantId,
        id,
      );
      if (row) {
        const worker = toWorker(row);
        if (opts.audit) this.writeAudit(opts.audit);
        return { worker, events: this.recordEvents({ kind: "worker", type: "worker.draining", worker, at: now }) };
      }
      const already = this.get("SELECT * FROM workers WHERE tenant_id = ? AND id = ? AND state = 'draining'", this.tenantId, id);
      return already ? { worker: toWorker(already), events: [] } : undefined;
    });
  }

  async resumeWorker(id: string, now: number, opts: { audit?: AuditInput } = {}): Promise<WorkerChange | undefined> {
    checkRegistryWorkerId(id);
    return this.tx(() => {
      const row = this.get(
        "UPDATE workers SET state = 'active', state_changed_at = ?, drain_deadline = NULL WHERE tenant_id = ? AND id = ? AND state = 'draining' RETURNING *",
        now,
        this.tenantId,
        id,
      );
      if (row) {
        const worker = toWorker(row);
        if (opts.audit) this.writeAudit(opts.audit);
        return { worker, events: this.recordEvents({ kind: "worker", type: "worker.resumed", worker, at: now }) };
      }
      const already = this.get("SELECT * FROM workers WHERE tenant_id = ? AND id = ? AND state = 'active'", this.tenantId, id);
      return already ? { worker: toWorker(already), events: [] } : undefined;
    });
  }

  async sweepWorkers(p: WorkerSweepParams): Promise<WorkerSweep> {
    const before = staleBefore(p.now, p.timeoutMs);
    const limit = sweepBatch(p.limit);
    // One write transaction: it holds the database's only write lock from its first statement, so
    // nothing commits in between (no claim either). Each update states its own condition; nothing
    // is read first and then written.
    return this.tx(() => {
      // Overdue workers, active or draining (a draining worker that stops heartbeating is stale).
      const stale = this.all(
        `UPDATE workers SET state = 'stale', state_changed_at = ?
          WHERE tenant_id = ? AND id IN (
            SELECT id FROM workers WHERE tenant_id = ? AND state IN ('active', 'draining') AND last_heartbeat_at < ? ORDER BY last_heartbeat_at, id LIMIT ?)
          RETURNING *`,
        p.now,
        this.tenantId,
        this.tenantId,
        before,
        limit,
      )
        .map(toWorker)
        .sort(byWorkerId);
      // Draining workers done draining: past their deadline, or with no running job left once
      // they have heartbeat since the drain began (so a live worker hears it is draining before
      // it is found gone); not overdue (those are stale, above, even beyond this batch's limit).
      // (The first state term only lets SQLite use the index of active and draining workers.)
      const left = this.all(
        `UPDATE workers SET state = 'left', state_changed_at = ?
          WHERE tenant_id = ? AND id IN (
            SELECT w.id FROM workers w
             WHERE w.tenant_id = ? AND w.state IN ('active', 'draining') AND w.state = 'draining' AND w.last_heartbeat_at >= ?
               AND (w.drain_deadline < ?
                    OR (w.last_heartbeat_at > w.state_changed_at
                        AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = ? AND j.state = 'active' AND j.worker_id = w.id)))
             ORDER BY w.id LIMIT ?)
          RETURNING *`,
        p.now,
        this.tenantId,
        this.tenantId,
        before,
        p.now,
        this.tenantId,
        limit,
      )
        .map(toWorker)
        .sort(byWorkerId);
      // Running jobs of stale or left workers (changed just now, or left over by an earlier
      // batch), through the index of running jobs by worker (only running jobs are in it). Any of
      // them, in no particular order: ordering by id would make the planner walk every job of the
      // tenant. The claim counted the attempt; it stays used.
      const jobs = this.all(
        `UPDATE jobs SET state = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'waiting' END,
                run_at = CASE WHEN attempts >= max_attempts THEN run_at ELSE ? END,
                finished_at = CASE WHEN attempts >= max_attempts THEN ? ELSE NULL END,
                last_error = 'worker ' || worker_id || CASE (SELECT g.state FROM workers g WHERE g.tenant_id = ? AND g.id = jobs.worker_id)
                  WHEN 'left' THEN ' did not finish draining by its deadline (handed over)' ELSE ' stopped sending heartbeats (stale)' END,
                updated_at = ?, lease_token = NULL, lease_expires_at = NULL
          WHERE tenant_id = ? AND state = 'active' AND id IN (
            SELECT j.id FROM jobs j
             WHERE j.tenant_id = ? AND j.state = 'active'
               AND EXISTS (SELECT 1 FROM workers w WHERE w.tenant_id = ? AND w.id = j.worker_id AND w.state IN ('stale', 'left'))
             LIMIT ?)
          RETURNING *`,
        p.now,
        p.now,
        this.tenantId,
        p.now,
        this.tenantId,
        this.tenantId,
        this.tenantId,
        limit,
      )
        .map(toJob)
        .sort(byWorkerId);
      // Why each was taken: its worker's state, as the updates above left it (under the same lock).
      const states = new Map(
        this.all("SELECT id, state FROM workers WHERE tenant_id = ? AND id IN (SELECT value FROM json_each(?))", this.tenantId, JSON.stringify([...new Set(jobs.map((j) => j.workerId))])).map(
          (r) => [s(r.id), s(r.state)],
        ),
      );
      const released: WorkerRelease[] = [];
      for (const job of jobs) {
        const reason = releaseReason(states.get(job.workerId!) ?? "");
        const h = releaseHistory(job, reason);
        this.insertEventRow(job.id, h.type, h.data, p.now);
        this.writeAudit({ actor: SYSTEM_ACTOR, action: RELEASE_RECORDS[reason].audit, targetId: job.id, at: p.now });
        const dead = job.state === "dead";
        const changed = this.transitioned(job.id, "active", dead ? this.settleDependents(job.id, p.now) : [], dead ? p.now : undefined);
        released.push({ ...changed, workerId: job.workerId!, reason });
      }
      const workers = [...stale.map((worker) => ({ type: "worker.stale" as const, worker })), ...left.map((worker) => ({ type: "worker.left" as const, worker }))];
      return { stale, left, released, events: this.recordEvents({ kind: "worker-release", workers, released, at: p.now }) };
    });
  }

  async getWorker(id: string): Promise<WorkerRecord | undefined> {
    checkRegistryWorkerId(id);
    const row = this.get("SELECT * FROM workers WHERE tenant_id = ? AND id = ?", this.tenantId, id);
    return row ? toWorker(row) : undefined;
  }

  async listWorkers(): Promise<WorkerRecord[]> {
    return this.all("SELECT * FROM workers WHERE tenant_id = ? ORDER BY id", this.tenantId).map(toWorker);
  }

  async findWorkers(filter: WorkerFilter): Promise<Page<WorkerRecord>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const after = filter.cursor ?? "";
    // By id; of one state through the index of (state, id), so a page reads only itself however
    // many workers of other states (old ones, that have left) come before it.
    const byId = (what: string, n: number) =>
      filter.state === undefined
        ? this.all(`SELECT ${what} FROM workers WHERE tenant_id = ? AND id > ? ORDER BY id LIMIT ?`, this.tenantId, after, n)
        : this.all(`SELECT ${what} FROM workers WHERE tenant_id = ? AND state = ? AND id > ? ORDER BY id LIMIT ?`, this.tenantId, filter.state, after, n);
    if (filter.label === undefined) {
      const rows = byId("*", limit + 1);
      const items = rows.slice(0, limit).map(toWorker);
      return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
    }
    // A label is in no index: the page looks at the next WORKER_LABEL_SCAN workers at most (a
    // bounded read, however many lack the label), and keeps those that have it.
    const examined = byId("id", WORKER_LABEL_SCAN).map((r) => s(r.id));
    if (examined.length === 0) return { items: [], nextCursor: null };
    const items = this.all(
      `SELECT * FROM workers
        WHERE tenant_id = ? AND id IN (SELECT value FROM json_each(?))
          AND EXISTS (SELECT 1 FROM json_each(workers.labels) l WHERE l.value = ?)
        ORDER BY id LIMIT ?`,
      this.tenantId,
      JSON.stringify(examined),
      filter.label,
      limit + 1,
    ).map(toWorker);
    return labelScanPage(items, limit, examined);
  }

  async countWorkers(): Promise<Record<WorkerStatus, number>> {
    const counts = Object.fromEntries(WORKER_STATES.map((st) => [st, 0])) as Record<WorkerStatus, number>;
    // Active and draining through their index; stale and left through theirs, bounded.
    for (const r of this.all("SELECT state, count(*) AS n FROM workers WHERE tenant_id = ? AND state IN ('active', 'draining') GROUP BY state", this.tenantId)) {
      counts[s(r.state) as WorkerStatus] = Number(r.n);
    }
    for (const state of ["stale", "left"] as const) {
      counts[state] = Number(
        this.get("SELECT count(*) AS n FROM (SELECT 1 FROM workers WHERE tenant_id = ? AND state IN ('stale', 'left') AND state = ? LIMIT ?)", this.tenantId, state, GONE_WORKERS_COUNTED)!.n,
      );
    }
    return counts;
  }

  async deleteOldWorkers(before: number, limit: number): Promise<string[]> {
    // One statement, its conditions checked by the write (under the write lock, nothing changes
    // between the pick and the delete): gone (stale or left) for long enough, and running nothing.
    // Through the index of gone workers, in no particular order (an order would sort every old
    // row before the limit: any old enough will do); the rows picked are deleted by key.
    return this.all(
      `DELETE FROM workers
        WHERE tenant_id = ? AND id IN (
          SELECT g.id FROM workers g
           WHERE g.tenant_id = ? AND g.state IN ('stale', 'left') AND g.state_changed_at < ?
             AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = ? AND j.state = 'active' AND j.worker_id = g.id)
           LIMIT ?)
        RETURNING id`,
      this.tenantId,
      this.tenantId,
      before,
      this.tenantId,
      sweepBatch(limit),
    ).map((r) => s(r.id));
  }

  async countUnroutableJobs(limit: number): Promise<number> {
    const row = this.get(
      `SELECT count(*) AS n FROM (SELECT id, required_labels FROM jobs WHERE tenant_id = ? AND state = 'waiting' AND required_labels IS NOT NULL ORDER BY id DESC LIMIT ?) c
        WHERE NOT EXISTS (
          SELECT 1 FROM workers w
           WHERE w.tenant_id = ? AND w.state = 'active'
             AND NOT EXISTS (SELECT 1 FROM json_each(c.required_labels) need WHERE need.value NOT IN (SELECT have.value FROM json_each(w.labels) have)))`,
      this.tenantId,
      Math.max(0, Math.min(limit, UNROUTABLE_SCAN)),
      this.tenantId,
    );
    return Number(row?.n ?? 0);
  }

  async listWorkerJobs(id: string): Promise<Job[]> {
    checkRegistryWorkerId(id);
    return this.all("SELECT * FROM jobs WHERE tenant_id = ? AND state = 'active' AND worker_id = ? ORDER BY id LIMIT ?", this.tenantId, id, MAX_PAGE).map(toJob);
  }

  async listUnroutableJobs(page: { cursor?: string; limit?: number }): Promise<Page<Job>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    // The candidates, newest first and bounded, from the index of labelled waiting jobs only.
    const examined = this.all(
      "SELECT id FROM jobs WHERE tenant_id = ? AND state = 'waiting' AND required_labels IS NOT NULL AND id < ? ORDER BY id DESC LIMIT ?",
      this.tenantId,
      page.cursor ?? AFTER_EVERY_ID,
      UNROUTABLE_SCAN,
    ).map((r) => s(r.id));
    if (examined.length === 0) return { items: [], nextCursor: null };
    // Those no active worker of the tenant can take: for every one, some required label is missing.
    const items = this.all(
      `SELECT * FROM jobs j
        WHERE j.tenant_id = ? AND j.id IN (SELECT value FROM json_each(?)) AND j.state = 'waiting' AND j.required_labels IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM workers w
             WHERE w.tenant_id = ? AND w.state = 'active'
               AND NOT EXISTS (SELECT 1 FROM json_each(j.required_labels) need WHERE need.value NOT IN (SELECT have.value FROM json_each(w.labels) have)))
        ORDER BY j.id DESC LIMIT ?`,
      this.tenantId,
      JSON.stringify(examined),
      this.tenantId,
      limit,
    ).map(toJob);
    return unroutablePage(items, limit, examined);
  }

  // Lease calls: each changes the job only while it is active and still holds the caller's
  // lease token, and reports whether it did.

  async extendLease(id: string, leaseToken: string, leaseExpiresAt: number, now: number): Promise<boolean> {
    return this.changed(
      `UPDATE jobs SET lease_expires_at = ?, updated_at = ?
        WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
      leaseExpiresAt,
      now,
      id,
      leaseToken,
      this.tenantId,
    );
  }

  async updateProgress(id: string, leaseToken: string, progress: number, now: number): Promise<boolean> {
    return this.changed(
      "UPDATE jobs SET progress = ?, updated_at = ? WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?",
      progress,
      now,
      id,
      leaseToken,
      this.tenantId,
    );
  }

  private changed(sql: string, ...params: SQLInputValue[]): boolean {
    return this.c.changed(sql, ...params);
  }

  async completeJob(id: string, leaseToken: string, result: Json | null, now: number, opts: TransitionOptions = {}): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const res = this.run(
        `UPDATE jobs SET state = 'completed', result = ?, finished_at = ?, updated_at = ?,
           progress = 1, lease_token = NULL, lease_expires_at = NULL, last_error = NULL
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
        result === null || result === undefined ? null : JSON.stringify(result),
        now,
        now,
        id,
        leaseToken,
        this.tenantId,
      );
      if (Number(res.changes) === 0) return undefined;
      this.insertEventRow(id, "completed", null, now);
      const changed = this.transitioned(id, "active", this.settleDependents(id, now), now);
      const breaker = this.countForBreaker(changed.job, "success", now, opts);
      return this.withEvents(changed, { kind: "complete", ...changed, at: now, breaker });
    });
  }

  async scheduleRetry(id: string, leaseToken: string, rawError: string, runAt: number, now: number, opts: TransitionOptions = {}): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.tx(() => {
      const res = this.run(
        `UPDATE jobs SET state = 'delayed', run_at = ?, last_error = ?, updated_at = ?,
           worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, ${DEADLINE_FROM}
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
        runAt,
        error,
        now,
        runAt, // the retry is due: a relative deadline counts from then
        id,
        leaseToken,
        this.tenantId,
      );
      if (Number(res.changes) === 0) return undefined;
      this.insertEventRow(id, "retry_scheduled", { error, delayMs: runAt - now }, now);
      const changed = this.transitioned(id, "active", []);
      const breaker = this.countForBreaker(changed.job, "failure", now, opts);
      return this.withEvents(changed, { kind: "retry-scheduled", job: changed.job, error, delayMs: runAt - now, at: now, breaker });
    });
  }

  async markDead(id: string, leaseToken: string, rawError: string, now: number, opts: MarkDeadOptions = {}): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.tx(() => {
      const res = this.run(
        `UPDATE jobs SET state = 'dead', last_error = ?, finished_at = ?, updated_at = ?,
           lease_token = NULL, lease_expires_at = NULL
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
        error,
        now,
        now,
        id,
        leaseToken,
        this.tenantId,
      );
      if (Number(res.changes) === 0) return undefined;
      const attempts = Number(this.get("SELECT attempts FROM jobs WHERE id = ? AND tenant_id = ?", id, this.tenantId)!.attempts);
      this.insertEventRow(id, "dead", { error, attempts }, now);
      const changed = this.transitioned(id, "active", this.settleDependents(id, now), now);
      const breaker = opts.unrecoverable ? undefined : this.countForBreaker(changed.job, "failure", now, opts);
      return this.withEvents(changed, { kind: "dead", ...changed, error, at: now, breaker });
    });
  }

  async cancelJob(id: string, now: number): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const before = this.jobRow(id);
      if (!before || !UNFINISHED_STATES.includes(before.state)) return undefined;
      return this.cancelFrom(before, now);
    });
  }

  async retryJob(id: string, now: number, given?: RetryDeadline, audit?: AuditInput): Promise<TransitionResult | undefined> {
    try {
      return this.tx(() => this.retryInTx(id, now, RETRYABLE_STATES, given, audit));
    } catch (err) {
      // Refusals are RetryConflicts inside (a bulk retry counts them): callers see the plain ConflictError.
      throw asConflict(err);
    }
  }

  /** retryJob's transition, inside the caller's transaction: a job in one of `from` only (else undefined). */
  private retryInTx(id: string, now: number, from: JobState[], given?: RetryDeadline, audit?: AuditInput): TransitionResult | undefined {
    const before = this.jobRow(id);
    const changed = this.retryOne(id, now, from, given);
    if (!changed) return undefined;
    // A retried job (and the dependents it revives) is unfinished again: it counts.
    this.enforce(["maxUnfinishedJobs"], now);
    if (audit && before) this.writeAudit(retryAudit(audit, before, changed.job));
    return this.withEvents(changed, { kind: "retry", ...changed, at: now });
  }

  /**
   * retryJob's change, in the caller's transaction (retryJob's, or retryBatch's for each job):
   * undefined if the job isn't in one of `from` (default: dead, cancelled or expired); a ConflictError if it can't come back.
   * Its deadline when it comes back is retryDeadline's (refused, changing nothing, if an absolute one has passed).
   */
  private retryOne(id: string, now: number, from: JobState[] = RETRYABLE_STATES, given?: RetryDeadline): Changed | undefined {
    const before = this.jobRow(id);
    if (!before || !from.includes(before.state)) return undefined;
    const deadline = retryDeadline(before, given, now);
    const parents = this.parentRows(id);
    // A job never runs without a dependency it was created with.
    const missing = parents.filter((p) => p.state === null).map((p) => p.id);
    if (missing.length > 0) throw new RetryConflict("dependency", retryMissingDependencies(id, missing));
    const failed = parents.find((p) => p.onFailure === "fail" && FAILED_STATES.includes(p.state!));
    if (failed) throw new RetryConflict("dependency", retryFailedDependency(failed));
    // Coming back would make it unfinished again: not while another unfinished job has its key.
    const holder = before.uniqueKey === null ? undefined : this.holderOfKey(before.queue, before.uniqueKey);
    if (holder) throw new RetryConflict("unique_key", retryKeyHeld(id, holder.id, before.uniqueKey!));
    const state: JobState = parents.some((p) => UNFINISHED_STATES.includes(p.state!)) ? "blocked" : "waiting";
    this.run(
      `UPDATE jobs SET state = ?, run_at = ?, updated_at = ?, finished_at = NULL, worker_id = NULL,
         lease_token = NULL, lease_expires_at = NULL, attempts = 0, terminated_by = NULL,
         expire_after_ms = ?, expires_at = ?
       WHERE id = ? AND state = ? AND tenant_id = ?`,
      state,
      now,
      now,
      deadline.expireAfterMs,
      // Relative: runnable from now if waiting; blocked: none until it is released.
      retriedExpiresAt(deadline, state, now),
      id,
      before.state,
      this.tenantId,
    );
    this.insertEventRow(id, "retried", { previousState: before.state, state }, now);
    return this.transitioned(id, before.state, this.reviveDependents(id, now));
  }

  /**
   * Cancel an unfinished job as read in this transaction (cancelJob, and a bulk cancel): its lease
   * ends, its dependents' policies are applied, its events recorded.
   */
  private cancelFrom(before: Job, now: number): TransitionResult {
    const id = before.id;
    this.run(
      `UPDATE jobs SET state = 'cancelled', finished_at = ?, updated_at = ?,
         lease_token = NULL, lease_expires_at = NULL
       WHERE id = ? AND state = ? AND tenant_id = ?`,
      now,
      now,
      id,
      before.state,
      this.tenantId,
    );
    this.insertEventRow(id, "cancelled", { previousState: before.state }, now);
    const changed = this.transitioned(id, before.state, this.settleDependents(id, now), now);
    return this.withEvents(changed, { kind: "cancel", ...changed, at: now });
  }

  // ---------------------------------------------------------------------------------------------
  // Bulk actions (TenantStore.previewBulk, bulkCandidates, applyBulk; docs/tags.md)

  async previewBulk(action: BulkAction | null, filter: BulkFilter, opts: { cap: number; sample: number }): Promise<BulkPreview> {
    const f = checkJobFilter(filter);
    const { cap, sample } = checkPreview(opts);
    const states = action === null ? null : bulkStates(action, f.state);
    const ids = this.matching(f, states, cap + 1, "id");
    return { count: Math.min(ids.length, cap), more: ids.length > cap, sample: sample > 0 ? this.matching(f, states, sample, "*").map(toJob) : [] };
  }

  async bulkCandidates(action: BulkAction, filter: BulkFilter, cursor: string | undefined, limit: number): Promise<BulkCandidates> {
    const f = checkJobFilter({ ...filter, cursor });
    const n = checkBulkLimit(limit, "limit");
    const rows = this.matching(f, bulkStates(action, f.state), n + 1, "*");
    return { jobs: rows.slice(0, n).map(toJob), more: rows.length > n };
  }

  async applyBulk(p: ApplyBulkParams): Promise<BulkApplyResult> {
    const f = checkJobFilter(p.filter);
    const cap = checkBulkLimit(p.cap, "cap");
    // Timed from here: the wait for the write lock counts (conveyor_bulk_apply_seconds).
    const started = performance.now();
    try {
      return this.applyBulkTx(p, f, cap, started);
    } catch (err) {
      // Rolled back, its samples with it: the failure is counted on its own, if it can be.
      try {
        this.tx(() => this.c.addMetricSamples(bulkMetrics(this.tenantId, p.action, undefined, started)));
      } catch {
        // The failure itself is what the caller must see.
      }
      throw err;
    }
  }

  private applyBulkTx(p: ApplyBulkParams, f: CheckedJobFilter, cap: number, started: number): BulkApplyResult {
    return this.tx(() => {
      const out = { changed: 0, dependents: 0, skipped: noSkips(), processed: 0, stoppedBy: null as BulkApplyResult["stoppedBy"], events: [] as RecordedEvent[] };
      // Deleting a job made within the window would make room under an enqueue rate quota.
      const rateWindow = p.action === "delete" && this.quotas().maxEnqueuePerMinute !== null;
      for (const matched of p.candidates) {
        if (out.changed + out.dependents >= cap) {
          out.stoppedBy = "cap";
          break;
        }
        // Decided now, on the job as it is in this transaction (the write lock is held).
        const job = this.jobRow(matched.id);
        if (!job || !unchangedSince(matched, job) || !matchesFilter(job, f) || !BULK_ACTION_STATES[p.action].includes(job.state)) {
          out.skipped.changed++;
          out.processed++;
          continue;
        }
        try {
          // Under a savepoint: a job that fails is undone alone.
          const res = this.c.savepoint(() => this.bulkOne(p.action, job, p.now, rateWindow));
          if ("skip" in res) out.skipped[res.skip]++;
          else {
            out.changed++;
            out.dependents += res.dependents.length;
            out.events.push(...res.events);
          }
          out.processed++;
        } catch (err) {
          if (err instanceof RetryConflict) {
            out.skipped[err.reason]++;
            out.processed++;
          } else if (err instanceof QuotaExceededError) {
            // Undone; the next retries would go past it too. Left for a later call.
            out.stoppedBy = "quota";
            break;
          } else throw err;
        }
      }
      const more = out.processed < p.candidates.length || p.moreMatched;
      this.writeAudit(bulkAudit(p.audit, out, more));
      // Its metrics commit with it: a batch is counted once, when it is done.
      this.c.addMetricSamples(bulkMetrics(this.tenantId, p.action, { ...out, more }, started));
      return { ...out, more };
    });
  }

  /** One job of a bulk action, unchanged since matched, in the call's transaction (under a savepoint). */
  private bulkOne(action: BulkAction, job: Job, now: number, rateWindow: boolean): { skip: BulkSkipReason } | { dependents: JobTransition[]; events: RecordedEvent[] } {
    switch (action) {
      case "cancel":
        return this.cancelFrom(job, now);
      case "retry":
        // Refusals are RetryConflicts (the call counts them); going past the job quota throws, and the savepoint undoes it.
        return this.retryInTx(job.id, now, BULK_ACTION_STATES.retry)!;
      case "delete":
        // As retention: a job an unfinished job depends on is kept for it.
        if (this.hasUnfinishedDependents(job.id)) return { skip: "dependents" };
        if (rateWindow && job.createdAt > now - ENQUEUE_RATE_WINDOW_MS) return { skip: "rate_window" };
        // Its history and its own edges go with it (ON DELETE CASCADE); edges to it stay, as after retention.
        this.run("DELETE FROM jobs WHERE id = ? AND tenant_id = ?", job.id, this.tenantId);
        return { dependents: [], events: [] };
    }
  }

  private hasUnfinishedDependents(id: string): boolean {
    return (
      this.get(
        `SELECT 1 FROM job_dependencies d JOIN jobs c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
          WHERE d.parent_id = ? AND d.tenant_id = ? AND c.state IN (${UNFINISHED_SQL}) LIMIT 1`,
        id,
        this.tenantId,
      ) !== undefined
    );
  }

  /**
   * Bring back, as blocked, the dependents that were cancelled because `id` failed, and theirs,
   * transitively. Each is then settled: it stays blocked (`id` is unfinished again) unless
   * another of its `fail` dependencies is still dead or cancelled, which cancels it again.
   */
  private reviveDependents(id: string, now: number): JobTransition[] {
    const out: JobTransition[] = [];
    const queue = [id];
    for (let i = 0; i < queue.length; i++) {
      const parentId = queue[i]!;
      for (const r of this.all("SELECT id FROM jobs WHERE terminated_by = ? AND state = 'cancelled' AND tenant_id = ? ORDER BY id", parentId, this.tenantId)) {
        const childId = s(r.id);
        const child = this.jobRow(childId)!;
        // Its unique key was taken while it was cancelled: it stays cancelled (it can be retried
        // once the other job finishes), and so do the jobs that were cancelled because of it.
        if (child.uniqueKey !== null && this.holderOfKey(child.queue, child.uniqueKey)) continue;
        this.run(
          `UPDATE jobs SET state = 'blocked', updated_at = ?, finished_at = NULL, terminated_by = NULL,
             last_error = NULL, attempts = 0, ${DEADLINE_FROM}
           WHERE id = ? AND state = 'cancelled' AND tenant_id = ?`,
          now,
          null, // blocked again: no relative deadline until it is released
          childId,
          this.tenantId,
        );
        this.insertEventRow(childId, "retried", { previousState: "cancelled", state: "blocked", dependencyId: parentId }, now);
        out.push({ job: this.jobRow(childId)!, from: "cancelled", cause: parentId });
        const settled = this.settleChild(childId, now, null);
        if (settled) out.push(settled);
        else queue.push(childId);
      }
    }
    return out;
  }

  async expireLease(params: ExpireLeaseParams): Promise<TransitionResult | undefined> {
    const p = { ...params, error: errorText(params.error) };
    return this.tx(() => {
      // Exactly the lease that was read: a heartbeat since then moved lease_expires_at, a new
      // claim changed lease_token, and finishing, failing or cancelling changed the state.
      const sameLease = "WHERE id = ? AND state = 'active' AND lease_token IS ? AND lease_expires_at = ? AND tenant_id = ?";
      const dead = p.retryAt === null;
      const updated = dead
        ? this.changed(
            `UPDATE jobs SET state = 'dead', last_error = ?, finished_at = ?, updated_at = ?,
               lease_token = NULL, lease_expires_at = NULL
             ${sameLease}`,
            p.error,
            p.now,
            p.now,
            p.id,
            p.leaseToken,
            p.leaseExpiresAt,
            this.tenantId,
          )
        : this.changed(
            `UPDATE jobs SET state = 'delayed', run_at = ?, last_error = ?, updated_at = ?,
               worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, ${DEADLINE_FROM}
             ${sameLease}`,
            p.retryAt,
            p.error,
            p.now,
            p.retryAt, // the retry is due: a relative deadline counts from then
            p.id,
            p.leaseToken,
            p.leaseExpiresAt,
            this.tenantId,
          );
      if (!updated) return undefined;
      this.insertEventRow(p.id, "lease_expired", p.event, p.now);
      // A dead job settles its dependents, like any other way of dying (markDead).
      const result = this.transitioned(p.id, "active", dead ? this.settleDependents(p.id, p.now) : [], dead ? p.now : undefined);
      return this.withEvents(result, { kind: "reaped", ...result, error: p.error, delayMs: dead ? null : p.retryAt! - p.now, at: p.now });
    });
  }

  async addJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined> {
    return this.changeTags(id, { add: tags }, now, audit);
  }

  async removeJobTags(id: string, tags: string[], now: number, audit?: AuditInput): Promise<TagChangeResult | undefined> {
    return this.changeTags(id, { remove: tags }, now, audit);
  }

  /**
   * addJobTags and removeJobTags: the job's tags read, the change decided (planTagChange) and
   * written, with its history row, audit entry and event, in one write transaction. The tag
   * indexes are on the column, so they change in the same statement.
   */
  private changeTags(id: string, change: { add?: string[]; remove?: string[] }, now: number, audit: AuditInput | undefined): TagChangeResult | undefined {
    planTagChange(id, [], change); // the tags given, checked before anything is read
    return this.tx(() => {
      const before = this.jobRow(id);
      if (!before) return undefined;
      const { tags, added, removed } = planTagChange(id, before.tags, change);
      if (added.length === 0 && removed.length === 0) return { job: before, added, removed, events: [] };
      // At most MAX_TAG_CHANGES_PER_JOB changes (history rows) per job; counting stops there.
      const changes = Number(
        this.get(
          "SELECT count(*) AS n FROM (SELECT 1 FROM job_events e JOIN jobs j ON j.id = e.job_id AND j.tenant_id = ? WHERE e.job_id = ? AND e.type = 'tags_changed' LIMIT ?)",
          this.tenantId,
          id,
          MAX_TAG_CHANGES_PER_JOB,
        )!.n,
      );
      if (changes >= MAX_TAG_CHANGES_PER_JOB) throw tooManyTagChanges(id);
      const job = toJob(this.get("UPDATE jobs SET tags = ? WHERE id = ? AND tenant_id = ? RETURNING *", JSON.stringify(tags), id, this.tenantId)!);
      this.insertEventRow(id, "tags_changed", { added, removed }, now);
      if (audit) this.writeAudit(audit);
      return { job, added, removed, events: this.recordEvents({ kind: "tags", job, added, removed, at: now }) };
    });
  }

  /**
   * Hand the job back untouched: it keeps its place, and the claim's attempt is returned. In a
   * queue with priority aging, its ready time (run_at) moves forward by the time it was leased:
   * the time it spent with a worker doesn't count as waiting, so it doesn't come back aged
   * (docs/fairness.md). It keeps the waiting it had before it was claimed.
   */
  async releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const workerId = this.get("SELECT worker_id FROM jobs WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?", id, leaseToken, this.tenantId)?.worker_id;
      const res = this.run(
        `UPDATE jobs SET state = 'waiting', updated_at = ?, worker_id = NULL, lease_token = NULL,
           lease_expires_at = NULL, attempts = MAX(attempts - 1, 0), ${DEADLINE_FROM},
           run_at = CASE WHEN started_at IS NOT NULL
                          AND (SELECT q.aging_ms FROM queues q WHERE q.tenant_id = jobs.tenant_id AND q.name = jobs.queue) > 0
                         THEN run_at + max(0, ? - started_at) ELSE run_at END
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
        now,
        now, // runnable again from now: a relative deadline counts from then
        now,
        id,
        leaseToken,
        this.tenantId,
      );
      if (Number(res.changes) === 0) return undefined;
      this.insertEventRow(id, "released", null, now);
      const changed = this.transitioned(id, "active", []);
      return this.withEvents(changed, { kind: "release", job: changed.job, workerId: workerId == null ? null : s(workerId), at: now });
    });
  }

  async countOverdue(now: number): Promise<Record<string, number>> {
    const rows = this.all(
      `SELECT queue, COUNT(*) AS n FROM jobs WHERE tenant_id = ? AND state IN (${EXPIRABLE_SQL}) AND expires_at <= ? GROUP BY queue ORDER BY queue`,
      this.tenantId,
      now,
    );
    return Object.fromEntries(rows.map((r) => [s(r.queue), Number(r.n)]));
  }

  async expireOverdue(now: number, limit: number): Promise<ExpireResult> {
    return this.tx(() => {
      const changed = this.expireDue(now, limit);
      return { ...changed, events: this.recordEvents({ kind: "expire", ...changed, at: now }) };
    });
  }

  /**
   * Whether this tenant is active and has a job the expiry sweep would take at `now` (one lookup
   * in idx_jobs_expiring). For the sweep across tenants, inside its transaction.
   */
  hasOverdue(now: number): boolean {
    const row = this.get(
      `SELECT 1 AS due FROM jobs j
        WHERE j.tenant_id = ? AND j.state IN (${EXPIRABLE_SQL}) AND j.expires_at <= ?
          AND EXISTS (SELECT 1 FROM tenants t WHERE t.id = j.tenant_id AND t.status = 'active')
        LIMIT 1`,
      this.tenantId,
      now,
    );
    return row !== undefined;
  }

  /**
   * The expiry's work in this tenant, inside the caller's transaction (expireOverdue, or the sweep
   * across tenants): up to `limit` waiting or delayed jobs whose deadline is at or before `now`,
   * earliest first, through idx_jobs_expiring (the states are written as in its WHERE, and
   * `expires_at <= ?` implies its `expires_at IS NOT NULL`, so the planner uses it). Each goes to
   * expired with a history entry; then their dependents are settled (an expired dependency failed)
   * and the verdicts that decides are recorded. Nothing, if the tenant is not active (the statement
   * checks it: the sweep read the registry before it began).
   */
  expireDue(now: number, limit: number): Omit<ExpireResult, "events"> {
    const due = this.all(
      `SELECT j.id, j.state FROM jobs j
        WHERE j.tenant_id = ? AND j.state IN (${EXPIRABLE_SQL}) AND j.expires_at <= ?
          AND EXISTS (SELECT 1 FROM tenants t WHERE t.id = j.tenant_id AND t.status = 'active')
        ORDER BY j.expires_at, j.id LIMIT ?`,
      this.tenantId,
      now,
      limit,
    );
    const jobs: JobTransition[] = [];
    for (const r of due) {
      const from = s(r.state) as JobState;
      // Under the write lock nothing changed since the read; the state is checked again anyway.
      const row = this.get(
        "UPDATE jobs SET state = 'expired', finished_at = ?, updated_at = ? WHERE id = ? AND state = ? AND tenant_id = ? RETURNING *",
        now,
        now,
        s(r.id),
        from,
        this.tenantId,
      );
      if (!row) continue;
      const job = toJob(row);
      this.insertEventRow(job.id, "expired", { previousState: from, expiresAt: job.expiresAt }, now);
      jobs.push({ job, from, cause: null });
    }
    const dependents = jobs.flatMap((t) => this.settleDependents(t.job.id, now));
    const flowOutcomes = this.recordFlowOutcomes([...jobs, ...dependents].map((t) => t.job.id), now);
    return { jobs, dependents, flowOutcomes };
  }

  /**
   * The result of a transition of `id`. With `now`, the transition finished jobs (this one or
   * dependents): record the verdicts of the flows they belong to, if that decides any.
   */
  private transitioned(id: string, from: JobState, dependents: JobTransition[], now?: number): Changed {
    const flowOutcomes = now === undefined ? [] : this.recordFlowOutcomes([id, ...dependents.map((t) => t.job.id)], now);
    return { job: this.jobRow(id)!, from, dependents, flowOutcomes };
  }

  /** Decide and record the verdict of each flow these jobs belong to, where there is one to record. */
  private recordFlowOutcomes(jobIds: string[], now: number): FlowOutcome[] {
    const flows = new Set<string>();
    for (const id of jobIds) {
      const flowId = this.get("SELECT flow_id FROM jobs WHERE id = ? AND tenant_id = ?", id, this.tenantId)?.flow_id;
      if (flowId !== null && flowId !== undefined) flows.add(s(flowId));
    }
    return [...flows].flatMap((flowId) => this.decideFlowOutcome(flowId, now) ?? []);
  }

  /**
   * flow.failed as soon as a job is dead (reason "dead") or cancelled (reason "cancelled"),
   * flow.completed once every job has completed; otherwise no verdict yet.
   */
  private decideFlowOutcome(flowId: string, now: number): FlowOutcome | undefined {
    if (this.get("SELECT 1 AS x FROM flow_events WHERE flow_id = ? AND tenant_id = ?", flowId, this.tenantId)) return undefined;
    const r = this.get(
      `SELECT MIN(CASE WHEN state = 'dead' THEN id END) AS dead_id,
              MIN(CASE WHEN state IN ('cancelled', 'expired') THEN id END) AS cancelled_id,
              SUM(CASE WHEN state = 'completed' THEN 0 ELSE 1 END) AS not_completed
         FROM jobs WHERE flow_id = ? AND tenant_id = ?`,
      flowId,
      this.tenantId,
    )!;
    const verdict = decideFlowVerdict({
      deadId: r.dead_id === null ? null : s(r.dead_id),
      cancelledId: r.cancelled_id === null ? null : s(r.cancelled_id),
      notCompleted: Number(r.not_completed),
    });
    return verdict && this.insertFlowOutcome(flowId, verdict.event, verdict.reason, verdict.jobId, now);
  }

  /**
   * Record a verdict unless the flow has one. Inside a write transaction the check above already
   * rules that out; the primary key makes sure of it.
   */
  private insertFlowOutcome(flowId: string, event: FlowOutcome["event"], reason: FlowOutcome["reason"], jobId: string | null, now: number): FlowOutcome | undefined {
    const res = this.run(
      "INSERT INTO flow_events (flow_id, event, reason, job_id, at, tenant_id) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (flow_id) DO NOTHING",
      flowId,
      event,
      reason,
      jobId,
      now,
      this.tenantId,
    );
    return Number(res.changes) === 0 ? undefined : { tenantId: this.tenantId, flowId, event, reason, jobId, at: now, dispatchedAt: null };
  }

  async getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined> {
    const row = this.get("SELECT * FROM flow_events WHERE flow_id = ? AND tenant_id = ?", flowId, this.tenantId);
    return row ? toFlowOutcome(row) : undefined;
  }

  /** A job's dependencies with their current states; `state` is null for one that was deleted. */
  private parentRows(childId: string): ParentState[] {
    return this.all(
      `SELECT d.parent_id, d.on_failure, p.state, p.last_error FROM job_dependencies d
         LEFT JOIN jobs p ON p.id = d.parent_id AND p.tenant_id = d.tenant_id
        WHERE d.child_id = ? AND d.tenant_id = ? ORDER BY d.parent_id`,
      childId,
      this.tenantId,
    ).map(toParentState);
  }

  /**
   * The child check. For a blocked job, compare its dependencies' current states with its
   * policies: a `fail` dependency that is dead or cancelled cancels it at once; otherwise it
   * stays blocked while any dependency is unfinished, and is released when none is. Returns the
   * change, or undefined if there was none. Must run inside a transaction.
   */
  private settleChild(childId: string, now: number, cause: string | null): JobTransition | undefined {
    const row = this.get("SELECT state FROM jobs WHERE id = ? AND tenant_id = ?", childId, this.tenantId);
    if (row?.state !== "blocked") return undefined;
    // (A deleted dependency cancels the job. Retention doesn't delete a job an unfinished job
    // depends on, so only a deletion behind the store's back gets there.)
    const decision = decideChild(this.parentRows(childId));
    if (decision.action === "stay") return undefined;
    if (decision.action === "cancel") {
      this.run(
        `UPDATE jobs SET state = 'cancelled', finished_at = ?, updated_at = ?, terminated_by = ?, last_error = ?
         WHERE id = ? AND state = 'blocked' AND tenant_id = ?`,
        now,
        now,
        decision.dependency.id,
        decision.error,
        childId,
        this.tenantId,
      );
      this.insertEventRow(childId, "cancelled", decision.event, now);
      return { job: this.jobRow(childId)!, from: "blocked", cause: decision.dependency.id };
    }
    // Nothing updates a blocked job, so updated_at is when it became blocked.
    const blocked = this.get("SELECT run_at, updated_at FROM jobs WHERE id = ? AND tenant_id = ?", childId, this.tenantId)!;
    const blockedSince = Number(blocked.updated_at);
    const release = decideRelease(Number(blocked.run_at), blockedSince, now);
    // Runnable from now (its last dependency settled), or from its run time if that is later: a
    // relative deadline counts from then, set in this statement.
    this.run(
      `UPDATE jobs SET state = ?, run_at = ?, updated_at = ?, ${DEADLINE_FROM} WHERE id = ? AND state = 'blocked' AND tenant_id = ?`,
      release.state,
      release.runAt,
      now,
      release.runAt,
      childId,
      this.tenantId,
    );
    const job = this.jobRow(childId)!;
    this.insertEventRow(childId, "unblocked", { state: job.state }, now);
    return { job, from: "blocked", cause, blockedMs: Math.max(0, now - blockedSince) };
  }

  /**
   * Settle every dependent of `parentId` after it finished; dependents that get cancelled
   * settle theirs in turn. Must run inside the transaction that finished `parentId`.
   */
  /**
   * The reconcile sweep's work in this tenant (SqliteStore.reconcileBlocked): settle these blocked
   * jobs, and the dependents of those cancelled, and record the verdicts that decides. Must run
   * inside the sweep's transaction.
   */
  settleBlocked(ids: string[], now: number): Omit<ReconcileResult, "events"> {
    const out: JobTransition[] = [];
    for (const id of ids) {
      const t = this.settleChild(id, now, null);
      if (!t) continue; // already settled by an earlier job's cascade in this batch
      out.push(t);
      if (t.job.state === "cancelled") out.push(...this.settleDependents(t.job.id, now));
    }
    return { jobs: out, flowOutcomes: this.recordFlowOutcomes(out.map((t) => t.job.id), now) };
  }

  private settleDependents(parentId: string, now: number): JobTransition[] {
    const out: JobTransition[] = [];
    const queue = [parentId];
    for (let i = 0; i < queue.length; i++) {
      const parent = queue[i]!;
      for (const r of this.all("SELECT child_id FROM job_dependencies WHERE parent_id = ? AND tenant_id = ? ORDER BY child_id", parent, this.tenantId)) {
        const t = this.settleChild(s(r.child_id), now, parent);
        if (!t) continue;
        out.push(t);
        if (t.job.state === "cancelled") queue.push(t.job.id);
      }
    }
    return out;
  }

  async appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void> {
    this.insertEventRow(jobId, type, data, at);
  }

  /**
   * A history entry for one of this tenant's jobs. job_events has no tenant column: the entry is
   * written only if the job is this tenant's (INSERT ... SELECT from the job's row), so no path
   * can attach history to another tenant's job. Throws if the job isn't found.
   */
  private insertEventRow(jobId: string, type: string, data: Json | null, at: number): void {
    const res = this.run(
      "INSERT INTO job_events (job_id, type, data, at) SELECT id, ?, ?, ? FROM jobs WHERE id = ? AND tenant_id = ?",
      type,
      data === null ? null : JSON.stringify(data),
      at,
      jobId,
      this.tenantId,
    );
    if (Number(res.changes) !== 1) throw new Error(`job ${jobId} not found`);
  }

  async listJobEvents(jobId: string): Promise<JobEvent[]> {
    return this.all(
      "SELECT e.* FROM job_events e JOIN jobs j ON j.id = e.job_id WHERE e.job_id = ? AND j.tenant_id = ? ORDER BY e.id",
      jobId,
      this.tenantId,
    ).map(toJobEvent);
  }

  // Job logs (docs/job-logs.md). Every statement reaches the log through the job's row, under the
  // tenant condition: a job of another tenant is not found, and nothing is written for it.

  async appendJobLogs(jobId: string, leaseToken: string, lines: JobLogInput[], caps: JobLogCaps, droppedBefore = 0): Promise<JobLogAppendResult | undefined> {
    const input = checkJobLogAppend(lines, caps, droppedBefore);
    const key = leaseKey(leaseToken);
    return this.tx(() => {
      const attempt = this.logAttempt(jobId, leaseToken, key);
      if (attempt === undefined) return undefined;
      this.run("INSERT INTO job_log_usage (tenant_id, bytes) SELECT tenant_id, 0 FROM jobs WHERE id = ? AND tenant_id = ? ON CONFLICT (tenant_id) DO NOTHING", jobId, this.tenantId);
      let stored = 0;
      for (const line of input) if (this.insertLogLine(jobId, leaseToken, attempt, line, caps)) stored++;
      const dropped = input.length - stored;
      if (dropped + droppedBefore > 0) {
        this.run(
          "UPDATE job_log_attempts SET dropped = dropped + ?, capped = capped + ? WHERE job_id = (SELECT id FROM jobs WHERE id = ? AND tenant_id = ?) AND attempt = ?",
          dropped + droppedBefore,
          dropped,
          jobId,
          this.tenantId,
          attempt,
        );
      }
      return { attempt, stored, dropped };
    });
  }

  /**
   * The log attempt of the lease `leaseToken` holds on the job, started if this is its first
   * append; undefined if the job isn't this tenant's, isn't active or doesn't hold that lease. A
   * new attempt takes the job's attempt count, or one past the log's highest attempt if that is
   * not higher (a retry restarted the job's count): so attempts never share a number.
   */
  private logAttempt(jobId: string, leaseToken: string, key: string): number | undefined {
    const current = this.get(
      `SELECT a.attempt, a.lease_key FROM jobs j
         LEFT JOIN job_log_attempts a ON a.job_id = j.id AND a.attempt = (SELECT max(attempt) FROM job_log_attempts WHERE job_id = j.id)
        WHERE j.id = ? AND j.tenant_id = ? AND j.state = 'active' AND j.lease_token = ?`,
      jobId,
      this.tenantId,
      leaseToken,
    );
    if (!current) return undefined;
    if (current.lease_key === key) return Number(current.attempt);
    const started = this.get(
      `INSERT INTO job_log_attempts (job_id, attempt, job_attempt, started_at, lease_key, tenant_id)
       SELECT j.id, max(j.attempts, COALESCE((SELECT max(attempt) FROM job_log_attempts WHERE job_id = j.id), 0) + 1), j.attempts, j.started_at, ?, j.tenant_id
         FROM jobs j WHERE j.id = ? AND j.tenant_id = ? AND j.state = 'active' AND j.lease_token = ?
       RETURNING attempt`,
      key,
      jobId,
      this.tenantId,
      leaseToken,
    );
    return started ? Number(started.attempt) : undefined;
  }

  /**
   * Store one line unless it would pass a cap: the size is computed from the text being stored, and
   * compared with the attempt's, the job's and the tenant's counters, all in this one statement.
   * The triggers of migration 13 add the stored line to those counters, so the next line is
   * checked against it. False if the line was dropped. Its seq is one past the lines the job's
   * attempts have stored (their counters, which pruning keeps: seqs go on after pruned lines);
   * the job cap counts the attempts that weren't pruned.
   */
  private insertLogLine(jobId: string, leaseToken: string, attempt: number, line: StoredJobLogInput, caps: JobLogCaps): boolean {
    const res = this.run(
      `WITH input (level, message, fields, at) AS (VALUES (?, ?, ?, ?)),
            line AS (SELECT level, message, fields, at, ? + length(CAST(message AS BLOB)) + COALESCE(length(CAST(fields AS BLOB)), 0) AS bytes FROM input)
       INSERT INTO job_logs (job_id, seq, attempt, at, level, message, fields, bytes)
       SELECT j.id, (SELECT sum(t.lines) FROM job_log_attempts t WHERE t.job_id = j.id) + 1, a.attempt, line.at, line.level, line.message, line.fields, line.bytes
         FROM line
         JOIN jobs j ON j.id = ? AND j.tenant_id = ? AND j.state = 'active' AND j.lease_token = ?
         JOIN job_log_attempts a ON a.job_id = j.id AND a.attempt = ?
         JOIN job_log_usage u ON u.tenant_id = j.tenant_id
        JOIN tenants tc ON tc.id = j.tenant_id
        WHERE line.bytes <= COALESCE(tc.job_log_max_line_bytes, ?)
          AND a.bytes + line.bytes <= COALESCE(tc.job_log_max_attempt_bytes, ?)
          AND (SELECT sum(t.bytes) FROM job_log_attempts t WHERE t.job_id = j.id AND t.pruned_at IS NULL) + line.bytes <= COALESCE(tc.job_log_max_job_bytes, ?)
          AND u.bytes + line.bytes <= COALESCE(tc.job_log_max_tenant_bytes, ?)`,
      line.level,
      line.message,
      line.fields,
      line.at,
      JOB_LOG_LINE_OVERHEAD_BYTES,
      jobId,
      this.tenantId,
      leaseToken,
      attempt,
      caps.maxLineBytes,
      caps.maxAttemptBytes,
      caps.maxJobBytes,
      caps.maxTenantBytes,
    );
    return Number(res.changes) === 1;
  }

  async listJobLogs(jobId: string, query?: JobLogQuery): Promise<JobLogPage | undefined> {
    const q = jobLogQuery(query);
    if (!this.hasJob(jobId)) return undefined;
    const where: string[] = ["l.job_id = ?", "j.tenant_id = ?", "l.seq > ?"];
    const params: SQLInputValue[] = [jobId, this.tenantId, q.after];
    if (q.attempt !== null) {
      where.push("l.attempt = ?");
      params.push(q.attempt);
    }
    if (q.levels !== null) {
      where.push(`l.level IN (${q.levels.map(() => "?").join(", ")})`);
      params.push(...q.levels);
    }
    // The page's keys and sizes first (at most limit + 1 rows), then only the lines that fit its
    // byte budget (the first one always), and how many the first part found (which says whether
    // there is more). The line limit is applied by jobLogPageOf, not here: see there.
    const rows = this.all(
      `WITH page AS (SELECT l.job_id, l.seq, l.bytes FROM job_logs l JOIN jobs j ON j.id = l.job_id WHERE ${where.join(" AND ")} ORDER BY l.seq LIMIT ?),
            sized AS (SELECT job_id, seq, SUM(bytes) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS run_bytes, ROW_NUMBER() OVER (ORDER BY seq) AS rn FROM page)
       SELECT l.*, (SELECT count(*) FROM page) AS page_rows FROM sized s JOIN job_logs l ON l.job_id = s.job_id AND l.seq = s.seq
        WHERE s.run_bytes <= ? OR s.rn = 1 ORDER BY l.seq`,
      ...params,
      q.limit + 1,
      q.maxBytes,
    );
    return jobLogPageOf(rows, q.limit);
  }

  async listJobLogAttempts(jobId: string): Promise<JobLogAttempt[] | undefined> {
    if (!this.hasJob(jobId)) return undefined;
    return this.all(
      "SELECT a.* FROM job_log_attempts a JOIN jobs j ON j.id = a.job_id WHERE a.job_id = ? AND j.tenant_id = ? ORDER BY a.attempt",
      jobId,
      this.tenantId,
    ).map(toJobLogAttempt);
  }

  async jobLogSummary(jobId: string): Promise<JobLogSummary | undefined> {
    // The first and last line by key (the primary key's index), and the tenant's counter: no scan.
    const row = this.get(
      `SELECT (SELECT l.at FROM job_logs l WHERE l.job_id = j.id ORDER BY l.seq LIMIT 1) AS first_at,
              (SELECT l.at FROM job_logs l WHERE l.job_id = j.id ORDER BY l.seq DESC LIMIT 1) AS last_at,
              (SELECT u.bytes FROM job_log_usage u WHERE u.tenant_id = j.tenant_id) AS tenant_bytes
         FROM jobs j WHERE j.id = ? AND j.tenant_id = ?`,
      jobId,
      this.tenantId,
    );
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

  async pruneJobLogs(before: number, now: number, limits: JobLogPruneLimits): Promise<JobLogPruneResult> {
    checkJobLogPruneLimits(limits);
    return this.tx(() => {
      const none = { jobs: 0, attempts: 0, lines: 0, bytes: 0, more: false };
      // Where the last batch stopped (the tenant's usage row: no row, no lines to prune).
      const mark = this.get(
        "SELECT u.pruned_through_at AS at, u.pruned_through_id AS id FROM job_log_usage u WHERE u.tenant_id = (SELECT id FROM tenants WHERE id = ?)",
        this.tenantId,
      );
      if (!mark) return none;
      // The next finished jobs, in finish order, that finished before the cutoff. Under the write
      // lock: a retry can't land between this read and the prune below.
      const candidates = this.all(
        `SELECT j.id, j.finished_at,
                (SELECT COALESCE(sum(a.lines), 0) FROM job_log_attempts a WHERE a.job_id = j.id AND a.pruned_at IS NULL) AS lines,
                EXISTS (SELECT 1 FROM job_log_attempts a WHERE a.job_id = j.id AND a.pruned_at IS NULL) AS due
           FROM jobs j INDEXED BY idx_jobs_ended
          WHERE j.tenant_id = ? AND j.state IN ('completed', 'dead', 'cancelled', 'expired') AND j.finished_at < ?
            AND (j.finished_at, j.id) > (?, ?)
          ORDER BY j.finished_at, j.id LIMIT ?`,
        this.tenantId,
        before,
        mark.at ?? -1,
        mark.id ?? "",
        limits.jobs,
      ).map((r) => ({ id: String(r.id), finishedAt: Number(r.finished_at), lines: Number(r.lines), due: Number(r.due) === 1 }));
      const { take, through, stopped } = pruneBatch(candidates, limits.lines);
      let jobs = 0;
      let attempts = 0;
      let lines = 0;
      let bytes = 0;
      for (const id of take) {
        // Marking the attempts gives their bytes back to the tenant (a trigger).
        const marked = this.all(
          "UPDATE job_log_attempts SET pruned_at = ? WHERE job_id = (SELECT id FROM jobs WHERE id = ? AND tenant_id = ?) AND pruned_at IS NULL RETURNING bytes",
          now,
          id,
          this.tenantId,
        );
        if (marked.length > 0) jobs++;
        attempts += marked.length;
        for (const r of marked) bytes += Number(r.bytes);
        lines += Number(this.run("DELETE FROM job_logs WHERE job_id = (SELECT id FROM jobs WHERE id = ? AND tenant_id = ?)", id, this.tenantId).changes);
      }
      if (through) {
        this.run(
          `UPDATE job_log_usage SET pruned_through_at = ?, pruned_through_id = ?
            WHERE tenant_id = (SELECT id FROM tenants WHERE id = ?) AND (COALESCE(pruned_through_at, -1), COALESCE(pruned_through_id, '')) < (?, ?)`,
          through.finishedAt,
          through.id,
          this.tenantId,
          through.finishedAt,
          through.id,
        );
      }
      return { jobs, attempts, lines, bytes, more: stopped || candidates.length === limits.jobs };
    });
  }

  async jobLogUsage(): Promise<JobLogUsage> {
    return toJobLogUsage(this.get("SELECT u.* FROM job_log_usage u WHERE u.tenant_id = (SELECT id FROM tenants WHERE id = ?)", this.tenantId));
  }

  /**
   * Set this tenant's own job log caps (given ones; null: the server's setting), in the caller's
   * transaction (SqliteStore.setTenantJobLogCaps): the row is read, merged, checked as a whole
   * (each cap at least the one before it), written, and tenant.log_caps recorded if they changed.
   * Undefined if the tenant doesn't exist.
   */
  writeJobLogCaps(patch: Partial<TenantJobLogCaps>, now: number): { row: Row; events: RecordedEvent[] } | undefined {
    const current = this.get("SELECT * FROM tenants WHERE id = ?", this.tenantId);
    if (!current) return undefined;
    const before = toTenantJobLogCaps(current);
    const after: TenantJobLogCaps = { ...before };
    for (const name of JOB_LOG_CAP_NAMES) if (name in patch) after[name] = patch[name] ?? null;
    checkTenantJobLogCaps(after);
    const changed = JOB_LOG_CAP_NAMES.some((c) => before[c] !== after[c]);
    const row = this.get(
      `UPDATE tenants SET job_log_max_line_bytes = ?, job_log_max_attempt_bytes = ?, job_log_max_job_bytes = ?, job_log_max_tenant_bytes = ?,
              updated_at = CASE WHEN ? THEN ? ELSE updated_at END
        WHERE id = ? RETURNING *`,
      after.lineBytes,
      after.attemptBytes,
      after.jobBytes,
      after.tenantBytes,
      changed ? 1 : 0,
      now,
      this.tenantId,
    )!;
    return { row, events: this.recordEvents({ kind: "tenant-log-caps", tenantId: this.tenantId, before, after, at: now }) };
  }

  /** Whether this tenant has the job (without reading it). */
  private hasJob(id: string): boolean {
    return this.get("SELECT 1 AS found FROM jobs WHERE id = ? AND tenant_id = ?", id, this.tenantId) !== undefined;
  }

  async getQueue(name: string): Promise<QueueSettings | undefined> {
    const row = this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name);
    return row ? toQueue(row) : undefined;
  }

  /**
   * Read, merge, check and write in one BEGIN IMMEDIATE transaction: nothing can commit between
   * the read and the write (KB-28 was a read in one call and a write of every setting in another).
   * Only the patched columns are written; then the breaker's state, if the patch turned it on or
   * off or was an operator's action on it (breakerAfterUpdate).
   */
  async updateQueue(name: string, patch: QueuePatch, now: number, audit?: AuditInput, opts: UpdateQueueOptions = {}): Promise<QueueUpdate> {
    return this.tx(() => this.applyQueueUpdate(name, patch, now, audit, opts));
  }

  /** Several queues' settings in one transaction: all of them are changed, or (on any error) none. */
  async updateQueues(updates: { name: string; patch: QueuePatch }[], now: number, audit?: Omit<AuditInput, "targetId" | "changes">): Promise<QueueUpdate[]> {
    return this.tx(() => updates.map((u) => this.applyQueueUpdate(u.name, u.patch, now, audit && { ...audit, targetId: u.name })));
  }

  /** updateQueue's work, inside the caller's transaction. */
  private applyQueueUpdate(name: string, patch: QueuePatch, now: number, audit?: AuditInput, opts: UpdateQueueOptions = {}): QueueUpdate {
    const row = this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name);
    const before = row ? toQueue(row) : undefined;
    const after = mergeQueueSettings(before ?? defaultQueue(name, now), patch, now);
    const keys = patchedKeys(patch);
    const breakerColumns = Object.values(BREAKER_COLUMNS);
    if (!before) {
      this.run(
        `INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id,
           group_concurrency, group_rate_limit_max, group_rate_limit_interval_ms, aging_ms, default_expire_after_ms, hours, ${breakerColumns.join(", ")})
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ${breakerColumns.map(() => "?").join(", ")})`,
        name,
        after.paused ? 1 : 0,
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
      );
    } else {
      const withBreaker = patch.breaker !== undefined;
      const sets = [...keys.map((k) => `${QUEUE_COLUMNS[k]} = ?`), ...(withBreaker ? breakerColumns.map((c) => `${c} = ?`) : []), "updated_at = ?"];
      // A per-group limit or aging that was cleared is absent from `after`: 0 in its column.
      const values = [...keys.map((k) => (k === "paused" ? (after.paused ? 1 : 0) : k === "hours" ? queueHoursText(after.hours) : (after[k] ?? 0))), ...(withBreaker ? breakerColumnValues(after.breaker) : [])];
      this.run(`UPDATE queues SET ${sets.join(", ")} WHERE name = ? AND tenant_id = ?`, ...values, now, name, this.tenantId);
    }
    let breaker: BreakerChange | undefined;
    if (patch.breaker !== undefined || patch.breakerControl !== undefined) {
      const change = breakerAfterUpdate(before, after, patch, this.breakerRow(name), now);
      if (change.kind === "delete") this.run("DELETE FROM queue_breakers WHERE tenant_id = ? AND queue = ?", this.tenantId, name);
      if (change.kind === "write") this.writeBreaker(change.state);
      if (change.kind !== "keep") breaker = change.change ?? undefined;
    }
    // Turned on: within the tenant's limit, this one counted (the write lock keeps others out).
    if (!before?.breaker && after.breaker) {
      const max = opts.breakerMaxQueues ?? DEFAULT_BREAKER_MAX_QUEUES;
      const n = Number(this.get("SELECT count(*) AS n FROM queues WHERE tenant_id = ? AND breaker_failure_rate IS NOT NULL", this.tenantId)!.n);
      if (n > max) throw new ConflictError(breakerLimitReached(name, max));
    }
    if (audit) this.writeAudit(audit.action === "queue.update" ? { ...audit, changes: queueChanges(before, after, patch) } : audit);
    return { before, after, events: this.recordEvents({ kind: "queue-update", tenantId: this.tenantId, before, after, patch, at: now, breaker }) };
  }

  async listQueues(): Promise<QueueSettings[]> {
    // include queues that only exist implicitly via jobs
    const rows = this.all(
      `SELECT q.name, q.paused, q.concurrency, q.rate_limit_max, q.rate_limit_interval_ms, q.default_max_attempts,
              q.created_at, q.updated_at, q.group_concurrency, q.group_rate_limit_max, q.group_rate_limit_interval_ms, q.aging_ms, q.default_expire_after_ms,
              q.breaker_failure_rate, q.breaker_min_calls, q.breaker_window_ms, q.breaker_cooldown_ms, q.breaker_max_cooldown_ms, q.breaker_probes, q.hours
         FROM queues q WHERE q.tenant_id = ?
       UNION ALL
       SELECT j.queue AS name, 0, 0, 0, 0, 3, MIN(j.created_at), MIN(j.created_at), 0, 0, 0, 0, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL
         FROM jobs j
        WHERE j.tenant_id = ? AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.tenant_id = j.tenant_id AND q.name = j.queue)
        GROUP BY j.queue
       ORDER BY name`,
      this.tenantId,
      this.tenantId,
    );
    return rows.map(toQueue);
  }

  async getQueueRetention(name: string): Promise<QueueRetention> {
    return toQueueRetention(this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name));
  }

  /** Like updateQueue: read, merge, check and write in one BEGIN IMMEDIATE transaction, only the patched columns. */
  async updateQueueRetention(name: string, patch: QueueRetentionPatch, now: number, audit?: AuditInput): Promise<QueueRetentionUpdate> {
    return this.tx(() => {
      const row = this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name);
      const before = toQueueRetention(row);
      const after = mergeQueueRetention(before, patch);
      if (!row) {
        const q = defaultQueue(name, now);
        this.run(
          `INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id,
                               completed_max_age_ms, cancelled_max_age_ms, dead_max_age_ms, completed_max_count, cancelled_max_count, dead_max_count, archive)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          name,
          q.paused ? 1 : 0,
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
        );
      } else {
        const keys = retentionPatchedKeys(patch);
        const sets = [...keys.map((k) => `${RETENTION_COLUMNS[k]} = ?`), "updated_at = ?"];
        this.run(`UPDATE queues SET ${sets.join(", ")} WHERE name = ? AND tenant_id = ?`, ...keys.map((k) => retentionColumnValue(after, k)), now, name, this.tenantId);
      }
      if (audit) this.writeAudit(audit);
      return { before, after };
    });
  }

  async listArchivedJobs(queue: string, page: { cursor?: string; limit?: number; archivedBefore?: number }): Promise<Page<ArchivedJob>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const after = archiveCursor(page.cursor);
    const rows = this.all(
      `SELECT * FROM job_archive WHERE tenant_id = ? AND queue = ? AND archived_at < ? AND (archived_at, id) < (?, ?)
        ORDER BY archived_at DESC, id DESC LIMIT ?`,
      this.tenantId,
      queue,
      page.archivedBefore ?? Number.MAX_SAFE_INTEGER,
      after?.archivedAt ?? Number.MAX_SAFE_INTEGER,
      after?.id ?? "",
      limit + 1,
    );
    const items = rows.slice(0, limit).map(toArchivedJob);
    return { items, nextCursor: rows.length > limit ? archiveCursorOf(items[items.length - 1]!) : null };
  }

  /** Under the write lock: the checks, the copy back, its edges and the removal from the archive commit together. */
  async restoreArchivedJob(id: string, now: number, audit?: AuditInput): Promise<Job> {
    return this.tx(() => {
      const row = this.get("SELECT * FROM job_archive WHERE id = ? AND tenant_id = ?", id, this.tenantId);
      if (!row) throw new NotFoundError(archivedJobNotFound(id));
      const { job, dependencies } = toArchivedJob(row);
      // A restore is admitted like an enqueue: refused while the tenant is at its job quota.
      this.admit(["maxUnfinishedJobs"], now);
      if (job.uniqueKey !== null) {
        const other = this.get("SELECT id FROM jobs WHERE tenant_id = ? AND queue = ? AND unique_key = ? LIMIT 1", this.tenantId, job.queue, job.uniqueKey);
        if (other) throw new ConflictError(restoreKeyTaken(id, s(other.id), job.queue, job.uniqueKey));
      }
      if (job.flowId !== null) {
        if (job.flowKey !== null) {
          const other = this.get("SELECT id FROM jobs WHERE flow_id = ? AND flow_key = ? AND tenant_id = ?", job.flowId, job.flowKey, this.tenantId);
          if (other) throw new ConflictError(restoreFlowKeyTaken(id, job.flowId, job.flowKey, s(other.id)));
        }
        // A flow with no jobs left has been decided; if its verdict is gone too, the job would come
        // back to a flow without one, and a retry could record a second.
        const live = this.get("SELECT 1 FROM jobs WHERE flow_id = ? AND tenant_id = ? LIMIT 1", job.flowId, this.tenantId);
        if (!live && !this.get("SELECT 1 FROM flow_events WHERE flow_id = ? AND tenant_id = ?", job.flowId, this.tenantId)) {
          throw new ConflictError(restoreFlowGone(id, job.flowId));
        }
      }
      try {
        this.run(`INSERT INTO jobs (${ARCHIVED_JOB_COLUMNS}) SELECT ${ARCHIVED_JOB_COLUMNS} FROM job_archive WHERE id = ? AND tenant_id = ?`, id, this.tenantId);
      } catch (err) {
        const e = err as { errcode?: number; message?: string };
        // The id is the key of jobs across tenants, and so is a flow id with its key: taken by any job, the restore can't be.
        if (e.errcode === SQLITE_CONSTRAINT_PRIMARYKEY) throw new ConflictError(restoreIdTaken(id));
        if (e.errcode === SQLITE_CONSTRAINT_UNIQUE && e.message?.includes("jobs.flow_id")) throw new ConflictError(restoreFlowKeyTaken(id, job.flowId!, job.flowKey));
        throw err;
      }
      // A fresh finish time: retention measures the restored job from now (docs/retention.md).
      this.run("UPDATE jobs SET finished_at = ?, updated_at = ? WHERE id = ? AND tenant_id = ?", now, now, id, this.tenantId);
      for (const d of dependencies) {
        this.run("INSERT INTO job_dependencies (child_id, parent_id, on_failure, tenant_id) VALUES (?, ?, ?, ?)", id, d.parentId, d.onFailure, this.tenantId);
      }
      this.run("DELETE FROM job_archive WHERE id = ? AND tenant_id = ?", id, this.tenantId);
      this.c.addMetricSamples({ samples: archiveOutSamples(METRICS.restored, this.tenantId, { [job.state]: 1 }), maxQueues: 0 });
      if (audit) this.writeAudit({ ...audit, details: { queue: job.queue, state: job.state } });
      return { ...job, finishedAt: now, updatedAt: now };
    });
  }

  /**
   * The replay filter's conditions on dead job `j` (each optional), with their parameters. Death
   * order and the cursor: (finished_at, id), on idx_jobs_retention (the literal state list lets
   * SQLite use the partial index; INDEXED BY makes sure it does).
   */
  private deadJobsFilter(filter: ReplayFilter): { sql: string; params: SQLInputValue[] } {
    const sql: string[] = [];
    const params: SQLInputValue[] = [];
    if (filter.errorContains !== undefined) (sql.push(" AND instr(j.last_error, ?) > 0"), params.push(filter.errorContains));
    if (filter.minAttempts !== undefined) (sql.push(" AND j.attempts >= ?"), params.push(filter.minAttempts));
    if (filter.diedBefore !== undefined) (sql.push(" AND j.finished_at < ?"), params.push(filter.diedBefore));
    if (filter.diedAfter !== undefined) (sql.push(" AND j.finished_at > ?"), params.push(filter.diedAfter));
    if (filter.jobIds !== undefined) (sql.push(" AND j.id IN (SELECT value FROM json_each(?))"), params.push(JSON.stringify(filter.jobIds)));
    return { sql: sql.join(""), params };
  }

  async findDeadJobs(queue: string, filter: ReplayFilter, after: RetentionKey | undefined, sample: number): Promise<{ matched: number; jobIds: string[] }> {
    const f = this.deadJobsFilter(filter);
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    const where = `j.tenant_id = ? AND j.queue = ? AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > (?, ?)${f.sql}`;
    const matched = Number(this.get(`SELECT count(*) AS n FROM jobs j INDEXED BY idx_jobs_retention WHERE ${where}`, this.tenantId, queue, from.finishedAt, from.id, ...f.params)!.n);
    const ids = this.all(
      `SELECT j.id FROM jobs j INDEXED BY idx_jobs_retention WHERE ${where} ORDER BY j.finished_at, j.id LIMIT ?`,
      this.tenantId,
      queue,
      from.finishedAt,
      from.id,
      ...f.params,
      sample,
    ).map((r) => s(r.id));
    return { matched, jobIds: ids };
  }

  /** Under the write lock (so batches take turns); each job under a savepoint, rolled back alone if it is refused. */
  async replayDeadJobs(p: ReplayParams): Promise<ReplayBatch> {
    const batch = () => {
      const f = this.deadJobsFilter(p.filter);
      const from = p.after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
      const candidates = this.all(
        `SELECT j.id, j.finished_at FROM jobs j INDEXED BY idx_jobs_retention
          WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > (?, ?)${f.sql}
          ORDER BY j.finished_at, j.id LIMIT ?`,
        this.tenantId,
        p.queue,
        from.finishedAt,
        from.id,
        ...f.params,
        p.limit,
      ).map((r) => ({ id: s(r.id), finishedAt: Number(r.finished_at) }));
      const out: ReplayBatch = { replayed: [], skipped: [], events: [], examined: 0, last: undefined, exhausted: candidates.length < p.limit, quotaReached: false };
      for (const c of candidates) {
        try {
          // A refusal undoes this job's retry alone (its quota check comes after its writes).
          const res = this.c.savepoint(() => this.retryInTx(c.id, p.now, ["dead"]));
          if (res) {
            out.replayed.push(res.job);
            out.events.push(...res.events);
          }
        } catch (err) {
          if (err instanceof QuotaExceededError) {
            out.skipped.push({ jobId: c.id, error: err.message });
            out.quotaReached = true;
            out.exhausted = false;
            break;
          }
          if (!(err instanceof ConflictError)) throw err;
          out.skipped.push({ jobId: c.id, error: err.message });
        }
        out.examined++;
        out.last = { finishedAt: c.finishedAt, id: c.id };
      }
      this.c.addMetricSamples({ samples: labelledSamples(METRICS.replayed, this.tenantId, "outcome", { replayed: out.replayed.length, skipped: out.skipped.length }), maxQueues: 0 });
      // The batch's own entry, committed with what it describes.
      const entry = batchEntry(p, out.examined, { replayed: out.replayed.length, skipped: out.skipped.length, quotaReached: out.quotaReached });
      if (entry) this.writeAudit(entry);
      return out;
    };
    // A dry run does exactly this, then rolls it back: its events (and metrics) never happened.
    if (p.dryRun) return { ...this.c.txRolledBack(batch), events: [] };
    return this.tx(batch);
  }

  /** The dead-job condition of a purge (and its count), as replay's, on idx_jobs_retention. */
  private purgeCount(queue: string, filter: ReplayFilter, after: RetentionKey | undefined): { matched: number; kept: number } {
    const f = this.deadJobsFilter(filter);
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    const row = this.get(
      `SELECT count(*) AS n,
              sum(EXISTS (SELECT 1 FROM job_dependencies d CROSS JOIN jobs c
                           WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id
                             AND c.id = d.child_id AND +c.tenant_id = d.tenant_id AND c.state IN (${UNFINISHED_SQL}))) AS kept
         FROM jobs j INDEXED BY idx_jobs_retention
        WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired') AND (j.finished_at, j.id) > (?, ?)${f.sql}`,
      this.tenantId,
      queue,
      from.finishedAt,
      from.id,
      ...f.params,
    )!;
    const kept = Number(row.kept ?? 0);
    return { matched: Number(row.n) - kept, kept };
  }

  async countPurgeable(queue: string, filter: ReplayFilter, after: RetentionKey | undefined): Promise<{ matched: number; kept: number }> {
    return this.purgeCount(queue, filter, after);
  }

  /** Under the write lock, in one transaction: counted, checked, deleted and checked again, or nothing. */
  async purgeDeadJobs(p: PurgeParams): Promise<PurgeDone> {
    return this.tx(() => {
      const { matched, kept } = this.purgeCount(p.queue, p.filter, undefined);
      if (matched !== p.expect) throw new ConflictError(purgeCountChanged(p.expect, matched));
      if (matched > p.max) throw new ConflictError(purgeTooLarge(matched, p.max));
      const f = this.deadJobsFilter(p.filter);
      // The deletable ones (no unfinished job depends on them), in death order.
      const ids = this.all(
        `SELECT j.id FROM jobs j INDEXED BY idx_jobs_retention
          WHERE j.tenant_id = ? AND j.queue = ? AND j.state = 'dead' AND j.state IN ('completed', 'cancelled', 'dead', 'expired')${f.sql}
            AND NOT EXISTS (SELECT 1 FROM job_dependencies d CROSS JOIN jobs c
                             WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id
                               AND c.id = d.child_id AND +c.tenant_id = d.tenant_id AND c.state IN (${UNFINISHED_SQL}))
          ORDER BY j.finished_at, j.id LIMIT ?`,
        this.tenantId,
        p.queue,
        ...f.params,
        matched + 1,
      ).map((r) => s(r.id));
      let deleted = 0;
      for (const id of ids) deleted += Number(this.run("DELETE FROM jobs WHERE id = ? AND tenant_id = ? AND state = 'dead'", id, this.tenantId).changes);
      // Under the write lock nothing can change in between; checked all the same, as on PostgreSQL.
      if (deleted !== matched) throw new ConflictError(purgeChanged(matched, deleted));
      this.c.addMetricSamples({ samples: labelledSamples(METRICS.purged, this.tenantId, "state", { dead: deleted }), maxQueues: 0 });
      if (p.audit) this.writeAudit({ ...p.audit, details: { ...((p.audit.details ?? {}) as Record<string, Json>), deleted, kept } });
      return { deleted, kept };
    });
  }

  private archiveCount(queue: string, archivedBefore: number | undefined, after: RetentionKey | undefined): number {
    const from = after ?? { finishedAt: Number.MIN_SAFE_INTEGER, id: "" };
    return Number(
      this.get(
        "SELECT count(*) AS n FROM job_archive WHERE tenant_id = ? AND queue = ? AND archived_at < ? AND (archived_at, id) > (?, ?)",
        this.tenantId,
        queue,
        archivedBefore ?? Number.MAX_SAFE_INTEGER,
        from.finishedAt,
        from.id,
      )!.n,
    );
  }

  async countArchive(queue: string, archivedBefore: number | undefined, after: RetentionKey | undefined): Promise<number> {
    return this.archiveCount(queue, archivedBefore, after);
  }

  async purgeArchive(p: ArchivePurgeParams): Promise<PurgeDone> {
    return this.tx(() => {
      const matched = this.archiveCount(p.queue, p.archivedBefore, undefined);
      if (matched !== p.expect) throw new ConflictError(purgeCountChanged(p.expect, matched));
      if (matched > p.max) throw new ConflictError(purgeTooLarge(matched, p.max));
      const rows = this.all(
        "SELECT id, state FROM job_archive WHERE tenant_id = ? AND queue = ? AND archived_at < ? ORDER BY archived_at, id LIMIT ?",
        this.tenantId,
        p.queue,
        p.archivedBefore ?? Number.MAX_SAFE_INTEGER,
        matched + 1,
      );
      let deleted = 0;
      const byState: Record<string, number> = {};
      for (const r of rows) {
        const n = Number(this.run("DELETE FROM job_archive WHERE id = ? AND tenant_id = ?", s(r.id), this.tenantId).changes);
        deleted += n;
        byState[s(r.state)] = (byState[s(r.state)] ?? 0) + n;
      }
      if (deleted !== matched) throw new ConflictError(purgeChanged(matched, deleted));
      this.c.addMetricSamples({ samples: archiveOutSamples(METRICS.archivePurged, this.tenantId, byState), maxQueues: 0 });
      if (p.audit) this.writeAudit({ ...p.audit, details: { ...((p.audit.details ?? {}) as Record<string, Json>), deleted } });
      return { deleted, kept: 0 };
    });
  }

  async importArchivedJobs(items: ArchivedJob[], audit?: AuditInput): Promise<{ imported: string[]; skipped: { jobId: string; reason: string }[] }> {
    for (const a of items) checkOwnTenant(a.job, this.tenantId, `archived job ${a.job.id}`);
    return this.tx(() => {
      const imported: string[] = [];
      const skipped: { jobId: string; reason: string }[] = [];
      for (const a of items) {
        // Never live and archived at once.
        if (this.get("SELECT 1 FROM jobs WHERE id = ? AND tenant_id = ?", a.job.id, this.tenantId)) {
          skipped.push({ jobId: a.job.id, reason: IMPORT_SKIP.live });
          continue;
        }
        const res = this.run(
          `INSERT INTO job_archive (${ARCHIVE_COLUMNS})
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT (id) DO NOTHING`,
          ...archivedJobValues(a.job, this.tenantId),
          JSON.stringify(a.dependencies),
          a.archivedAt,
          a.reason,
        );
        if (Number(res.changes) === 0) skipped.push({ jobId: a.job.id, reason: IMPORT_SKIP.archived });
        else imported.push(a.job.id);
      }
      const byState: Record<string, number> = {};
      for (const a of items) if (imported.includes(a.job.id)) byState[a.job.state] = (byState[a.job.state] ?? 0) + 1;
      this.c.addMetricSamples({ samples: labelledSamples(METRICS.archiveSize, this.tenantId, "state", byState), maxQueues: 0 });
      const queues = [...new Set(items.map((a) => a.job.queue))].sort();
      const entry = batchEntry({ audit, auditIfEmpty: true }, items.length, { imported: imported.length, skipped: skipped.length, queues: queues.slice(0, 50), queueCount: queues.length });
      if (entry) this.writeAudit(entry);
      return { imported, skipped };
    });
  }

  /**
   * Each queue read by index seeks only: the tenant's queues with jobs (a seek per queue on
   * idx_jobs_claim), with archived jobs (idx_job_archive_queue), or with stored settings. Per queue:
   * the counts by state (an index range), the archive's size (an index range), and the oldest
   * finished and dead jobs (one seek each on idx_jobs_retention).
   */
  async retentionUsage(queue: string | undefined): Promise<QueueRetentionUsage[]> {
    let queues: string[];
    if (queue !== undefined) queues = [queue];
    else {
      const found = new Set(this.all("SELECT name FROM queues WHERE tenant_id = ?", this.tenantId).map((r) => s(r.name)));
      for (let at = ""; ; ) {
        const r = this.get("SELECT queue FROM jobs INDEXED BY idx_jobs_claim WHERE tenant_id = ? AND queue > ? ORDER BY queue LIMIT 1", this.tenantId, at);
        if (!r) break;
        found.add((at = s(r.queue)));
      }
      for (let at = ""; ; ) {
        const r = this.get("SELECT queue FROM job_archive INDEXED BY idx_job_archive_queue WHERE tenant_id = ? AND queue > ? ORDER BY queue LIMIT 1", this.tenantId, at);
        if (!r) break;
        found.add((at = s(r.queue)));
      }
      queues = [...found].sort();
    }
    const oldest = (q: string, state: FinishedGroupState): number | null => {
      const r = this.get(
        "SELECT min(finished_at) AS t FROM jobs INDEXED BY idx_jobs_retention WHERE tenant_id = ? AND queue = ? AND state = ? AND state IN ('completed', 'cancelled', 'dead', 'expired')",
        this.tenantId,
        q,
        state,
      );
      return r?.t === null || r?.t === undefined ? null : Number(r.t);
    };
    return queues.map((q) => {
      const counts = emptyCounts();
      for (const r of this.all("SELECT state, count(*) AS n FROM jobs WHERE tenant_id = ? AND queue = ? GROUP BY state", this.tenantId, q)) counts[s(r.state) as JobState] = Number(r.n);
      const finished = [oldest(q, "completed"), oldest(q, "cancelled"), oldest(q, "expired")].filter((t): t is number => t !== null);
      return {
        queue: q,
        counts,
        archived: Number(this.get("SELECT count(*) AS n FROM job_archive WHERE tenant_id = ? AND queue = ?", this.tenantId, q)!.n),
        oldestFinishedAt: finished.length === 0 ? null : Math.min(...finished),
        oldestDeadAt: oldest(q, "dead"),
      };
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Concurrency group limits (docs/concurrency-groups.md). A change, its audit entry and its event
  // are one BEGIN IMMEDIATE transaction: no claim can commit in between (the single writer).

  /** The limit before, then one upsert (a group's limit is replaced in place, keeping its createdAt). */
  async setGroupLimit(queue: string, concurrencyKey: string, limit: number, now: number, audit?: AuditInput): Promise<GroupLimitUpdate> {
    checkGroupLimit(queue, concurrencyKey, limit);
    return this.tx(() => {
      const old = this.get("SELECT * FROM group_limits WHERE tenant_id = ? AND queue = ? AND concurrency_key = ?", this.tenantId, queue, concurrencyKey);
      const before = old ? toGroupLimit(old) : undefined;
      const row = this.get(
        `INSERT INTO group_limits (queue, concurrency_key, max_active, created_at, updated_at, tenant_id) VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT (tenant_id, queue, concurrency_key) DO UPDATE SET max_active = excluded.max_active, updated_at = excluded.updated_at
         RETURNING *`,
        queue,
        concurrencyKey,
        limit,
        now,
        now,
        this.tenantId,
      );
      const after = toGroupLimit(row!);
      if (audit) this.writeAudit({ ...audit, details: groupLimitDetail(concurrencyKey, before, after) });
      return { before, after, events: this.recordEvents({ kind: "group-limit-set", before, after, at: now }) };
    });
  }

  async getGroupLimit(queue: string, concurrencyKey: string): Promise<GroupLimit | undefined> {
    const row = this.get("SELECT * FROM group_limits WHERE tenant_id = ? AND queue = ? AND concurrency_key = ?", this.tenantId, queue, concurrencyKey);
    return row ? toGroupLimit(row) : undefined;
  }

  /** Through the primary key (tenant_id, queue, concurrency_key), in its order. */
  async listGroupLimits(filter: GroupLimitFilter = {}): Promise<Page<GroupLimit>> {
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const after = parseGroupLimitCursor(filter.cursor);
    const rows = this.all(
      `SELECT * FROM group_limits
        WHERE tenant_id = ? AND (? IS NULL OR queue = ?) AND (? IS NULL OR (queue, concurrency_key) > (?, ?))
        ORDER BY queue, concurrency_key LIMIT ?`,
      this.tenantId,
      filter.queue ?? null,
      filter.queue ?? null,
      after ? 1 : null,
      after?.[0] ?? null,
      after?.[1] ?? null,
      limit + 1,
    );
    const items = rows.slice(0, limit).map(toGroupLimit);
    return { items, nextCursor: rows.length > limit ? groupLimitCursor(items[items.length - 1]!) : null };
  }

  /**
   * One statement, through the groups' indexes only: the queue's running jobs with a key, counted
   * per key (idx_jobs_concurrency_active); the limits of those groups (by key); the full ones, at most
   * limit + 1 in key order; and for those, their waiting jobs, counted up to the cap
   * (idx_jobs_concurrency_waiting). A full group always has a running job (a limit is at least 1), so
   * starting from the running jobs misses none.
   */
  async heldGroups(queue: string, opts: { limit?: number; countCap?: number } = {}): Promise<HeldBack> {
    const { limit, countCap } = heldBounds(opts);
    const rows = this.all(
      `SELECT f.concurrency_key, f.max_active, f.active,
              (SELECT count(*) FROM (SELECT 1 FROM jobs w
                 WHERE w.tenant_id = ? AND w.queue = ? AND w.concurrency_key = f.concurrency_key
                   AND w.concurrency_key IS NOT NULL AND w.state = 'waiting' LIMIT ?)) AS waiting
         FROM (SELECT g.concurrency_key, g.max_active, x.active
                 FROM (SELECT r.concurrency_key, count(*) AS active FROM jobs r
                        WHERE r.tenant_id = ? AND r.queue = ? AND r.concurrency_key IS NOT NULL AND r.state = 'active'
                        GROUP BY r.concurrency_key) x
                 JOIN group_limits g ON g.tenant_id = ? AND g.queue = ? AND g.concurrency_key = x.concurrency_key
                WHERE x.active >= g.max_active
                ORDER BY g.concurrency_key LIMIT ?) f
        ORDER BY f.concurrency_key`,
      this.tenantId,
      queue,
      countCap,
      this.tenantId,
      queue,
      this.tenantId,
      queue,
      limit + 1,
    );
    return { queue, groups: rows.slice(0, limit).map((r) => toHeldGroup(r, countCap)), truncated: rows.length > limit };
  }

  /**
   * One statement. The candidates: the full groups (the tenant's running jobs with a key, counted
   * per group through idx_jobs_concurrency_active, joined with their limits), at most `limit`, and the
   * first `limit` limits in queue and key order (the primary key); at most `limit` of them, full
   * ones first. Then, for those only, their running and waiting jobs (up to the cap, through
   * idx_jobs_concurrency_waiting). A second, bounded count says whether there are more limits.
   */
  async groupGauges(opts: { limit: number; countCap: number }): Promise<GroupGauges> {
    const { limit, countCap } = gaugeBounds(opts);
    const rows = this.all(
      `SELECT c.queue, c.concurrency_key, c.max_active,
              (SELECT count(*) FROM jobs a
                WHERE a.tenant_id = ? AND a.queue = c.queue AND a.concurrency_key = c.concurrency_key
                  AND a.concurrency_key IS NOT NULL AND a.state = 'active') AS active,
              (SELECT count(*) FROM (SELECT 1 FROM jobs w
                WHERE w.tenant_id = ? AND w.queue = c.queue AND w.concurrency_key = c.concurrency_key
                  AND w.concurrency_key IS NOT NULL AND w.state = 'waiting' LIMIT ?)) AS waiting
         FROM (SELECT u.queue, u.concurrency_key, u.max_active, max(u.is_full) AS is_full
                 FROM (SELECT * FROM (SELECT g.queue, g.concurrency_key, g.max_active, 1 AS is_full
                                        FROM (SELECT r.queue, r.concurrency_key, count(*) AS active FROM jobs r
                                               WHERE r.tenant_id = ? AND r.concurrency_key IS NOT NULL AND r.state = 'active'
                                               GROUP BY r.queue, r.concurrency_key) x
                                        JOIN group_limits g ON g.tenant_id = ? AND g.queue = x.queue AND g.concurrency_key = x.concurrency_key
                                       WHERE x.active >= g.max_active
                                       ORDER BY g.queue, g.concurrency_key LIMIT ?)
                       UNION ALL
                       SELECT * FROM (SELECT l.queue, l.concurrency_key, l.max_active, 0 AS is_full FROM group_limits l
                                       WHERE l.tenant_id = ? ORDER BY l.queue, l.concurrency_key LIMIT ?)) u
                GROUP BY u.queue, u.concurrency_key, u.max_active
                ORDER BY is_full DESC, u.queue, u.concurrency_key LIMIT ?) c
        ORDER BY c.queue, c.concurrency_key`,
      this.tenantId,
      this.tenantId,
      countCap,
      this.tenantId,
      this.tenantId,
      limit,
      this.tenantId,
      limit,
      limit,
    );
    const more = Number(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM group_limits WHERE tenant_id = ? LIMIT ?)", this.tenantId, limit + 1)!.n);
    return { groups: rows.map(toGroupGauge), truncated: more > rows.length };
  }

  async countGroupActive(queue: string, concurrencyKey: string): Promise<number> {
    const row = this.get(
      "SELECT count(*) AS n FROM jobs WHERE tenant_id = ? AND queue = ? AND concurrency_key = ? AND concurrency_key IS NOT NULL AND state = 'active'",
      this.tenantId,
      queue,
      concurrencyKey,
    );
    return Number(row!.n);
  }

  /** The claim index, in claim order, at most cap + 1 entries (see TenantStore.waitingAhead). */
  async waitingAhead(job: Pick<Job, "id" | "queue">, now: number, cap: number): Promise<{ ahead: number; capped: boolean }> {
    const ids = this.all(
      `SELECT id FROM jobs WHERE tenant_id = ? AND queue = ? AND state = 'waiting' AND run_at <= ?
        ORDER BY priority DESC, run_at ASC, id ASC LIMIT ?`,
      this.tenantId,
      job.queue,
      now,
      cap + 1,
    ).map((r) => s(r.id));
    return positionIn(ids, job.id, cap);
  }

  async deleteGroupLimit(queue: string, concurrencyKey: string, now: number, audit?: AuditInput): Promise<GroupLimitRemoval> {
    return this.tx(() => {
      const row = this.get("DELETE FROM group_limits WHERE tenant_id = ? AND queue = ? AND concurrency_key = ? RETURNING *", this.tenantId, queue, concurrencyKey);
      if (!row) return { removed: undefined, events: [] };
      const removed = toGroupLimit(row);
      if (audit) this.writeAudit({ ...audit, details: groupLimitDetail(concurrencyKey, removed, undefined) });
      return { removed, events: this.recordEvents({ kind: "group-limit-delete", removed, at: now }) };
    });
  }

  async getBreaker(queue: string): Promise<BreakerState | undefined> {
    return this.breakerRow(queue);
  }

  private breakerRow(queue: string): BreakerState | undefined {
    const row = this.get("SELECT * FROM queue_breakers WHERE tenant_id = ? AND queue = ?", this.tenantId, queue);
    return row ? toBreakerState(row) : undefined;
  }

  /** Insert or replace a breaker's state row. */
  private writeBreaker(state: BreakerState): void {
    this.run(
      `INSERT INTO queue_breakers (tenant_id, ${BREAKER_STATE_COLUMNS.join(", ")}) VALUES (?, ${BREAKER_STATE_COLUMNS.map(() => "?").join(", ")})
       ON CONFLICT (tenant_id, queue) DO UPDATE SET ${BREAKER_STATE_COLUMNS.filter((c) => c !== "queue").map((c) => `${c} = excluded.${c}`).join(", ")}`,
      this.tenantId,
      ...breakerStateValues(state),
    );
  }

  /**
   * Count a finished attempt for its queue's circuit breaker, if the queue has one
   * (breakerDecision), at once: inside the transition's transaction, after the job's change, under
   * the write lock, so the read and the write of the state can't interleave with another
   * outcome's. A breaker with no state row (imported) is closed, counting every job. A probe's
   * outcome is added to conveyor_breaker_probes_total in the same transaction. Returns the change
   * if it opened or closed the breaker: the transition records its event.
   */
  private countForBreaker(job: Job, outcome: BreakerOutcome, now: number, opts: TransitionOptions): BreakerChange | undefined {
    const q = this.get(`SELECT ${Object.values(BREAKER_COLUMNS).join(", ")} FROM queues WHERE tenant_id = ? AND name = ?`, this.tenantId, job.queue);
    const settings = q ? toBreakerSettings(q) : null;
    if (!settings) return undefined;
    const current = this.breakerRow(job.queue) ?? closedBreaker(job.queue, now, 0);
    const next = breakerDecision(settings, current, outcome, job.startedAt, now);
    if (!next) return undefined;
    this.writeBreaker(next.state);
    if (next.probe) this.c.addMetricSamples({ samples: [probeSample(this.tenantId, job.queue, next.probe)], maxQueues: opts.metricsMaxQueues ?? DEFAULT_MAX_QUEUE_LABELS });
    return next.change ?? undefined;
  }

  async insertSchedule(s: Unscoped<Schedule>, audit?: AuditInput): Promise<void> {
    checkStorableScheduleKey(s.concurrencyKey);
    checkTagList(s.tags, `schedule ${s.id}`);
    this.tx(() => {
      this.scheduleNameFree(s.name, () => this.insertScheduleRow(s));
      this.enforce(["maxSchedules"], s.createdAt);
      if (audit) this.writeAudit(audit);
    });
  }

  /**
   * Run a write that may give a schedule a name another one has, turning the unique constraint's
   * refusal into a ConflictError. The constraint decides, not an earlier read: two requests
   * creating (or renaming to) the same name at once both pass any check made before writing.
   */
  private scheduleNameFree<T>(name: string, write: () => T): T {
    try {
      return write();
    } catch (err) {
      const e = err as { errcode?: number; message?: string };
      if (e.errcode === SQLITE_CONSTRAINT_UNIQUE && e.message?.includes("schedules.name")) throw new ConflictError(`schedule ${name} already exists`);
      throw err;
    }
  }

  private insertScheduleRow(s: Unscoped<Schedule>): void {
    checkOwnTenant(s, this.tenantId, `schedule ${s.id}`);
    this.run(
      `INSERT INTO schedules (id, name, queue, job_name, payload, cron, timezone, enabled, overlap,
         next_run_at, last_run_at, last_job_id, created_at, updated_at, tenant_id, concurrency_key, tags)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      s.id,
      s.name,
      s.queue,
      s.jobName,
      JSON.stringify(s.payload ?? null),
      s.cron,
      s.timezone,
      s.enabled ? 1 : 0,
      s.overlap,
      s.nextRunAt,
      s.lastRunAt,
      s.lastJobId,
      s.createdAt,
      s.updatedAt,
      this.tenantId,
      s.concurrencyKey ?? null,
      JSON.stringify(s.tags ?? []),
    );
  }

  async updateSchedule(id: string, patch: SchedulePatch, audit?: AuditInput): Promise<boolean> {
    checkStorableScheduleKey(patch.concurrencyKey);
    if (patch.tags !== undefined) checkTagList(patch.tags, `schedule ${id}`);
    const sets: string[] = [];
    const params: SQLInputValue[] = [];
    for (const [key, value] of Object.entries(patch) as [keyof SchedulePatch, unknown][]) {
      if (value === undefined) continue;
      const column = SCHEDULE_COLUMNS[key];
      if (!column) throw new Error(`schedule has no column for ${String(key)}`);
      sets.push(`${column} = ?`);
      params.push(scheduleValue(key, value));
    }
    if (sets.length === 0) return (await this.getSchedule(id)) !== undefined;
    return this.tx(() =>
      this.audited(
        this.scheduleNameFree(String(patch.name), () => this.changed(`UPDATE schedules SET ${sets.join(", ")} WHERE id = ? AND tenant_id = ?`, ...params, id, this.tenantId)),
        audit,
      ),
    );
  }

  async fireSchedule(p: FireScheduleParams): Promise<FireResult> {
    checkUnbatched([p.job]);
    p = { ...p, job: storableJob(p.job) };
    return this.tx(() => {
      // Still this slot? Another scheduler may have fired it, or the schedule was disabled,
      // retimed or deleted since it was read. Either way, not ours to fire.
      const slot = "WHERE id = ? AND enabled = 1 AND next_run_at = ? AND cron = ? AND timezone = ? AND tenant_id = ?";
      const row = this.get(`SELECT overlap FROM schedules ${slot}`, p.scheduleId, p.slot, p.cron, p.timezone, this.tenantId);
      if (!row) return { outcome: "stale", events: [] };
      const skip =
        String(row.overlap) === "skip" &&
        this.get(`SELECT 1 AS x FROM jobs WHERE schedule_id = ? AND tenant_id = ? AND state IN (${UNFINISHED_SQL}) LIMIT 1`, p.scheduleId, this.tenantId) !== undefined;
      // At a job quota the slot is passed over (and the schedule moves on), rather than failing
      // every tick until there is room.
      const atQuota = !skip && this.atQuota(JOB_QUOTAS, p.now);
      if (!skip && !atQuota) {
        this.insertJobRow(p.job);
        this.insertEventRow(p.job.id, "enqueued", { state: p.job.state }, p.now);
      }
      // Only the timing columns: an edit made meanwhile to anything else is kept.
      this.run(
        `UPDATE schedules SET last_run_at = ?, next_run_at = ?, updated_at = ?,
           last_job_id = CASE WHEN ? THEN last_job_id ELSE ? END
         ${slot}`,
        p.slot,
        p.nextRunAt,
        p.now,
        skip || atQuota ? 1 : 0,
        p.job.id,
        p.scheduleId,
        p.slot,
        p.cron,
        p.timezone,
        this.tenantId,
      );
      if (skip) return { outcome: "skipped", events: [] };
      if (atQuota) return { outcome: "quota", events: [] };
      return { outcome: "fired", events: this.recordEvents({ kind: "schedule-fire", scheduleId: p.scheduleId, job: { ...p.job, tenantId: this.tenantId }, at: p.now }) };
    });
  }

  async getSchedule(id: string): Promise<Schedule | undefined> {
    const row = this.get("SELECT * FROM schedules WHERE id = ? AND tenant_id = ?", id, this.tenantId);
    return row ? toSchedule(row) : undefined;
  }

  async getScheduleByName(name: string): Promise<Schedule | undefined> {
    const row = this.get("SELECT * FROM schedules WHERE tenant_id = ? AND name = ?", this.tenantId, name);
    return row ? toSchedule(row) : undefined;
  }

  async listSchedules(): Promise<Schedule[]> {
    return this.all("SELECT * FROM schedules WHERE tenant_id = ? ORDER BY name", this.tenantId).map(toSchedule);
  }

  async deleteSchedule(id: string, audit?: AuditInput): Promise<boolean> {
    return this.tx(() => this.audited(Number(this.run("DELETE FROM schedules WHERE id = ? AND tenant_id = ?", id, this.tenantId).changes) > 0, audit));
  }

  async insertWebhook(w: Unscoped<Webhook>, audit?: AuditInput): Promise<void> {
    checkOwnTenant(w, this.tenantId, `webhook ${w.id}`);
    checkStorableTagFilter(w);
    this.tx(() => {
      this.insertWebhookRow(w);
      this.enforce(["maxWebhooks"], w.createdAt);
      // Its cursor, after the last position given: it is sent only what happens from now on.
      this.run(
        "INSERT INTO event_consumers (tenant_id, name, position, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT (tenant_id, name) DO NOTHING",
        this.tenantId,
        webhookConsumer(w.id),
        this.c.lastPosition(),
        w.createdAt,
      );
      if (audit) this.writeAudit(audit);
    });
  }

  private insertWebhookRow(w: Unscoped<Webhook>): void {
    this.run(
      `INSERT INTO webhooks (id, url, secret, events, queues, tags, tag_match, enabled, created_at, previous_secret, previous_secret_expires_at, tenant_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      w.id,
      w.url,
      w.secret,
      JSON.stringify(w.events),
      JSON.stringify(w.queues),
      JSON.stringify(w.tags ?? []),
      w.tagMatch ?? "all",
      w.enabled ? 1 : 0,
      w.createdAt,
      w.previousSecret ?? null,
      w.previousSecretExpiresAt ?? null,
      this.tenantId,
    );
  }

  async rotateWebhookSecret(id: string, secret: string, previousExpiresAt: number | null, audit?: AuditInput): Promise<Webhook | undefined> {
    return this.tx(() => {
      const hook = this.rotateWebhookSecretRow(id, secret, previousExpiresAt);
      if (hook && audit) this.writeAudit(audit);
      return hook;
    });
  }

  private rotateWebhookSecretRow(id: string, secret: string, previousExpiresAt: number | null): Webhook | undefined {
    // One statement: the secret read as "previous" is the one being replaced, whatever else runs.
    const row = this.get(
      `UPDATE webhooks SET previous_secret = CASE WHEN ? IS NULL THEN NULL ELSE secret END,
         previous_secret_expires_at = ?, secret = ?
       WHERE id = ? AND tenant_id = ? RETURNING *`,
      previousExpiresAt,
      previousExpiresAt,
      secret,
      id,
      this.tenantId,
    );
    return row ? toWebhook(row) : undefined;
  }

  async listWebhooks(): Promise<Webhook[]> {
    return this.all("SELECT * FROM webhooks WHERE tenant_id = ? ORDER BY created_at, id", this.tenantId).map(toWebhook);
  }

  async getWebhook(id: string): Promise<Webhook | undefined> {
    const row = this.get("SELECT * FROM webhooks WHERE id = ? AND tenant_id = ?", id, this.tenantId);
    return row ? toWebhook(row) : undefined;
  }

  async deleteWebhook(id: string, audit?: AuditInput): Promise<boolean> {
    return this.tx(() => {
      const deleted = Number(this.run("DELETE FROM webhooks WHERE id = ? AND tenant_id = ?", id, this.tenantId).changes) > 0;
      this.run("DELETE FROM event_consumers WHERE tenant_id = ? AND name = ?", this.tenantId, webhookConsumer(id));
      return this.audited(deleted, audit);
    });
  }

  async getDelivery(webhookId: string, deliveryId: string): Promise<WebhookDelivery | undefined> {
    const row = this.get(
      `SELECT d.* FROM webhook_deliveries d JOIN webhooks w ON w.id = d.webhook_id
        WHERE d.webhook_id = ? AND d.id = ? AND w.tenant_id = ?`,
      webhookId,
      deliveryId,
      this.tenantId,
    );
    return row ? toDelivery(row) : undefined;
  }

  async finishDelivery(d: WebhookDelivery, leaseToken: string, metrics?: MetricIncrements): Promise<boolean> {
    return this.tx(() => {
      const done = this.changed(
        `UPDATE webhook_deliveries SET status = ?, last_status_code = ?, last_error = ?, next_attempt_at = ?, updated_at = ?,
           lease_token = NULL, lease_expires_at = NULL
         WHERE id = ? AND lease_token = ? AND status = 'pending' AND webhook_id IN (SELECT id FROM webhooks WHERE tenant_id = ?)`,
        d.status,
        d.lastStatusCode,
        d.lastError,
        d.nextAttemptAt,
        d.updatedAt,
        d.id,
        leaseToken,
        this.tenantId,
      );
      if (done && metrics) this.c.addMetricSamples(metrics);
      return done;
    });
  }

  // ---------------------------------------------------------------------------------------------
  // The event log, this tenant's events

  async listEvents(opts: { after?: number; limit?: number } = {}): Promise<StoredEvent[]> {
    return this.c.listEvents(this.tenantId, opts);
  }

  async lastEventPosition(): Promise<number> {
    return this.c.lastPosition();
  }

  async registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    return this.c.registerConsumer(this.tenantId, name, from, now);
  }

  async listConsumers(): Promise<EventConsumer[]> {
    return this.c.listConsumers(this.tenantId);
  }

  async deleteConsumer(name: string): Promise<boolean> {
    return this.changed("DELETE FROM event_consumers WHERE tenant_id = ? AND name = ?", this.tenantId, name);
  }

  async consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.c.consumeEvents(this.tenantId, name, limit, handle, now);
  }

  async listMetricSamples(): Promise<MetricSample[]> {
    return this.c.listMetricSamples(this.tenantId);
  }

  async countDeliveries(): Promise<Record<string, number>> {
    return Object.fromEntries(
      this.all(
        `SELECT d.status, count(*) AS n FROM webhook_deliveries d JOIN webhooks w ON w.id = d.webhook_id
          WHERE w.tenant_id = ? GROUP BY d.status`,
        this.tenantId,
      ).map((r) => [s(r.status), Number(r.n)]),
    );
  }

  async insertDelivery(d: WebhookDelivery): Promise<void> {
    this.insertDeliveryRow(d);
  }

  private insertDeliveryRow(d: WebhookDelivery): void {
    this.c.insertDeliveryRow(d, this.tenantId);
  }

  async updateDelivery(d: WebhookDelivery): Promise<void> {
    this.run(
      `UPDATE webhook_deliveries SET status = ?, attempts = ?, last_status_code = ?, last_error = ?,
         next_attempt_at = ?, updated_at = ?
       WHERE id = ? AND webhook_id IN (SELECT id FROM webhooks WHERE tenant_id = ?)`,
      d.status,
      d.attempts,
      d.lastStatusCode,
      d.lastError,
      d.nextAttemptAt,
      d.updatedAt,
      d.id,
      this.tenantId,
    );
  }

  async listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]> {
    return this.all(
      `SELECT d.* FROM webhook_deliveries d JOIN webhooks w ON w.id = d.webhook_id
        WHERE d.webhook_id = ? AND w.tenant_id = ? ORDER BY d.created_at DESC, d.id DESC LIMIT ?`,
      webhookId,
      this.tenantId,
      limit,
    ).map(toDelivery);
  }

  async insertToken(t: Unscoped<ApiToken>, audit?: AuditInput): Promise<void> {
    this.tx(() => {
      this.insertTokenRow(t);
      this.enforce(["maxTokens"], t.createdAt);
      if (audit) this.writeAudit(audit);
    });
  }

  private insertTokenRow(t: Unscoped<ApiToken>): void {
    checkOwnTenant(t, this.tenantId, `token ${t.id}`);
    this.run(
      `INSERT INTO api_tokens (id, name, hash, scopes, created_at, last_used_at, revoked_at, expires_at, replaced_by, tenant_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      t.id,
      t.name,
      t.hash,
      JSON.stringify(t.scopes),
      t.createdAt,
      t.lastUsedAt,
      t.revokedAt,
      t.expiresAt ?? null,
      t.replacedBy ?? null,
      this.tenantId,
    );
  }

  async rotateToken(id: string, replacement: Unscoped<ApiToken>, expiresAt: number, now: number, audit?: AuditInput): Promise<boolean> {
    return this.tx(() => {
      const replaced = this.changed(
        `UPDATE api_tokens SET replaced_by = ?,
           expires_at = CASE WHEN expires_at IS NULL OR expires_at > ? THEN ? ELSE expires_at END
         WHERE id = ? AND tenant_id = ? AND revoked_at IS NULL AND replaced_by IS NULL AND (expires_at IS NULL OR expires_at > ?)`,
        replacement.id,
        expiresAt,
        expiresAt,
        id,
        this.tenantId,
        now,
      );
      if (!replaced) return false;
      // A replacement, not a new token: not held to maxTokens.
      this.insertTokenRow(replacement);
      return this.audited(true, audit);
    });
  }

  async listTokens(): Promise<ApiToken[]> {
    return this.all("SELECT * FROM api_tokens WHERE tenant_id = ? ORDER BY created_at, id", this.tenantId).map(toToken);
  }

  async revokeToken(id: string, now: number, audit?: AuditInput): Promise<boolean> {
    return this.tx(() => {
      const res = this.run(
        "UPDATE api_tokens SET revoked_at = ? WHERE id = ? AND tenant_id = ? AND revoked_at IS NULL",
        now,
        id,
        this.tenantId,
      );
      return this.audited(Number(res.changes) > 0, audit);
    });
  }

  async touchToken(id: string, now: number): Promise<void> {
    this.run("UPDATE api_tokens SET last_used_at = ? WHERE id = ? AND tenant_id = ?", now, id, this.tenantId);
  }

  // ---------------------------------------------------------------------------------------------
  // Quotas, usage and the audit log

  /** The tenant's quotas, read in the caller's transaction (which holds the write lock). */
  private quotas(): TenantQuotas {
    const row = this.get(`SELECT ${QUOTA_SELECT} FROM tenants WHERE id = ?`, this.tenantId);
    return row ? toQuotas(row) : NO_QUOTAS;
  }

  /**
   * Fail the transaction (QuotaExceededError) if the tenant is now over one of `names`, counting
   * this transaction's own writes. Called after the write, in its transaction: BEGIN IMMEDIATE
   * took the database's write lock first, so no other write lands between the count and the
   * commit, and two writers can't both take the last slot.
   */
  private enforce(names: QuotaName[], now: number, defaults?: QuotaDefaults): void {
    const q = effectiveQuotas(this.quotas(), defaults);
    for (const name of limitedQuotas(q, names)) overQuota(name, q[name]!, this.count(name, now, q[name]! + 1));
  }

  /**
   * Admission of something that doesn't itself raise a count (a restored job is finished): refused,
   * with enqueue's QuotaExceededError, while the tenant is at (or over) one of `names`.
   */
  private admit(names: QuotaName[], now: number): void {
    const q = this.quotas();
    for (const name of limitedQuotas(q, names)) overQuota(name, q[name]!, this.count(name, now, q[name]! + 1) + 1);
  }

  /** Whether the tenant is at (or over) one of `names` already: one more would exceed it. */
  private atQuota(names: QuotaName[], now: number): boolean {
    const q = this.quotas();
    return limitedQuotas(q, names).some((name) => this.count(name, now, q[name]!) >= q[name]!);
  }

  /** How much of a quota the tenant uses at `now`, through an index. With a cap, counting stops there. */
  private count(name: QuotaName, now: number, cap = -1): number {
    const n = (row: Row | undefined) => Number(row!.n);
    switch (name) {
      case "maxUnfinishedJobs":
        // INDEXED BY: without statistics SQLite may pick the claim index, which also walks finished jobs.
        return n(this.get(`SELECT count(*) AS n FROM (SELECT 1 FROM jobs INDEXED BY idx_jobs_unfinished WHERE tenant_id = ? AND state IN (${UNFINISHED_SQL}) LIMIT ?)`, this.tenantId, cap));
      case "maxEnqueuePerMinute":
        return n(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM jobs WHERE tenant_id = ? AND created_at > ? LIMIT ?)", this.tenantId, now - ENQUEUE_RATE_WINDOW_MS, cap));
      case "maxSchedules":
        return n(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM schedules WHERE tenant_id = ? LIMIT ?)", this.tenantId, cap));
      case "maxWebhooks":
        return n(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM webhooks WHERE tenant_id = ? LIMIT ?)", this.tenantId, cap));
      case "maxOpenBatches":
        return n(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM batches WHERE tenant_id = ? AND state IN ('open', 'running') LIMIT ?)", this.tenantId, cap));
      case "maxJobsPerBatch":
        // Per batch: here, the largest open one (its own total is checked when jobs are added: fillBatch).
        return n(
          this.get(
            `SELECT COALESCE(max(jobs_blocked + jobs_delayed + jobs_waiting + jobs_active + jobs_completed + jobs_dead + jobs_cancelled + jobs_expired), 0) AS n
               FROM batches WHERE tenant_id = ? AND state IN ('open', 'running')`,
            this.tenantId,
          ),
        );
      case "maxTokens":
        return n(
          this.get(
            "SELECT count(*) AS n FROM (SELECT 1 FROM api_tokens WHERE tenant_id = ? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?) LIMIT ?)",
            this.tenantId,
            now,
            cap,
          ),
        );
      case "maxWorkers":
        // Through the index of active and draining workers (stale and left ones pile up).
        return n(this.get("SELECT count(*) AS n FROM (SELECT 1 FROM workers WHERE tenant_id = ? AND state IN ('active', 'draining') LIMIT ?)", this.tenantId, cap));
      case "maxLabelsPerJob":
        throw new Error("maxLabelsPerJob limits each job, not a count");
    }
  }

  async usage(now: number): Promise<TenantUsage> {
    return {
      unfinishedJobs: this.count("maxUnfinishedJobs", now),
      schedules: this.count("maxSchedules", now),
      webhooks: this.count("maxWebhooks", now),
      tokens: this.count("maxTokens", now),
      enqueuesLastMinute: this.count("maxEnqueuePerMinute", now),
      openBatches: this.count("maxOpenBatches", now),
      largestOpenBatch: this.count("maxJobsPerBatch", now),
      workers: this.count("maxWorkers", now),
      ...this.deadlineUsage(),
    };
  }

  /**
   * Expired jobs (idx_jobs_expired) and jobs that can still expire (idx_jobs_expiring), each only
   * when there are some, and each counted up to USAGE_COUNT_CAP (a bounded read: see deadlineUsageOf).
   */
  private deadlineUsage(): Pick<TenantUsage, "expiredJobs" | "jobsWithDeadline" | "deadlineCountsCapped"> {
    const expired = Number(this.get("SELECT COUNT(*) AS n FROM (SELECT 1 FROM jobs WHERE tenant_id = ? AND state = 'expired' LIMIT ?)", this.tenantId, USAGE_COUNT_CAP + 1)?.n ?? 0);
    const withDeadline = Number(
      this.get(`SELECT COUNT(*) AS n FROM (SELECT 1 FROM jobs WHERE tenant_id = ? AND state IN (${EXPIRABLE_SQL}) AND expires_at IS NOT NULL LIMIT ?)`, this.tenantId, USAGE_COUNT_CAP + 1)?.n ?? 0,
    );
    return deadlineUsageOf(expired, withDeadline);
  }

  /** Whether this tenant has a finished batch finished before `ts` (retention; see deleteFinishedBatchesBefore). */
  hasFinishedBatchesBefore(ts: number): boolean {
    return (
      this.get("SELECT 1 AS x FROM batches WHERE tenant_id = ? AND state IN ('completed', 'failed', 'cancelled') AND finished_at < ? LIMIT 1", this.tenantId, ts) !== undefined
    );
  }

  /**
   * Retention of this tenant's batches, in a transaction of its own: at most `limit`
   * finished batches finished before `ts` with no job left pointing to them, oldest first.
   */
  deleteFinishedBatchesBefore(ts: number, limit: number): number {
    return this.tx(() => this.deleteBatchRows(ts, limit));
  }

  private deleteBatchRows(ts: number, limit: number): number {
    return Number(
      this.run(
        `DELETE FROM batches WHERE tenant_id = ? AND id IN (
           SELECT b.id FROM batches b
            WHERE b.tenant_id = ? AND b.state IN ('completed', 'failed', 'cancelled') AND b.finished_at < ?
              AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = b.tenant_id AND j.batch_id = b.id)
              AND NOT EXISTS (SELECT 1 FROM job_archive a WHERE a.tenant_id = b.tenant_id AND a.batch_id = b.id)
            ORDER BY b.finished_at, b.id LIMIT ?)`,
        this.tenantId,
        this.tenantId,
        ts,
        limit,
      ).changes,
    );
  }

  async countBatches(): Promise<Record<BatchState, number>> {
    const counts = Object.fromEntries(BATCH_STATES.map((st) => [st, 0])) as Record<BatchState, number>;
    for (const r of this.all("SELECT state, count(*) AS n FROM batches WHERE tenant_id = ? GROUP BY state", this.tenantId)) counts[s(r.state) as BatchState] = Number(r.n);
    return counts;
  }

  /** The audit entry of a change made in the caller's transaction. */
  private writeAudit(a: AuditInput): void {
    this.run(
      "INSERT INTO audit_log (tenant_id, actor_kind, token_id, action, target_id, at, request_id, changes, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
      this.tenantId,
      a.actor.kind,
      a.actor.tokenId,
      a.action,
      a.targetId,
      a.at,
      a.actor.requestId,
      a.changes ? JSON.stringify(a.changes) : null,
      a.details === undefined ? null : JSON.stringify(a.details),
    );
  }

  /** `changed`, after writing the audit entry if there is one and something changed. */
  private audited(changed: boolean, audit: AuditInput | undefined): boolean {
    if (changed && audit) this.writeAudit(audit);
    return changed;
  }

  async listAudit(page: { cursor?: string; limit?: number }): Promise<Page<AuditEntry>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = this.all(
      "SELECT * FROM audit_log WHERE tenant_id = ? AND id < ? ORDER BY id DESC LIMIT ?",
      this.tenantId,
      auditCursor(page.cursor) ?? Number.MAX_SAFE_INTEGER,
      limit + 1,
    );
    const items = rows.slice(0, limit).map(toAuditEntry);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }
}

/**
 * In a claim, for the candidate job (aliased `c`): it is in no concurrency group, or its group has no limit,
 * or fewer of the group's jobs are active than the limit. The group's active jobs are counted
 * through idx_jobs_concurrency_active (active jobs with a key only), so the count reads at most as many
 * entries as the group has running; a job without a key reads nothing more.
 */
const groupHasRoom = (c: string): string => `(${c}.concurrency_key IS NULL OR NOT EXISTS (
  SELECT 1 FROM group_limits g
   WHERE g.tenant_id = ${c}.tenant_id AND g.queue = ${c}.queue AND g.concurrency_key = ${c}.concurrency_key
     AND g.max_active <= (SELECT count(*) FROM jobs a
                           WHERE a.tenant_id = ${c}.tenant_id AND a.queue = ${c}.queue AND a.concurrency_key = ${c}.concurrency_key
                             AND a.concurrency_key IS NOT NULL AND a.state = 'active')))`;

/** Quotas every job insert is held to. */
const JOB_QUOTAS: QuotaName[] = ["maxUnfinishedJobs", "maxEnqueuePerMinute"];

/** The latest creation time among jobs being written (the enqueue rate's "now"). */
function latest(jobs: { createdAt: number }[]): number {
  return jobs.reduce((t, j) => Math.max(t, j.createdAt), 0);
}

function scheduleValue(key: keyof SchedulePatch, value: unknown): SQLInputValue {
  if (key === "payload") return JSON.stringify(value ?? null);
  if (key === "enabled") return value ? 1 : 0;
  if (key === "tags") return JSON.stringify(value ?? []);
  return value as SQLInputValue;
}
