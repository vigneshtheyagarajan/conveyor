import { randomUUID } from "node:crypto";
import { DatabaseSync, type SQLInputValue, type StatementSync } from "node:sqlite";
import { ConflictError, NotFoundError, ValidationError } from "../core/errors.js";
import { domainEventTenant, type DomainEvent, type RecordedEvent } from "../core/events.js";
import { capQueues, type MetricSample } from "../metrics/fold.js";
import type {
  ApiToken,
  Batch,
  BatchOutcome,
  BatchState,
  Dependency,
  DependencyEdge,
  FailurePolicy,
  FlowOutcome,
  Job,
  JobEvent,
  JobFilter,
  JobState,
  LinkedJob,
  Page,
  QueueCounts,
  QueueSettings,
  Schedule,
  Unscoped,
  Webhook,
  WebhookDelivery,
  SystemToken,
  AuditAction,
  AuditEntry,
  AuditInput,
} from "../core/types.js";
import { BATCH_STATES, FINISHED_BATCH_STATES, UNFINISHED_STATES } from "../core/types.js";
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
  errorText,
  decideChild,
  decideRelease,
  decideFlowVerdict,
  defaultQueue,
  dependencyAlreadyFailed,
  EventOutsideTransactionError,
  eventRow,
  eventsFor,
  mergeQueueSettings,
  patchedKeys,
  QUEUE_COLUMNS,
  toConsumer,
  toStoredEvent,
  checkSynchronous,
  type Transition,
  dependencyNotFound,
  FAILED_STATES,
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
} from "./shared.js";
import {
  emptyCounts,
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
  type PromoteResult,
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
  type TransitionResult,
  tenantShare,
  webhookConsumer,
  Credential,
} from "./store.js";
import { effectiveQuotas, isTenantId, NO_QUOTAS, QUOTA_NAMES, type NewTenant, type QuotaDefaults, type QuotaName, type Tenant, type TenantId, type TenantQuotas, type TenantStatus, type TenantUsage } from "../core/tenant.js";
import { TenantGate } from "./tenant-gate.js";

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

const sqlList = (states: JobState[]) => states.map((st) => `'${st}'`).join(", ");
const UNFINISHED_SQL = sqlList(UNFINISHED_STATES);
const FAILED_SQL = sqlList(FAILED_STATES);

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
         jobs_cancelled = jobs_cancelled + ?, updated_at = MAX(updated_at, ?)
       WHERE tenant_id = ? AND id = ? RETURNING *`,
      d.blocked,
      d.delayed,
      d.waiting,
      d.active,
      d.completed,
      d.dead,
      d.cancelled,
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
      const known = this.all("SELECT DISTINCT queue FROM metric_samples WHERE tenant_id = ?", tenant).map((r) => s(r.queue));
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
    try {
      this.tx(() => {
        this.run(
          `INSERT INTO tenants (id, name, status, created_at, updated_at, ${QUOTA_SELECT}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          t.id,
          t.name,
          t.status,
          t.createdAt,
          t.updatedAt,
          ...QUOTA_NAMES.map((q) => quotas[q]),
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

  /** An audit entry about a tenant (its creation, status or quotas), in the caller's transaction. */
  private writeAudit(tenant: TenantId, a: AuditInput): void {
    this.run(
      "INSERT INTO audit_log (tenant_id, actor_kind, token_id, action, target_id, at, request_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
      tenant,
      a.actor.kind,
      a.actor.tokenId,
      a.action,
      a.targetId,
      a.at,
      a.actor.requestId,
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
   * Retention: deletes completed and cancelled jobs. Dead jobs are kept for inspection, and so is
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
            AND EXISTS (SELECT 1 FROM jobs j WHERE j.tenant_id = t.id AND j.state IN ('completed', 'cancelled') AND j.finished_at < ?)
          ORDER BY t.id`,
        ts,
      );
      const share = tenantShare(limit, tenants.length);
      let deleted = 0;
      for (const t of tenants) {
        const res = this.run(
          `DELETE FROM jobs WHERE id IN (
             SELECT j.id FROM jobs j
              WHERE j.tenant_id = ? AND j.state IN ('completed', 'cancelled') AND j.finished_at < ?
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
    // Finished batches with no job left (after the deletes above): each active tenant that has
    // some, through its own view (every statement of it bound to the tenant), a fair share each.
    const due: TenantId[] = [];
    for (const t of await this.listTenants()) if (t.status === "active" && this.view(t.id).hasFinishedBatchesBefore(ts)) due.push(t.id);
    const share = tenantShare(limit, due.length);
    for (const id of due) this.view(id).deleteFinishedBatchesBefore(ts, share);
    return deleted;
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

  async insertJob(job: Unscoped<Job>): Promise<RecordedEvent[]> {
    checkStorable(job);
    checkUnbatched([job]);
    return this.tx(() => {
      this.insertJobRow(job);
      this.enforce(JOB_QUOTAS, job.createdAt);
      return this.recordEvents({ kind: "insert", inserted: [{ ...job, tenantId: this.tenantId }], settled: [] });
    });
  }

  async insertJobs(jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: InsertOptions = {}): Promise<InsertResult> {
    checkUnbatched(jobs);
    return this.tx(() => {
      const { stored, inserted, settled } = this.insertBatch(jobs, events, dependencies, true);
      this.enforce(JOB_QUOTAS, latest(jobs));
      return { jobs: stored, settled, events: this.recordEvents({ kind: "insert", inserted, settled, firedSchedule: options.firedSchedule }) };
    });
  }

  async insertFlow(flow: NewFlow): Promise<InsertFlowResult> {
    return this.tx(() => {
      checkFlow(flow);
      checkUnbatched(flow.jobs);
      const { inserted, settled } = this.insertBatch(flow.jobs, flow.events, flow.dependencies, false);
      this.enforce(JOB_QUOTAS, latest(flow.jobs));
      return { settled, events: this.recordEvents({ kind: "insert", inserted, settled }) };
    });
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
    jobs.forEach(checkStorable);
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
        terminated_by, tenant_id, traceparent, batch_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
      job.batchId ?? null,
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
    const where: string[] = ["tenant_id = ?"];
    const params: SQLInputValue[] = [this.tenantId];
    if (filter.queue) {
      where.push("queue = ?");
      params.push(filter.queue);
    }
    if (filter.state) {
      where.push("state = ?");
      params.push(filter.state);
    }
    if (filter.name) {
      where.push("name = ?");
      params.push(filter.name);
    }
    if (filter.scheduleId) {
      where.push("schedule_id = ?");
      params.push(filter.scheduleId);
    }
    if (filter.batchId) {
      where.push("batch_id = ?");
      params.push(filter.batchId);
    }
    if (filter.cursor) {
      where.push("id < ?");
      params.push(filter.cursor);
    }
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    const sql = `SELECT * FROM jobs WHERE ${where.join(" AND ")} ORDER BY id DESC LIMIT ?`;
    const rows = this.c.db.prepare(sql).all(...params, limit + 1) as Row[];
    const items = rows.slice(0, limit).map(toJob);
    const nextCursor = rows.length > limit ? items[items.length - 1]!.id : null;
    return { items, nextCursor };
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

  async claimNext(p: ClaimParams): Promise<ClaimResult | undefined> {
    checkClaim(p);
    // A cheap look without the write lock first, so that idle workers polling empty (or full,
    // or paused) queues don't queue up for it. Only a hint: the decision is made again below,
    // inside the transaction, where nothing can change under it.
    if (this.pickClaimable(p) === undefined) return undefined;
    return this.tx(() => {
      const id = this.pickClaimable(p);
      if (id === undefined) return undefined;
      const row = this.get(
        `UPDATE jobs SET state = 'active', attempts = attempts + 1, worker_id = ?, lease_token = ?,
           lease_expires_at = ?, started_at = ?, updated_at = ?, progress = 0
         WHERE id = ? AND state = 'waiting' AND tenant_id = ?
         RETURNING *`,
        p.workerId,
        p.leaseToken,
        p.leaseExpiresAt,
        p.now,
        p.now,
        id,
        this.tenantId,
      );
      // Can't happen while the transaction holds the write lock; the state check is a second
      // line of defence.
      if (!row) return undefined;
      const job = toJob(row);
      this.insertEventRow(job.id, "claimed", { workerId: p.workerId, attempt: job.attempts }, p.now);
      return { job, events: this.recordEvents({ kind: "claim", job, workerId: p.workerId, at: p.now }) };
    });
  }

  /** The id of the job claimNext would lease right now, if any. */
  private pickClaimable(p: ClaimParams): string | undefined {
    const queues = [...new Set(p.queues)].filter((q) => !p.exclude?.includes(q) && this.hasRoom(q));
    if (queues.length === 0) return undefined;
    const placeholders = queues.map(() => "?").join(", ");
    const row = this.get(
      `SELECT id FROM jobs
        WHERE tenant_id = ? AND queue IN (${placeholders}) AND state = 'waiting' AND run_at <= ?
        ORDER BY priority DESC, run_at ASC, id ASC
        LIMIT 1`,
      this.tenantId,
      ...queues,
      p.now,
    );
    return row ? String(row.id) : undefined;
  }

  /** Whether a queue may start another job: not paused, and below its concurrency limit (0 = none). */
  private hasRoom(queue: string): boolean {
    const q = this.get("SELECT paused, concurrency FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, queue);
    if (!q) return true; // never configured: defaults, no limits
    if (Number(q.paused) === 1) return false;
    const limit = Number(q.concurrency);
    return limit <= 0 || this.activeIn(queue) < limit;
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

  async completeJob(id: string, leaseToken: string, result: Json | null, now: number): Promise<TransitionResult | undefined> {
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
      return this.withEvents(changed, { kind: "complete", ...changed, at: now });
    });
  }

  async scheduleRetry(id: string, leaseToken: string, rawError: string, runAt: number, now: number): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.tx(() => {
      const res = this.run(
        `UPDATE jobs SET state = 'delayed', run_at = ?, last_error = ?, updated_at = ?,
           worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
        runAt,
        error,
        now,
        id,
        leaseToken,
        this.tenantId,
      );
      if (Number(res.changes) === 0) return undefined;
      this.insertEventRow(id, "retry_scheduled", { error, delayMs: runAt - now }, now);
      const changed = this.transitioned(id, "active", []);
      return this.withEvents(changed, { kind: "retry-scheduled", job: changed.job, error, delayMs: runAt - now, at: now });
    });
  }

  async markDead(id: string, leaseToken: string, rawError: string, now: number): Promise<TransitionResult | undefined> {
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
      return this.withEvents(changed, { kind: "dead", ...changed, error, at: now });
    });
  }

  async cancelJob(id: string, now: number): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const before = this.jobRow(id);
      if (!before || !UNFINISHED_STATES.includes(before.state)) return undefined;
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
    });
  }

  async retryJob(id: string, now: number): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const changed = this.retryOne(id, now);
      if (!changed) return undefined;
      // A retried job (and the dependents it revives) is unfinished again: it counts.
      this.enforce(["maxUnfinishedJobs"], now);
      return this.withEvents(changed, { kind: "retry", ...changed, at: now });
    });
  }

  /**
   * retryJob's change, in the caller's transaction (retryJob's, or retryBatch's for each job):
   * undefined if the job isn't dead or cancelled; a ConflictError if it can't come back.
   */
  private retryOne(id: string, now: number): Changed | undefined {
    const before = this.jobRow(id);
    if (!before || !FAILED_STATES.includes(before.state)) return undefined;
    const parents = this.parentRows(id);
    // A job never runs without a dependency it was created with.
    const missing = parents.filter((p) => p.state === null).map((p) => p.id);
    if (missing.length > 0) throw new ConflictError(retryMissingDependencies(id, missing));
    const failed = parents.find((p) => p.onFailure === "fail" && FAILED_STATES.includes(p.state!));
    if (failed) throw new ConflictError(retryFailedDependency(failed));
    // Coming back would make it unfinished again: not while another unfinished job has its key.
    const holder = before.uniqueKey === null ? undefined : this.holderOfKey(before.queue, before.uniqueKey);
    if (holder) throw new ConflictError(retryKeyHeld(id, holder.id, before.uniqueKey!));
    const state: JobState = parents.some((p) => UNFINISHED_STATES.includes(p.state!)) ? "blocked" : "waiting";
    this.run(
      `UPDATE jobs SET state = ?, run_at = ?, updated_at = ?, finished_at = NULL, worker_id = NULL,
         lease_token = NULL, lease_expires_at = NULL, attempts = 0, terminated_by = NULL
       WHERE id = ? AND state = ? AND tenant_id = ?`,
      state,
      now,
      now,
      id,
      before.state,
      this.tenantId,
    );
    this.insertEventRow(id, "retried", { previousState: before.state, state }, now);
    return this.transitioned(id, before.state, this.reviveDependents(id, now));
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
             last_error = NULL, attempts = 0
           WHERE id = ? AND state = 'cancelled' AND tenant_id = ?`,
          now,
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
               worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
             ${sameLease}`,
            p.retryAt,
            p.error,
            p.now,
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

  /** Hand the job back untouched: it keeps its place, and the claim's attempt is returned. */
  async releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined> {
    return this.tx(() => {
      const workerId = this.get("SELECT worker_id FROM jobs WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?", id, leaseToken, this.tenantId)?.worker_id;
      const res = this.run(
        `UPDATE jobs SET state = 'waiting', updated_at = ?, worker_id = NULL, lease_token = NULL,
           lease_expires_at = NULL, attempts = MAX(attempts - 1, 0)
         WHERE id = ? AND state = 'active' AND lease_token = ? AND tenant_id = ?`,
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
              MIN(CASE WHEN state = 'cancelled' THEN id END) AS cancelled_id,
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
    this.run(
      "UPDATE jobs SET state = ?, run_at = ?, updated_at = ? WHERE id = ? AND state = 'blocked' AND tenant_id = ?",
      release.state,
      release.runAt,
      now,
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

  async getQueue(name: string): Promise<QueueSettings | undefined> {
    const row = this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name);
    return row ? toQueue(row) : undefined;
  }

  /**
   * Read, merge, check and write in one BEGIN IMMEDIATE transaction: nothing can commit between
   * the read and the write (KB-28 was a read in one call and a write of every setting in another).
   * Only the patched columns are written.
   */
  async updateQueue(name: string, patch: QueuePatch, now: number, audit?: AuditInput): Promise<QueueUpdate> {
    return this.tx(() => {
      const row = this.get("SELECT * FROM queues WHERE tenant_id = ? AND name = ?", this.tenantId, name);
      const before = row ? toQueue(row) : undefined;
      const after = mergeQueueSettings(before ?? defaultQueue(name, now), patch, now);
      const keys = patchedKeys(patch);
      if (!before) {
        this.run(
          `INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          name,
          after.paused ? 1 : 0,
          after.concurrency,
          after.rateLimitMax,
          after.rateLimitIntervalMs,
          after.defaultMaxAttempts,
          after.createdAt,
          after.updatedAt,
          this.tenantId,
        );
      } else {
        const sets = [...keys.map((k) => `${QUEUE_COLUMNS[k]} = ?`), "updated_at = ?"];
        const values = keys.map((k) => (k === "paused" ? (after.paused ? 1 : 0) : after[k]));
        this.run(`UPDATE queues SET ${sets.join(", ")} WHERE name = ? AND tenant_id = ?`, ...values, now, name, this.tenantId);
      }
      if (audit) this.writeAudit(audit);
      return { before, after, events: this.recordEvents({ kind: "queue-update", tenantId: this.tenantId, before, after, patch, at: now }) };
    });
  }

  async listQueues(): Promise<QueueSettings[]> {
    // include queues that only exist implicitly via jobs
    const rows = this.all(
      `SELECT q.name, q.paused, q.concurrency, q.rate_limit_max, q.rate_limit_interval_ms, q.default_max_attempts,
              q.created_at, q.updated_at
         FROM queues q WHERE q.tenant_id = ?
       UNION ALL
       SELECT j.queue AS name, 0, 0, 0, 0, 3, MIN(j.created_at), MIN(j.created_at)
         FROM jobs j
        WHERE j.tenant_id = ? AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.tenant_id = j.tenant_id AND q.name = j.queue)
        GROUP BY j.queue
       ORDER BY name`,
      this.tenantId,
      this.tenantId,
    );
    return rows.map(toQueue);
  }

  async insertSchedule(s: Unscoped<Schedule>, audit?: AuditInput): Promise<void> {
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
         next_run_at, last_run_at, last_job_id, created_at, updated_at, tenant_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
    );
  }

  async updateSchedule(id: string, patch: SchedulePatch, audit?: AuditInput): Promise<boolean> {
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
    checkStorable(p.job);
    checkUnbatched([p.job]);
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
      `INSERT INTO webhooks (id, url, secret, events, queues, enabled, created_at, previous_secret, previous_secret_expires_at, tenant_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      w.id,
      w.url,
      w.secret,
      JSON.stringify(w.events),
      JSON.stringify(w.queues),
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
            `SELECT COALESCE(max(jobs_blocked + jobs_delayed + jobs_waiting + jobs_active + jobs_completed + jobs_dead + jobs_cancelled), 0) AS n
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
    };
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
      "INSERT INTO audit_log (tenant_id, actor_kind, token_id, action, target_id, at, request_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
      this.tenantId,
      a.actor.kind,
      a.actor.tokenId,
      a.action,
      a.targetId,
      a.at,
      a.actor.requestId,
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

/** Quotas every job insert is held to. */
const JOB_QUOTAS: QuotaName[] = ["maxUnfinishedJobs", "maxEnqueuePerMinute"];

/** The latest creation time among jobs being written (the enqueue rate's "now"). */
function latest(jobs: { createdAt: number }[]): number {
  return jobs.reduce((t, j) => Math.max(t, j.createdAt), 0);
}

function scheduleValue(key: keyof SchedulePatch, value: unknown): SQLInputValue {
  if (key === "payload") return JSON.stringify(value ?? null);
  if (key === "enabled") return value ? 1 : 0;
  return value as SQLInputValue;
}
