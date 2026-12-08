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
// - Claims take a per-queue advisory lock: exclusive for a queue with a concurrency limit (the
//   count of active jobs and the claim must not interleave), shared otherwise. Changing a queue's
//   settings takes it exclusively, so once a pause has returned no claim that read the queue as
//   running can still commit. The job itself is picked with FOR NO KEY UPDATE SKIP LOCKED.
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
//   only the patched columns are written.
// - Events: every change writes its events through its own transaction's client (recordEvents
//   refuses anything else), after the rows it changed, each with its tenant's id. Positions are
//   given after commit, by sequenceEvents, one round at a time under an advisory lock (see its
//   comment), in one global order for every tenant.
//
// Lock order, so that concurrent transitions can't deadlock: a transaction locks parents before
// children, and several rows of one kind in id order. Jobs get ids that increase with creation
// time and a dependent is created after its dependencies, so "parents first" is "lower ids
// first". Unique-key locks are taken first by inserts but after the job's row by a retry, so a
// retry and an insert of a job with the same key that depends on the retried job can deadlock.
// A deadlock PostgreSQL detects (that one, or a cascade through rows created out of order)
// rolls the transaction back and Db.transaction runs it again.
import { createHash, randomUUID } from "node:crypto";
import { ConflictError, NotFoundError, ValidationError } from "../../core/errors.js";
import { domainEventTenant, type RecordedEvent } from "../../core/events.js";
import { capQueues, type MetricSample } from "../../metrics/fold.js";
import type {
  ApiToken,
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
} from "../../core/types.js";
import { UNFINISHED_STATES } from "../../core/types.js";
import type { Json } from "../../util/json.js";
import { isDone, migrationStatus, runMigrations, type Migration, type MigrationState, type MigrationStatus } from "../migrate.js";
import {
  checkClaim,
  checkFlow,
  checkStorable,
  decideChild,
  decideFlowVerdict,
  decideRelease,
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
  errorText,
  FAILED_STATES,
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
  toSchedule,
  toToken,
  toSystemToken,
  toCredential,
  toWebhook,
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
  type ClaimDeliveriesParams,
  type ClaimParams,
  type ClaimResult,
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
  type PromoteResult,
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
  type TransitionResult,
  webhookConsumer,
  Credential,
} from "../store.js";
import {
  DEFAULT_TENANT,
  isTenantId,
  JOB_LOG_CAP_NAMES,
  NO_JOB_LOG_CAPS,
  NO_QUOTAS,
  QUOTA_NAMES,
  type NewTenant,
  type QuotaName,
  type Tenant,
  type TenantId,
  type TenantJobLogCaps,
  type TenantQuotas,
  type TenantStatus,
  type TenantUsage,
} from "../../core/tenant.js";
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
const UNIQUE_INDEX = "idx_jobs_unique_unfinished";
/** The unique constraint on schedules.name (PostgreSQL's default name for an inline UNIQUE). */
const SCHEDULE_NAME_KEY = "schedules_tenant_id_name_key";
/** Conflict target of the partial unique index on unfinished jobs' keys. */
const ON_KEY_CONFLICT = `ON CONFLICT (tenant_id, queue, unique_key) WHERE unique_key IS NOT NULL AND state IN (${UNFINISHED_SQL}) DO NOTHING`;

const JOB_COLUMNS = [
  "id", "queue", "name", "payload", "state", "priority", "attempts", "max_attempts", "backoff", "timeout_ms",
  "run_at", "created_at", "updated_at", "started_at", "finished_at", "worker_id", "lease_token",
  "lease_expires_at", "progress", "result", "last_error", "unique_key", "schedule_id", "flow_id", "flow_key",
  "terminated_by", "tenant_id", "traceparent",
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
  ];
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

const placeholders = (n: number, from = 1) => Array.from({ length: n }, (_, i) => `$${i + from}`).join(", ");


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
  | "logs"
  | "logAttempts"
  | "logUsage",
  string
>;

/**
 * The PostgreSQL store: the schema, the pool, LISTEN, and the sweeps across tenants (see
 * SystemStore). Everything else is done through a tenant's view, forTenant(id).
 */
export class PostgresStore implements SystemStore {
  /** Transactions commit in any order: positions are given after commit (sequenceEvents). */
  readonly positionsOnInsert = false;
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
      logs: `${q}.job_logs`,
      logAttempts: `${q}.job_log_attempts`,
      logUsage: `${q}.job_log_usage`,
    };
    this.ctx = { db: this.db, schema: this.schema, channel: this.channel, t: this.t, state: { localSequencers: 0 } };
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
          `INSERT INTO ${this.t.tenants} (id, name, status, created_at, updated_at, ${QUOTA_SELECT}, ${JOB_LOG_CAP_SELECT}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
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
                  ${QUOTA_COLUMNS.maxUnfinishedJobs} = CASE WHEN $2 THEN $3::bigint ELSE ${QUOTA_COLUMNS.maxUnfinishedJobs} END,
                  ${QUOTA_COLUMNS.maxSchedules} = CASE WHEN $4 THEN $5::bigint ELSE ${QUOTA_COLUMNS.maxSchedules} END,
                  ${QUOTA_COLUMNS.maxWebhooks} = CASE WHEN $6 THEN $7::bigint ELSE ${QUOTA_COLUMNS.maxWebhooks} END,
                  ${QUOTA_COLUMNS.maxTokens} = CASE WHEN $8 THEN $9::bigint ELSE ${QUOTA_COLUMNS.maxTokens} END,
                  ${QUOTA_COLUMNS.maxEnqueuePerMinute} = CASE WHEN $10 THEN $11::bigint ELSE ${QUOTA_COLUMNS.maxEnqueuePerMinute} END,
                  updated_at = $12
            WHERE id = $13 RETURNING *`,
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

  /** An audit entry about a tenant (its creation, status or quotas), in the caller's transaction. */
  private async writeAudit(tx: Queryable, tenant: TenantId, a: AuditInput): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.audit} (tenant_id, actor_kind, token_id, action, target_id, at, request_id) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [tenant, a.actor.kind, a.actor.tokenId, a.action, a.targetId, a.at, a.actor.requestId],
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
                         WHERE d.child_id = j.id AND d.tenant_id = j.tenant_id AND d.on_failure = 'fail' AND p.state IN ('dead', 'cancelled'))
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
   * Retention: completed and cancelled jobs finished before `ts`, except those with an unfinished
   * dependent. The candidates are locked first, then deleted by a second statement that checks
   * for dependents again: it sees a dependent whose insert committed while this waited for the lock
   * (one statement would check against what it saw when it started, and delete the job anyway).
   */
  async deleteFinishedBefore(ts: number, limit: number): Promise<number> {
    const noUnfinishedDependent = `NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id AND c.tenant_id = d.tenant_id
                                                WHERE d.parent_id = j.id AND d.tenant_id = j.tenant_id AND c.state IN (${UNFINISHED_SQL}))`;
    return this.db.transaction(async (tx) => {
      // Fair between tenants, like promoteDelayed: each active tenant with expired jobs gets its share.
      const ids = (
        await tx.query<{ id: string }>(
          `WITH due AS (
             SELECT t.id FROM ${this.t.tenants} t
              WHERE t.status = 'active'
                AND EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = t.id AND j.state IN ('completed', 'cancelled') AND j.finished_at < $1)),
           share AS (SELECT GREATEST(1, CEIL($2::numeric / GREATEST(count(*), 1)))::int AS n FROM due)
           SELECT p.id FROM due CROSS JOIN share CROSS JOIN LATERAL (
             SELECT j.id FROM ${this.t.jobs} j
              WHERE j.tenant_id = due.id AND j.state IN ('completed', 'cancelled') AND j.finished_at < $1 AND ${noUnfinishedDependent}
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
    const events = eventsFor(t);
    const history = tail.history ?? [];
    // Unless this process runs a sequencer of its own (which its own commits nudge in-process),
    // a nudge to sequencers elsewhere: NOTIFY, delivered when this transaction commits.
    // PostgreSQL wakes every listening connection for each notifying commit, so processes that
    // sequence their own events don't send it. The queues' wake-ups are sent either way.
    const notify = [...new Set(tail.wake ?? [])];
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
   * An INSERT of history rows, in order, its parameters appended to `params`. With `tenant`, a row
   * is written only if its job is that tenant's (job_events has no tenant column: this is what
   * keeps a path from attaching history to another tenant's job); a job not found is an error.
   */
  historySql(history: HistoryRow[], params: unknown[], tenant?: TenantId): string {
    const param = (v: unknown) => `$${params.push(v)}`;
    const data = (h: HistoryRow) => (h.data === null ? null : JSON.stringify(h.data));
    if (history.length <= MAX_VALUES_ROWS) {
      const values = history.map((h) => `(${[h.jobId, h.type, data(h), h.at].map(param).join(", ")})`).join(", ");
      if (tenant === undefined) return `INSERT INTO ${this.t.events} (job_id, type, data, at) VALUES ${values}`;
      return `INSERT INTO ${this.t.events} (job_id, type, data, at)
        SELECT j.id, h.type::text, h.data::text, h.at::bigint FROM (VALUES ${values}) AS h(job_id, type, data, at)
          JOIN ${this.t.jobs} j ON j.id = h.job_id AND j.tenant_id = ${param(tenant)}`;
    }
    const from = `unnest(${param(history.map((h) => h.jobId))}::text[], ${param(history.map((h) => h.type))}::text[],
                    ${param(history.map(data))}::text[], ${param(history.map((h) => h.at))}::bigint[])
             WITH ORDINALITY AS h(job_id, type, data, at, n)`;
    if (tenant === undefined) return `INSERT INTO ${this.t.events} (job_id, type, data, at) SELECT job_id, type, data, at FROM ${from} ORDER BY n`;
    return `INSERT INTO ${this.t.events} (job_id, type, data, at)
      SELECT j.id, h.type, h.data, h.at FROM ${from} JOIN ${this.t.jobs} j ON j.id = h.job_id AND j.tenant_id = ${param(tenant)} ORDER BY h.n`;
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
      const known = (await tx.query<{ queue: string }>(`SELECT DISTINCT queue FROM ${this.t.metrics} WHERE tenant_id = $1`, [tenant])).rows.map((r) => r.queue);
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
class PostgresTenantStore implements TenantStore {
  private readonly db: Db;
  private readonly schema: string;
  private readonly channel: string;
  private readonly t: Tables;

  constructor(
    ctx: PgContext,
    private readonly log: PgEventLog,
    readonly tenantId: TenantId,
  ) {
    this.db = ctx.db;
    this.schema = ctx.schema;
    this.channel = ctx.channel;
    this.t = ctx.t;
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
  private async queuesToWake(tx: Queryable, jobs: Pick<Job, "state" | "queue">[], leftActive?: Job, concurrency?: number): Promise<string[]> {
    const queues = jobs.filter((j) => j.state === "waiting").map((j) => j.queue);
    if (leftActive) {
      const limit =
        concurrency ??
        (await tx.query<{ n: number }>(`SELECT concurrency AS n FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, leftActive.queue])).rows[0]?.n ??
        0;
      if (limit > 0) queues.push(leftActive.queue);
    }
    return queues;
  }

  /** The wake-up notification payloads of these queues. */
  private payloads(queues: Iterable<string>): string[] {
    return [...new Set(queues)].map((q) => wakePayload(this.tenantId, q));
  }

  /** In a RETURNING clause on jobs: the job's queue's concurrency limit (0 if none), for queuesToWake. */
  private get queueConcurrencySql(): string {
    return `COALESCE((SELECT q.concurrency FROM ${this.t.queues} q WHERE q.tenant_id = ${this.t.jobs}.tenant_id AND q.name = ${this.t.jobs}.queue), 0) AS queue_concurrency`;
  }

  private recordEvents(tx: Queryable, t: Transition, tail: Tail = {}): Promise<RecordedEvent[]> {
    return this.log.recordEvents(tx, t, tail);
  }

  /**
   * A transition's result with its events recorded, in one statement with the job's history row
   * (`history`) and the wake-ups for the queues it gave work to (queuesToWake; `concurrency`: the
   * job's queue's limit if the caller already read it, for a job that left active).
   */
  private async withEvents(tx: Queryable, changed: Changed, t: Transition, history: HistoryRow[] = [], concurrency?: number): Promise<TransitionResult> {
    const wake = await this.queuesToWake(tx, [changed.job, ...changed.dependents.map((d) => d.job)], changed.from === "active" ? changed.job : undefined, concurrency);
    return { ...changed, events: await this.recordEvents(tx, t, { history, wake: this.payloads(wake), checkTenant: this.tenantId }) };
  }

  // ---------------------------------------------------------------------------------------------
  // Jobs

  async insertJob(job: Unscoped<Job>): Promise<RecordedEvent[]> {
    checkStorable(job);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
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

  async insertJobs(jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: InsertOptions = {}): Promise<InsertResult> {
    jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const { stored, inserted, settled, wake } = await this.insertBatch(tx, jobs, events, dependencies, true);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(jobs));
      return { jobs: stored, settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled, firedSchedule: options.firedSchedule }, { wake: this.payloads(wake) }) };
    });
  }

  async insertFlow(flow: NewFlow): Promise<InsertFlowResult> {
    checkFlow(flow);
    flow.jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const { inserted, settled, wake } = await this.insertBatch(tx, flow.jobs, flow.events, flow.dependencies, false);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(flow.jobs));
      return { settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled }, { wake: this.payloads(wake) }) };
    });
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
    const where: string[] = ["tenant_id = $1"];
    const params: unknown[] = [this.tenantId];
    const add = (column: string, op: string, value: unknown) => {
      params.push(value);
      where.push(`${column} ${op} $${params.length}`);
    };
    if (filter.queue) add("queue", "=", filter.queue);
    if (filter.state) add("state", "=", filter.state);
    if (filter.name) add("name", "=", filter.name);
    if (filter.scheduleId) add("schedule_id", "=", filter.scheduleId);
    if (filter.cursor) add("id", "<", filter.cursor);
    const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
    params.push(limit + 1);
    const rows = (
      await this.db.query(
        `SELECT * FROM ${this.t.jobs} WHERE ${where.join(" AND ")} ORDER BY id DESC LIMIT $${params.length}`,
        params,
      )
    ).rows;
    const items = rows.slice(0, limit).map(toJob);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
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

  // ---------------------------------------------------------------------------------------------
  // Claims

  async claimNext(p: ClaimParams): Promise<ClaimResult | undefined> {
    checkClaim(p);
    // Sorted: every claim takes the queue locks in the same order, so claims can't deadlock.
    const queues = [...new Set(p.queues)].filter((q) => !p.exclude?.includes(q)).sort();
    if (queues.length === 0) return undefined;
    // A look without a transaction first, so that idle workers polling empty queues don't open
    // transactions. Only a hint: everything is decided again below, under the locks.
    const hint = (
      await this.db.query<{ due: boolean; limited: string[] }>(
        `SELECT EXISTS (SELECT 1 FROM ${this.t.jobs} WHERE tenant_id = $3 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2) AS due,
                ARRAY(SELECT name FROM ${this.t.queues} WHERE tenant_id = $3 AND name = ANY($1::text[]) AND concurrency > 0) AS limited`,
        [queues, p.now, this.tenantId],
      )
    ).rows[0]!;
    if (!hint.due) return undefined;
    const exclusive = new Set(hint.limited);
    for (;;) {
      const outcome = await this.db.transaction(async (tx): Promise<{ again: string[] } | { claimed: ClaimResult | undefined }> => {
        for (const queue of queues) await this.lockQueue(tx, queue, exclusive.has(queue));
        // Read under the locks (a new statement, so it sees every claim that committed before).
        const settings = (
          await tx.query<{ name: string; paused: boolean; concurrency: number; active: number }>(
            `SELECT q.name, q.paused, q.concurrency,
                    (SELECT count(*) FROM ${this.t.jobs} j WHERE j.tenant_id = q.tenant_id AND j.queue = q.name AND j.state = 'active') AS active
               FROM ${this.t.queues} q WHERE q.tenant_id = $2 AND q.name = ANY($1::text[])`,
            [queues, this.tenantId],
          )
        ).rows;
        // A limit set since the hint: its count is only safe under the exclusive lock. Start again.
        const unprotected = settings.filter((s) => s.concurrency > 0 && !exclusive.has(s.name)).map((s) => s.name);
        if (unprotected.length > 0) return { again: unprotected };
        const closed = new Set(settings.filter((s) => s.paused || (s.concurrency > 0 && s.active >= s.concurrency)).map((s) => s.name));
        const open = queues.filter((q) => !closed.has(q));
        if (open.length === 0) return { claimed: undefined };
        const row = (
          await tx.query(
            `WITH next AS (
               SELECT id FROM ${this.t.jobs}
                WHERE tenant_id = $6 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2
                ORDER BY priority DESC, run_at, id
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED)
             UPDATE ${this.t.jobs} j SET state = 'active', attempts = j.attempts + 1, worker_id = $3, lease_token = $4,
                    lease_expires_at = $5, started_at = $2, updated_at = $2, progress = 0
               FROM next WHERE j.id = next.id AND j.state = 'waiting' AND j.tenant_id = $6
             RETURNING j.*`,
            [open, p.now, p.workerId, p.leaseToken, p.leaseExpiresAt, this.tenantId],
          )
        ).rows[0];
        if (!row) return { claimed: undefined };
        const job = toJob(row);
        const history = [{ jobId: job.id, type: "claimed", data: { workerId: p.workerId, attempt: job.attempts }, at: p.now }];
        return { claimed: { job, events: await this.recordEvents(tx, { kind: "claim", job, workerId: p.workerId, at: p.now }, { history, checkTenant: this.tenantId }) } };
      });
      if ("again" in outcome) {
        for (const q of outcome.again) exclusive.add(q);
        continue;
      }
      return outcome.claimed;
    }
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

  async completeJob(id: string, leaseToken: string, result: Json | null, now: number): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'completed', result = $1, finished_at = $2, updated_at = $2, progress = 1,
                  lease_token = NULL, lease_expires_at = NULL, last_error = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *, ${this.queueConcurrencySql}`,
          [result === null || result === undefined ? null : JSON.stringify(result), now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", await this.settleDependents(tx, id, now), now);
      return this.withEvents(tx, changed, { kind: "complete", ...changed, at: now }, [{ jobId: id, type: "completed", data: null, at: now }], Number(row.queue_concurrency));
    });
  }

  async scheduleRetry(id: string, leaseToken: string, rawError: string, runAt: number, now: number): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                  worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
            WHERE id = $4 AND state = 'active' AND lease_token = $5 AND tenant_id = $6 RETURNING *, ${this.queueConcurrencySql}`,
          [runAt, error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", []);
      return this.withEvents(
        tx,
        changed,
        { kind: "retry-scheduled", job: changed.job, error, delayMs: runAt - now, at: now },
        [{ jobId: id, type: "retry_scheduled", data: { error, delayMs: runAt - now }, at: now }],
        Number(row.queue_concurrency),
      );
    });
  }

  async markDead(id: string, leaseToken: string, rawError: string, now: number): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'dead', last_error = $1, finished_at = $2, updated_at = $2,
                  lease_token = NULL, lease_expires_at = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *, ${this.queueConcurrencySql}`,
          [error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const job = toJob(row);
      const changed = await this.transitioned(tx, job, "active", await this.settleDependents(tx, id, now), now);
      return this.withEvents(
        tx,
        changed,
        { kind: "dead", ...changed, error, at: now },
        [{ jobId: id, type: "dead", data: { error, attempts: job.attempts }, at: now }],
        Number(row.queue_concurrency),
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
              `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                      worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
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
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
            WHERE id = $2 AND tenant_id = $3 RETURNING *`,
          [now, id, this.tenantId],
        )
      ).rows[0]!;
      await this.insertEvent(tx, id, "cancelled", { previousState: before.state }, now);
      const changed = await this.transitioned(tx, toJob(row), before.state, await this.settleDependents(tx, id, now), now);
      return this.withEvents(tx, changed, { kind: "cancel", ...changed, at: now });
    });
  }

  async retryJob(id: string, now: number): Promise<TransitionResult | undefined> {
    // A concurrent insert can take the job's unique key between the holder check and the update;
    // the update then fails on the unique index. Run it again: this time the check sees the
    // holder and refuses with the usual ConflictError.
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.db.transaction(async (tx) => {
          // The tenant's row before anything else, if it has a job quota (see quotaLock).
          const quotas = await this.quotaLock(tx, ["maxUnfinishedJobs"]);
          // Parents first, then the job: the lock order of every transaction (a completing
          // dependency updates itself, then locks its dependents). Locking the job first and its
          // dependencies second deadlocked against a dependency completing at the same moment.
          // Locked FOR SHARE, like an insert's: a dependency finishing at the same time is either
          // seen finished here or waits, and then settles this job (blocked again) itself. (The
          // edges never change, so reading them before locking the job is safe.)
          const parents = await this.parentRows(tx, id, true);
          const before = await this.lockedJob(tx, id);
          if (!before || !FAILED_STATES.includes(before.state)) return undefined;
          // A job never runs without a dependency it was created with.
          const missing = parents.filter((p) => p.state === null).map((p) => p.id);
          if (missing.length > 0) throw new ConflictError(retryMissingDependencies(id, missing));
          const failed = parents.find((p) => p.onFailure === "fail" && FAILED_STATES.includes(p.state!));
          if (failed) throw new ConflictError(retryFailedDependency(failed));
          // Coming back would make it unfinished again: not while another unfinished job has its key.
          if (before.uniqueKey !== null) await this.lockKey(tx, before.queue, before.uniqueKey);
          const holder = before.uniqueKey === null ? undefined : await this.holderOfKey(tx, before.queue, before.uniqueKey);
          if (holder) throw new ConflictError(retryKeyHeld(id, holder.id, before.uniqueKey!));
          const state: JobState = parents.some((p) => UNFINISHED_STATES.includes(p.state!)) ? "blocked" : "waiting";
          const row = (
            await tx.query(
              `UPDATE ${this.t.jobs} SET state = $1, run_at = $2, updated_at = $2, finished_at = NULL, worker_id = NULL,
                      lease_token = NULL, lease_expires_at = NULL, attempts = 0, terminated_by = NULL
                WHERE id = $3 AND tenant_id = $4 RETURNING *`,
              [state, now, id, this.tenantId],
            )
          ).rows[0]!;
          await this.insertEvent(tx, id, "retried", { previousState: before.state, state }, now);
          const changed = await this.transitioned(tx, toJob(row), before.state, await this.reviveDependents(tx, id, now));
          // A retried job (and the dependents it revives) is unfinished again: it counts.
          await this.enforce(tx, quotas, ["maxUnfinishedJobs"], now);
          return this.withEvents(tx, changed, { kind: "retry", ...changed, at: now });
        });
      } catch (err) {
        const keyTaken = sqlState(err) === "23505" && (err as { constraint?: string }).constraint === UNIQUE_INDEX;
        if (!keyTaken || attempt >= 3) throw err;
      }
    }
  }

  /** Hand the job back untouched: it keeps its place, and the claim's attempt is returned. */
  async releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      // The worker it is taken from, read in the same statement (the update clears it).
      const row = (
        await tx.query<Row & { released_by: string | null }>(
          `WITH old AS (SELECT id, worker_id FROM ${this.t.jobs} WHERE id = $2 AND state = 'active' AND lease_token = $3 AND tenant_id = $4 FOR UPDATE)
           UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1, worker_id = NULL, lease_token = NULL,
                  lease_expires_at = NULL, attempts = GREATEST(j.attempts - 1, 0)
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
            `UPDATE ${this.t.jobs} SET state = 'blocked', updated_at = $1, finished_at = NULL, terminated_by = NULL, last_error = NULL, attempts = 0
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
      await tx.query(`UPDATE ${this.t.jobs} SET state = $1, run_at = $2, updated_at = $3 WHERE id = $4 AND tenant_id = $5 RETURNING *`, [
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
                min(CASE WHEN state = 'cancelled' THEN id END) AS cancelled_id,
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
            WHERE j.tenant_id = $1 AND j.state IN ('completed', 'dead', 'cancelled') AND j.finished_at < $2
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
   * are written. queue.paused / queue.resumed are decided from that locked row (KB-28).
   */
  async updateQueue(name: string, patch: QueuePatch, now: number, audit?: AuditInput): Promise<QueueUpdate> {
    return this.db.transaction(async (tx) => {
      await this.lockQueue(tx, name, true);
      const row = (await tx.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2 FOR UPDATE`, [this.tenantId, name])).rows[0];
      const before = row ? toQueue(row) : undefined;
      const after = mergeQueueSettings(before ?? defaultQueue(name, now), patch, now);
      if (!before) {
        // No row yet: nothing else inserts one while this holds the queue's lock.
        await tx.query(
          `INSERT INTO ${this.t.queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
          [name, after.paused, after.concurrency, after.rateLimitMax, after.rateLimitIntervalMs, after.defaultMaxAttempts, after.createdAt, after.updatedAt, this.tenantId],
        );
      } else {
        const keys = patchedKeys(patch);
        const values: unknown[] = keys.map((k) => after[k]);
        const sets = [...keys.map((k, i) => `${QUEUE_COLUMNS[k]} = $${i + 1}`), `updated_at = $${keys.length + 1}`];
        await tx.query(`UPDATE ${this.t.queues} SET ${sets.join(", ")} WHERE name = $${keys.length + 2} AND tenant_id = $${keys.length + 3}`, [...values, now, name, this.tenantId]);
      }
      if (audit) await this.writeAudit(tx, audit);
      // Resumed, or given a higher limit: its waiting jobs may be claimable now.
      if (!after.paused) await this.wake(tx, [name]);
      return { before, after, events: await this.recordEvents(tx, { kind: "queue-update", tenantId: this.tenantId, before, after, patch, at: now }) };
    });
  }

  async listQueues(): Promise<QueueSettings[]> {
    // Including queues that only exist through their jobs, with the default settings.
    const rows = (
      await this.db.query(
        `SELECT name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at
           FROM ${this.t.queues} WHERE tenant_id = $1
         UNION ALL
         SELECT j.queue, false, 0, 0, 0, 3, min(j.created_at), min(j.created_at)
           FROM ${this.t.jobs} j
          WHERE j.tenant_id = $1 AND NOT EXISTS (SELECT 1 FROM ${this.t.queues} q WHERE q.tenant_id = j.tenant_id AND q.name = j.queue)
          GROUP BY j.queue
         ORDER BY name`,
        [this.tenantId],
      )
    ).rows;
    return rows.map(toQueue);
  }

  // ---------------------------------------------------------------------------------------------
  // Webhooks

  async insertWebhook(w: Unscoped<Webhook>, audit?: AuditInput): Promise<void> {
    checkOwnTenant(w, this.tenantId, `webhook ${w.id}`);
    await this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, ["maxWebhooks"]);
      await tx.query(
        `INSERT INTO ${this.t.webhooks} (id, url, secret, events, queues, enabled, created_at, previous_secret, previous_secret_expires_at, tenant_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
        [w.id, w.url, w.secret, JSON.stringify(w.events), JSON.stringify(w.queues), w.enabled, w.createdAt, w.previousSecret ?? null, w.previousSecretExpiresAt ?? null, this.tenantId],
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
            AND (NOT $3 OR d.on_failure <> 'ignore' OR p.state NOT IN ('dead', 'cancelled'))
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
      `INSERT INTO ${this.t.schedules} (id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at, tenant_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
      [s.id, s.name, s.queue, s.jobName, JSON.stringify(s.payload ?? null), s.cron, s.timezone, s.enabled, s.overlap, s.nextRunAt, s.lastRunAt, s.lastJobId, s.createdAt, s.updatedAt, this.tenantId],
    );
  }

  /** Only the given columns, in one UPDATE, so an edit and a tick never undo each other. */
  async updateSchedule(id: string, patch: SchedulePatch, audit?: AuditInput): Promise<boolean> {
    const sets: string[] = [];
    const params: unknown[] = [];
    for (const [key, value] of Object.entries(patch) as [keyof SchedulePatch, unknown][]) {
      if (value === undefined) continue;
      const column = SCHEDULE_COLUMNS[key];
      if (!column) throw new Error(`schedule has no column for ${String(key)}`);
      params.push(key === "payload" ? JSON.stringify(value ?? null) : key === "enabled" ? Boolean(value) : value);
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
    checkStorable(p.job);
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
  private async quotaLock(tx: Queryable, names: QuotaName[]): Promise<TenantQuotas> {
    const row = (await tx.query(`SELECT ${QUOTA_SELECT} FROM ${this.t.tenants} WHERE id = $1`, [this.tenantId])).rows[0];
    const q = row ? toQuotas(row) : NO_QUOTAS;
    if (limitedQuotas(q, names).length === 0) return q;
    const locked = (await tx.query(`SELECT ${QUOTA_SELECT} FROM ${this.t.tenants} WHERE id = $1 FOR UPDATE`, [this.tenantId])).rows[0];
    return locked ? toQuotas(locked) : NO_QUOTAS;
  }

  /** Fail the transaction (QuotaExceededError) if the tenant is now over one of `names`, its own writes counted. */
  private async enforce(tx: Queryable, q: TenantQuotas, names: QuotaName[], now: number): Promise<void> {
    for (const name of limitedQuotas(q, names)) overQuota(name, q[name]!, await this.count(tx, name, now, q[name]! + 1));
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
      case "maxTokens":
        return n(
          (
            await q.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM (SELECT 1 FROM ${this.t.tokens} WHERE tenant_id = $1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > $2) LIMIT $3) c`,
              [this.tenantId, now, cap],
            )
          ).rows,
        );
    }
  }

  async usage(now: number): Promise<TenantUsage> {
    return {
      unfinishedJobs: await this.count(this.db, "maxUnfinishedJobs", now),
      schedules: await this.count(this.db, "maxSchedules", now),
      webhooks: await this.count(this.db, "maxWebhooks", now),
      tokens: await this.count(this.db, "maxTokens", now),
      enqueuesLastMinute: await this.count(this.db, "maxEnqueuePerMinute", now),
    };
  }

  /** The audit entry of a change made in the caller's transaction. */
  private async writeAudit(tx: Queryable, a: AuditInput): Promise<void> {
    await tx.query(
      `INSERT INTO ${this.t.audit} (tenant_id, actor_kind, token_id, action, target_id, at, request_id) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [this.tenantId, a.actor.kind, a.actor.tokenId, a.action, a.targetId, a.at, a.actor.requestId],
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
