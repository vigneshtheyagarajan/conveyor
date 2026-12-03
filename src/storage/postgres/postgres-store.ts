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
//
// Lock order, so that concurrent transitions can't deadlock: a transaction locks parents before
// children, and several rows of one kind in id order. Jobs get ids that increase with creation
// time and a dependent is created after its dependencies, so "parents first" is "lower ids
// first". Unique-key locks are taken first by inserts but after the job's row by a retry, so a
// retry and an insert of a job with the same key that depends on the retried job can deadlock.
// A deadlock PostgreSQL detects (that one, or a cascade through rows created out of order)
// rolls the transaction back and Db.transaction runs it again.
import { createHash } from "node:crypto";
import { ConflictError, ValidationError } from "../../core/errors.js";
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
  dependencyAlreadyFailed,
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
} from "../shared.js";
import {
  emptyCounts,
  type ClaimParams,
  type ExpireLeaseParams,
  type FireOutcome,
  type FireScheduleParams,
  type FlowCancellation,
  type InsertResult,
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
  Credential,
} from "../store.js";
import { DEFAULT_TENANT, isTenantId, NO_QUOTAS, QUOTA_NAMES, type NewTenant, type QuotaName, type Tenant, type TenantId, type TenantQuotas, type TenantStatus, type TenantUsage } from "../../core/tenant.js";
import { TenantGate } from "../tenant-gate.js";
import { checkSchemaName, quoteIdent, sqlState, type Db, type Listener, type Queryable, type Row } from "./db.js";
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
  "terminated_by", "tenant_id",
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
  ];
}

const placeholders = (n: number, from = 1) => Array.from({ length: n }, (_, i) => `$${i + from}`).join(", ");


/** Qualified table names. */
type Tables = Record<
  "jobs" | "queues" | "events" | "schedules" | "webhooks" | "deliveries" | "tokens" | "deps" | "flowEvents" | "migrations" | "tenants" | "systemTokens" | "audit" | "auditRetention",
  string
>;

/**
 * The PostgreSQL store: the schema, the pool, LISTEN, and the sweeps across tenants (see
 * SystemStore). Everything else is done through a tenant's view, forTenant(id).
 */
export class PostgresStore implements SystemStore {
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
    };
  }

  /** The tenant's view; every call first passes the gate (the tenant exists and is active). */
  forTenant(id: TenantId): TenantStore {
    return this.gate.view(id, () => this.view(id));
  }

  /** The ungated view, for the sweeps' own transactions (which only pick active tenants' rows). */
  private view(id: TenantId): PostgresTenantStore {
    if (!isTenantId(id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(id)}`);
    let v = this.views.get(id);
    if (!v) this.views.set(id, (v = new PostgresTenantStore({ db: this.db, schema: this.schema, channel: this.channel, t: this.t }, id)));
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
    try {
      await this.db.transaction(async (tx) => {
        await tx.query(`INSERT INTO ${this.t.tenants} (id, name, status, created_at, updated_at, ${QUOTA_SELECT}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, [
          t.id,
          t.name,
          t.status,
          t.createdAt,
          t.updatedAt,
          ...QUOTA_NAMES.map((q) => quotas[q]),
        ]);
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
    this.listener ??= this.db
      .listen(this.channel, {
        onNotify: (payload) => {
          const { tenantId, queue } = parseWakePayload(payload);
          for (const w of this.watchers) w.onWake(queue, tenantId);
        },
        onReconnect: () => {
          for (const w of this.watchers) w.onReconnect?.();
        },
      })
      .catch(() => undefined);
    await this.listener;
    return {
      close: async () => {
        this.watchers.delete(handlers);
        if (this.watchers.size === 0) await this.stopListening();
      },
    };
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
      const result: ReconcileResult = { jobs: [], flowOutcomes: [] };
      for (const [tenant, ids] of byTenant) {
        const settled = await this.view(tenant).settleBlocked(tx, ids, now);
        result.jobs.push(...settled.jobs);
        result.flowOutcomes.push(...settled.flowOutcomes);
      }
      return result;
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
  async promoteDelayed(now: number, limit: number): Promise<number> {
    // One statement: the promotion, and a notification per queue that got jobs, delivered when
    // the statement commits.
    const res = await this.db.query<{ promoted: number }>(
      `WITH due AS (
         SELECT t.id FROM ${this.t.tenants} t
          WHERE t.status = 'active'
            AND EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.tenant_id = t.id AND j.state = 'delayed' AND j.run_at <= $1)),
       share AS (SELECT GREATEST(1, CEIL($2::numeric / GREATEST(count(*), 1)))::int AS n FROM due),
       picked AS (
         SELECT p.id FROM due CROSS JOIN share CROSS JOIN LATERAL (
           SELECT j.id FROM ${this.t.jobs} j
            WHERE j.tenant_id = due.id AND j.state = 'delayed' AND j.run_at <= $1
            ORDER BY j.run_at, j.id LIMIT share.n FOR UPDATE SKIP LOCKED) p),
       promoted AS (
         UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1
           FROM picked WHERE j.id = picked.id AND j.state = 'delayed' AND j.run_at <= $1
         RETURNING j.tenant_id, j.queue),
       notified AS (SELECT pg_notify($3, tenant_id || ':' || queue) FROM (SELECT DISTINCT tenant_id, queue FROM promoted) q)
       SELECT (SELECT count(*) FROM promoted) AS promoted, (SELECT count(*) FROM notified) AS notified`,
      [now, limit, this.channel],
    );
    return res.rows[0]!.promoted;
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
  async listPendingFlowOutcomes(limit: number): Promise<FlowOutcome[]> {
    return (
      await this.db.query(
        `SELECT f.* FROM ${this.t.flowEvents} f JOIN ${this.t.tenants} t ON t.id = f.tenant_id AND t.status = 'active'
          WHERE f.dispatched_at IS NULL ORDER BY f.at, f.flow_id LIMIT $1`,
        [limit],
      )
    ).rows.map(toFlowOutcome);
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
}

/** One tenant's view of a PostgresStore: every statement binds the tenant (see TenantStore). */
class PostgresTenantStore implements TenantStore {
  private readonly db: Db;
  private readonly schema: string;
  private readonly channel: string;
  private readonly t: Tables;

  constructor(
    ctx: PgContext,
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
  private async queuesToWake(tx: Queryable, jobs: Pick<Job, "state" | "queue">[], leftActive?: Job): Promise<string[]> {
    const queues = jobs.filter((j) => j.state === "waiting").map((j) => j.queue);
    if (leftActive) {
      const limited = (await tx.query<{ n: number }>(`SELECT concurrency AS n FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, leftActive.queue])).rows[0];
      if (limited && limited.n > 0) queues.push(leftActive.queue);
    }
    return queues;
  }

  // ---------------------------------------------------------------------------------------------
  // Jobs

  async insertJob(job: Unscoped<Job>): Promise<void> {
    checkStorable(job);
    await this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      if (job.uniqueKey !== null && UNFINISHED_STATES.includes(job.state)) await this.lockKey(tx, job.queue, job.uniqueKey);
      await this.insertJobRow(tx, job);
      await this.enforce(tx, quotas, JOB_QUOTAS, job.createdAt);
      await this.wake(tx, job.state === "waiting" ? [job.queue] : []);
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

  async insertJobs(jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[] = []): Promise<InsertResult> {
    jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const result = await this.insertBatch(tx, jobs, events, dependencies, true);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(jobs));
      return result;
    });
  }

  async insertFlow(flow: NewFlow): Promise<JobTransition[]> {
    checkFlow(flow);
    flow.jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const { settled } = await this.insertBatch(tx, flow.jobs, flow.events, flow.dependencies, false);
      await this.enforce(tx, quotas, JOB_QUOTAS, latest(flow.jobs));
      return settled;
    });
  }

  /**
   * insertJobs' and insertFlow's work, in their transaction. With `checkKeys`, a job whose
   * unique key an unfinished job holds isn't inserted, and neither are its events and edges.
   */
  private async insertBatch(tx: Queryable, jobs: Unscoped<Job>[], events: NewJobEvent[], dependencies: DependencyEdge[], checkKeys: boolean): Promise<InsertResult> {
    // Every unique key this batch may take, locked up front in one order (see lockKey).
    const keys = jobs.filter((j) => j.uniqueKey !== null && UNFINISHED_STATES.includes(j.state)).map((j) => [j.queue, j.uniqueKey!] as const);
    for (const [queue, key] of [...new Map(keys.map((k) => [JSON.stringify(k), k])).values()].sort((x, y) => (JSON.stringify(x) < JSON.stringify(y) ? -1 : 1))) {
      await this.lockKey(tx, queue, key);
    }
    const notInserted = new Set<string>();
    const stored: Job[] = [];
    for (const job of jobs) {
      const holder = checkKeys ? await this.insertUnlessKeyHeld(tx, job) : await this.insertJobRow(tx, job).then(() => undefined);
      if (holder) notInserted.add(job.id);
      stored.push(holder ?? { ...job, tenantId: this.tenantId });
    }
    for (const e of events) if (!notInserted.has(e.jobId)) await this.insertEvent(tx, e.jobId, e.type, e.data, e.at);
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
    const inserted = jobs.filter((j) => !notInserted.has(j.id) && !children.has(j.id));
    await this.wake(tx, await this.queuesToWake(tx, [...inserted, ...settled.map((t) => t.job)]));
    return { jobs: stored, settled };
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

  async claimNext(p: ClaimParams): Promise<Job | undefined> {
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
      const outcome = await this.db.transaction(async (tx): Promise<{ again: string[] } | { job: Job | undefined }> => {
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
        if (open.length === 0) return { job: undefined };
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
        if (!row) return { job: undefined };
        const job = toJob(row);
        await this.insertEvent(tx, job.id, "claimed", { workerId: p.workerId, attempt: job.attempts }, p.now);
        return { job };
      });
      if ("again" in outcome) {
        for (const q of outcome.again) exclusive.add(q);
        continue;
      }
      return outcome.job;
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
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *`,
          [result === null || result === undefined ? null : JSON.stringify(result), now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      await this.insertEvent(tx, id, "completed", null, now);
      return this.transitioned(tx, toJob(row), "active", await this.settleDependents(tx, id, now), now);
    });
  }

  async scheduleRetry(id: string, leaseToken: string, rawError: string, runAt: number, now: number): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                  worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
            WHERE id = $4 AND state = 'active' AND lease_token = $5 AND tenant_id = $6 RETURNING *`,
          [runAt, error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      await this.insertEvent(tx, id, "retry_scheduled", { error, delayMs: runAt - now }, now);
      return this.transitioned(tx, toJob(row), "active", []);
    });
  }

  async markDead(id: string, leaseToken: string, rawError: string, now: number): Promise<TransitionResult | undefined> {
    const error = errorText(rawError);
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'dead', last_error = $1, finished_at = $2, updated_at = $2,
                  lease_token = NULL, lease_expires_at = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 AND tenant_id = $5 RETURNING *`,
          [error, now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      const job = toJob(row);
      await this.insertEvent(tx, id, "dead", { error, attempts: job.attempts }, now);
      return this.transitioned(tx, job, "active", await this.settleDependents(tx, id, now), now);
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
      await this.insertEvent(tx, p.id, "lease_expired", p.event, p.now);
      // A dead job settles its dependents, like any other way of dying (markDead).
      return this.transitioned(tx, toJob(row), "active", dead ? await this.settleDependents(tx, p.id, p.now) : [], dead ? p.now : undefined);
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
      return this.transitioned(tx, toJob(row), before.state, await this.settleDependents(tx, id, now), now);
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
          const result = await this.transitioned(tx, toJob(row), before.state, await this.reviveDependents(tx, id, now));
          // A retried job (and the dependents it revives) is unfinished again: it counts.
          await this.enforce(tx, quotas, ["maxUnfinishedJobs"], now);
          return result;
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
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'waiting', updated_at = $1, worker_id = NULL, lease_token = NULL,
                  lease_expires_at = NULL, attempts = GREATEST(attempts - 1, 0)
            WHERE id = $2 AND state = 'active' AND lease_token = $3 AND tenant_id = $4 RETURNING *`,
          [now, id, leaseToken, this.tenantId],
        )
      ).rows[0];
      if (!row) return undefined;
      await this.insertEvent(tx, id, "released", null, now);
      return this.transitioned(tx, toJob(row), "active", []);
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
  async settleBlocked(tx: Queryable, ids: string[], now: number): Promise<ReconcileResult> {
    const out: JobTransition[] = [];
    for (const id of ids) {
      const t = await this.settleChild(tx, id, now, null);
      if (!t) continue; // already settled by an earlier job's cascade in this batch, or by someone else
      out.push(t);
      if (t.job.state === "cancelled") out.push(...(await this.settleDependents(tx, t.job.id, now)));
    }
    await this.wake(tx, await this.queuesToWake(tx, out.map((t) => t.job)));
    return { jobs: out, flowOutcomes: await this.recordFlowOutcomes(tx, out.map((t) => t.job.id), now) };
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
  private async transitioned(tx: Queryable, job: Job, from: JobState, dependents: JobTransition[], now?: number): Promise<TransitionResult> {
    const flowOutcomes = now === undefined ? [] : await this.recordFlowOutcomes(tx, [job.id, ...dependents.map((t) => t.job.id)], now);
    await this.wake(tx, await this.queuesToWake(tx, [job, ...dependents.map((t) => t.job)], from === "active" ? job : undefined));
    return { job, from, dependents, flowOutcomes };
  }

  /**
   * Decide and record the verdict of each flow these jobs belong to, where there is one to
   * record. The flows are locked first, in flow id order; they are then decided in the order the
   * jobs name them.
   */
  private async recordFlowOutcomes(tx: Queryable, jobIds: string[], now: number): Promise<FlowOutcome[]> {
    const rows = (
      await tx.query<{ id: string; flow_id: string }>(`SELECT id, flow_id FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2 AND flow_id IS NOT NULL`, [
        jobIds,
        this.tenantId,
      ])
    ).rows;
    const flowOf = new Map(rows.map((r) => [r.id, r.flow_id]));
    const flows = [...new Set(jobIds.map((id) => flowOf.get(id)).filter((f): f is string => f !== undefined))];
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
    const res = await q.query(`INSERT INTO ${this.t.events} (job_id, type, data, at) SELECT id, $2, $3, $4 FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $5`, [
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
  // Queues

  async getQueue(name: string): Promise<QueueSettings | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.queues} WHERE tenant_id = $1 AND name = $2`, [this.tenantId, name])).rows[0];
    return row ? toQueue(row) : undefined;
  }

  /**
   * Takes the queue's advisory lock exclusively, so it waits for claims in flight on the queue:
   * once this returns, no claim that saw the old settings (say, not paused) can still commit.
   */
  async upsertQueue(q: QueueSettings, audit?: AuditInput): Promise<void> {
    await this.db.transaction(async (tx) => {
      await this.lockQueue(tx, q.name, true);
      await tx.query(
        `INSERT INTO ${this.t.queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (tenant_id, name) DO UPDATE SET paused = excluded.paused, concurrency = excluded.concurrency,
           rate_limit_max = excluded.rate_limit_max, rate_limit_interval_ms = excluded.rate_limit_interval_ms,
           default_max_attempts = excluded.default_max_attempts, updated_at = excluded.updated_at`,
        [q.name, q.paused, q.concurrency, q.rateLimitMax, q.rateLimitIntervalMs, q.defaultMaxAttempts, q.createdAt, q.updatedAt, this.tenantId],
      );
      if (audit) await this.writeAudit(tx, audit);
      // Resumed, or given a higher limit: its waiting jobs may be claimable now.
      if (!q.paused) await this.wake(tx, [q.name]);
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
    return this.db.transaction(async (tx) =>
      this.audited(tx, (await tx.query(`DELETE FROM ${this.t.webhooks} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId])).rowCount > 0, audit),
    );
  }

  async insertDelivery(d: WebhookDelivery): Promise<void> {
    await this.insertDeliveryRow(this.db, d);
  }

  /**
   * webhook_deliveries has no tenant column: a delivery is written only for one of this tenant's
   * webhooks (INSERT ... SELECT from the webhook's row). Throws if the webhook isn't found.
   */
  private async insertDeliveryRow(q: Queryable, d: WebhookDelivery): Promise<void> {
    const res = await q.query(
      `INSERT INTO ${this.t.deliveries} (id, webhook_id, event, body, status, attempts, last_status_code, last_error, next_attempt_at, created_at, updated_at)
       SELECT $1, id, $3, $4, $5, $6, $7, $8, $9, $10, $11 FROM ${this.t.webhooks} WHERE id = $2 AND tenant_id = $12`,
      [d.id, d.webhookId, d.event, d.body, d.status, d.attempts, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.createdAt, d.updatedAt, this.tenantId],
    );
    if (res.rowCount !== 1) throw new Error(`webhook ${d.webhookId} not found`);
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
      flowOutcomes.push(...(await this.recordFlowOutcomes(tx, dependents.map((t) => t.job.id), now)));
      const freed = await Promise.all(cancelled.filter((t) => t.from === "active").map((t) => this.queuesToWake(tx, [], t.job)));
      await this.wake(tx, [...(await this.queuesToWake(tx, dependents.map((t) => t.job))), ...freed.flat()]);
      return { jobs: cancelled, dependents, flowOutcomes };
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

  /** The UPDATE's condition (not yet claimed) is re-checked if another dispatcher got there first. */
  async claimFlowOutcome(flowId: string, now: number, deliveries: WebhookDelivery[]): Promise<boolean> {
    return this.db.transaction(async (tx) => {
      const res = await tx.query(`UPDATE ${this.t.flowEvents} SET dispatched_at = $1 WHERE flow_id = $2 AND tenant_id = $3 AND dispatched_at IS NULL`, [
        now,
        flowId,
        this.tenantId,
      ]);
      if (res.rowCount === 0) return false;
      for (const d of deliveries) await this.insertDeliveryRow(tx, d);
      return true;
    });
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
  async fireSchedule(p: FireScheduleParams): Promise<FireOutcome> {
    checkStorable(p.job);
    return this.db.transaction(async (tx) => {
      const quotas = await this.quotaLock(tx, JOB_QUOTAS);
      const row = (
        await tx.query<{ overlap: string }>(
          `SELECT overlap FROM ${this.t.schedules} WHERE id = $1 AND enabled AND next_run_at = $2 AND cron = $3 AND timezone = $4 AND tenant_id = $5 FOR UPDATE`,
          [p.scheduleId, p.slot, p.cron, p.timezone, this.tenantId],
        )
      ).rows[0];
      if (!row) return "stale";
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
      return skip ? "skipped" : atQuota ? "quota" : "fired";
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
