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
// - Queue settings (updateQueue): the queue's advisory lock exclusively, then its row FOR UPDATE;
//   only the patched columns are written.
// - Events: every change writes its events through its own transaction's client (recordEvents
//   refuses anything else), after the rows it changed. Positions are given after commit, by
//   sequenceEvents, one round at a time under an advisory lock (see its comment).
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
import type { RecordedEvent } from "../../core/events.js";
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
  Webhook,
  WebhookDelivery,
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
  toWebhook,
  type ParentState,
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
  type Store,
  type TransitionResult,
  webhookConsumer,
} from "../store.js";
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
 * The payload of the notification a transaction that wrote events sends (on the schema's channel,
 * with the queues' wake-ups): it can't be a queue name, which starts with a letter or digit.
 */
export const EVENTS_NUDGE = "*events";

const UNFINISHED_SQL = UNFINISHED_STATES.map((s) => `'${s}'`).join(", ");
const UNIQUE_INDEX = "idx_jobs_unique_unfinished";
/** Conflict target of the partial unique index on unfinished jobs' keys. */
/** Rows an INSERT writes as a VALUES list (a parameter per value) before it uses arrays instead. */
const MAX_VALUES_ROWS = 50;

/** Jobs inserted by one multi-row statement at most (each takes a parameter per column). */
const MAX_ROWS_PER_INSERT = 100;

const ON_KEY_CONFLICT = `ON CONFLICT (queue, unique_key) WHERE unique_key IS NOT NULL AND state IN (${UNFINISHED_SQL}) DO NOTHING`;

const JOB_COLUMNS = [
  "id", "queue", "name", "payload", "state", "priority", "attempts", "max_attempts", "backoff", "timeout_ms",
  "run_at", "created_at", "updated_at", "started_at", "finished_at", "worker_id", "lease_token",
  "lease_expires_at", "progress", "result", "last_error", "unique_key", "schedule_id", "flow_id", "flow_key",
  "terminated_by", "traceparent",
] as const; // prettier-ignore

function jobValues(job: Job): unknown[] {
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
  /** Queues to NOTIFY: work became claimable in them. */
  wake?: Iterable<string>;
}

const placeholders = (n: number, from = 1) => Array.from({ length: n }, (_, i) => `$${i + from}`).join(", ");

export class PostgresStore implements Store {
  /** Transactions commit in any order: positions are given after commit (sequenceEvents). */
  readonly positionsOnInsert = false;
  readonly db: Db;
  readonly schema: string;
  /** Qualified table names. */
  private readonly t: Record<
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
    | "log"
    | "sequence"
    | "consumers"
    | "metrics",
    string
  >;
  private readonly q: string;
  /** The LISTEN/NOTIFY channel of this schema. */
  readonly channel: string;
  private readonly listenEnabled: boolean;
  /** One listener connection for every watcher in this process, while there are any. */
  private listener?: Promise<Listener | undefined>;
  private watchers = new Set<QueueWatchHandlers>();
  private eventWatchers = new Set<EventWatchHandlers>();
  /** Sequencers running in this process (see sequencerRunning). */
  private localSequencers = 0;

  constructor(options: PostgresStoreOptions) {
    this.db = options.db;
    this.schema = checkSchemaName(options.schema ?? DEFAULT_SCHEMA);
    this.channel = channelOf(this.schema);
    this.listenEnabled = options.listen ?? true;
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
      log: `${q}.events`,
      sequence: `${q}.event_sequence`,
      consumers: `${q}.event_consumers`,
      metrics: `${q}.metric_samples`,
    };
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
    this.localSequencers = Math.max(0, this.localSequencers + (running ? 1 : -1));
  }

  /** The one listener connection of this store, started by the first watcher. */
  private async listen(): Promise<void> {
    this.listener ??= this.db
      .listen!(this.channel, {
        onNotify: (payload) => {
          if (payload === EVENTS_NUDGE) for (const w of this.eventWatchers) w.onEvents();
          else for (const w of this.watchers) w.onWake(payload);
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

  /**
   * Notify the channel for each queue in which jobs became claimable. In a transaction, the
   * notifications go out when it commits, and not at all if it rolls back. PostgreSQL sends one
   * notification per distinct queue per transaction however often it is called.
   */
  private async wake(tx: Queryable, queues: Iterable<string>): Promise<void> {
    for (const queue of new Set(queues)) await tx.query("SELECT pg_notify($1, $2)", [this.channel, queue]);
  }

  /** Queues to wake for these jobs: those now waiting, and (for a job that left active) a queue with a limit, which has a free slot now. */
  private async queuesToWake(tx: Queryable, jobs: Job[], leftActive?: Job, concurrency?: number): Promise<string[]> {
    const queues = jobs.filter((j) => j.state === "waiting").map((j) => j.queue);
    if (leftActive) {
      const limit = concurrency ?? (await tx.query<{ n: number }>(`SELECT concurrency AS n FROM ${this.t.queues} WHERE name = $1`, [leftActive.queue])).rows[0]?.n ?? 0;
      if (limit > 0) queues.push(leftActive.queue);
    }
    return queues;
  }

  /** In a RETURNING clause on jobs: the job's queue's concurrency limit (0 if none), for queuesToWake. */
  private get queueConcurrencySql(): string {
    return `COALESCE((SELECT q.concurrency FROM ${this.t.queues} q WHERE q.name = ${this.t.jobs}.queue), 0) AS queue_concurrency`;
  }

  // ---------------------------------------------------------------------------------------------
  // The event log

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
  private async recordEvents(tx: Queryable, t: Transition, tail: Tail = {}): Promise<RecordedEvent[]> {
    if (!isOpenTransaction(tx)) throw new EventOutsideTransactionError();
    const events = eventsFor(t);
    const history = tail.history ?? [];
    // Unless this process runs a sequencer of its own (which its own commits nudge in-process),
    // a nudge to sequencers elsewhere: NOTIFY, delivered when this transaction commits.
    // PostgreSQL wakes every listening connection for each notifying commit, so processes that
    // sequence their own events don't send it. The queues' wake-ups are sent either way.
    const notify = [...new Set(tail.wake ?? [])];
    if (events.length > 0 && this.localSequencers === 0) notify.push(EVENTS_NUDGE);
    if (events.length === 0 && history.length === 0 && notify.length === 0) return [];

    const rows = events.map(eventRow);
    const uids = events.map(() => randomUUID());
    const params: unknown[] = [];
    const param = (v: unknown) => `$${params.push(v)}`;
    // Plain VALUES lists for the usual few rows: this statement runs in nearly every transaction,
    // and a VALUES insert plans in a fraction of the time unnest() with ORDINALITY took (measured:
    // ~0.2 ms against ~0.7 ms planning and running). Large batches use the arrays (one parameter
    // per column, however many rows).
    const ctes: string[] = [];
    if (history.length > 0) ctes.push(`history AS (${this.historySql(history, params)})`);
    if (events.length > 0) {
      const values =
        events.length <= MAX_VALUES_ROWS
          ? `VALUES ${rows
              .map((r, i) => `(${[uids[i], r.type, r.jobId, r.queue, r.flowId, r.orderKey, r.data, r.at, r.traceparent].map(param).join(", ")})`)
              .join(", ")}`
          : `SELECT uid, type, job_id, queue, flow_id, order_key, data, at, traceparent
               FROM unnest(${param(uids)}::text[], ${param(rows.map((r) => r.type))}::text[], ${param(rows.map((r) => r.jobId))}::text[],
                           ${param(rows.map((r) => r.queue))}::text[], ${param(rows.map((r) => r.flowId))}::text[], ${param(rows.map((r) => r.orderKey))}::text[],
                           ${param(rows.map((r) => r.data))}::text[], ${param(rows.map((r) => r.at))}::bigint[], ${param(rows.map((r) => r.traceparent))}::text[])
                    WITH ORDINALITY AS e(uid, type, job_id, queue, flow_id, order_key, data, at, traceparent, n)
              ORDER BY n`;
      ctes.push(`inserted AS (INSERT INTO ${this.t.log} (uid, type, job_id, queue, flow_id, order_key, data, at, traceparent) ${values} RETURNING id, uid)`);
    }
    // What the statement returns: the events' ids, then (a row of nulls) the NOTIFYs, which run
    // only if the query reads them. Data-modifying CTEs always run.
    const selects: string[] = [];
    if (events.length > 0) selects.push("SELECT id, uid FROM inserted");
    if (notify.length > 0) {
      const channel = param(this.channel);
      selects.push(`SELECT NULL, NULL FROM (VALUES ${notify.map((n) => `(pg_notify(${channel}, ${param(n)}))`).join(", ")}) AS nudge(done)`);
    }
    let sql: string;
    if (selects.length > 0) sql = `${ctes.length > 0 ? `WITH ${ctes.join(",\n")}\n` : ""}${selects.join("\nUNION ALL\n")}`;
    else sql = this.historySql(history, params); // history alone
    const res = await tx.query<{ id: number | null; uid: string | null }>(sql, params);
    const ids = new Map(res.rows.filter((r) => r.uid !== null).map((r) => [r.uid!, Number(r.id)]));
    return events.map((e, i) => ({ ...e, id: ids.get(uids[i]!)!, uid: uids[i]!, position: null, traceparent: rows[i]!.traceparent }));
  }

  /**
   * A transition's result with its events recorded, in one statement with the job's history row
   * (`history`) and the wake-ups for the queues it gave work to (queuesToWake; `concurrency`: the
   * job's queue's limit if the caller already read it, for a job that left active).
   */
  private async withEvents(tx: Queryable, changed: Changed, t: Transition, history: HistoryRow[] = [], concurrency?: number): Promise<TransitionResult> {
    const wake = await this.queuesToWake(tx, [changed.job, ...changed.dependents.map((d) => d.job)], changed.from === "active" ? changed.job : undefined, concurrency);
    return { ...changed, events: await this.recordEvents(tx, t, { history, wake }) };
  }

  /**
   * Give committed events their positions, in id order, up to `limit`. Identity values are drawn
   * when a row is inserted, but transactions commit in any order, so a reader going by id could
   * pass an id whose transaction commits later, and never see it. Positions are given here
   * instead, after commit, one round at a time (an advisory lock; a round that finds it held does
   * nothing), and each round commits before the next can start: positions become visible in
   * order, so a reader that has seen position p has seen every position before it.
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
    return (await this.db.query(`SELECT * FROM ${this.t.log} WHERE position > $1 ORDER BY position LIMIT $2`, [opts.after ?? 0, opts.limit ?? null])).rows.map(
      toStoredEvent,
    );
  }

  /** The last position given, as a SQL expression: 0 before any event. */
  private get lastPositionSql(): string {
    return `COALESCE((SELECT last_position FROM ${this.t.sequence} WHERE id = 1), 0)`;
  }

  async registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer> {
    // "end": after the last position given. Events committed but not yet sequenced get later
    // positions, so the consumer still sees them.
    const position = from === "end" ? this.lastPositionSql : `COALESCE((SELECT min(position) - 1 FROM ${this.t.log}), ${this.lastPositionSql})`;
    const row = (
      await this.db.query(
        `WITH created AS (
           INSERT INTO ${this.t.consumers} (name, position, updated_at) VALUES ($1, ${position}, $2)
           ON CONFLICT (name) DO NOTHING RETURNING *)
         SELECT * FROM created UNION ALL SELECT * FROM ${this.t.consumers} WHERE name = $1 AND NOT EXISTS (SELECT 1 FROM created)`,
        [name, now],
      )
    ).rows[0];
    // Registered at the same moment by another connection: the insert waited for it and did
    // nothing, and this statement's snapshot predates its row. Read it now.
    return toConsumer(row ?? (await this.db.query(`SELECT * FROM ${this.t.consumers} WHERE name = $1`, [name])).rows[0]!);
  }

  async listConsumers(): Promise<EventConsumer[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.consumers} ORDER BY name`)).rows.map(toConsumer);
  }

  async deleteConsumer(name: string): Promise<boolean> {
    return (await this.db.query(`DELETE FROM ${this.t.consumers} WHERE name = $1`, [name])).rowCount > 0;
  }

  /**
   * The cursor row is locked FOR UPDATE SKIP LOCKED: a second process consuming under the same
   * name at the same moment doesn't wait, it finds the consumer busy. The events are read after
   * the lock, in a new statement, so they start after the cursor the previous batch committed;
   * positions become visible in order (sequenceEvents), so no event can appear behind the cursor.
   */
  async consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult> {
    return this.db.transaction(async (tx): Promise<ConsumeResult> => {
      const row = (await tx.query<{ position: number }>(`SELECT position FROM ${this.t.consumers} WHERE name = $1 FOR UPDATE SKIP LOCKED`, [name])).rows[0];
      if (!row) {
        const exists = (await tx.query(`SELECT 1 FROM ${this.t.consumers} WHERE name = $1`, [name])).rows.length > 0;
        if (exists) return { status: "busy" };
        throw new NotFoundError(`event consumer ${name} is not registered`);
      }
      const events = (await tx.query(`SELECT * FROM ${this.t.log} WHERE position > $1 ORDER BY position LIMIT $2`, [row.position, limit])).rows.map(toStoredEvent);
      if (events.length === 0) return { status: "consumed", events, position: row.position };
      const writes = checkSynchronous(handle(events)) ?? {};
      for (const d of writes.deliveries ?? []) await this.insertDeliveryRow(tx, d);
      if (writes.metrics) await this.addMetricSamples(tx, writes.metrics);
      const position = events.at(-1)!.position!;
      await tx.query(`UPDATE ${this.t.consumers} SET position = $1, updated_at = $2 WHERE name = $3`, [position, now, name]);
      return { status: "consumed", events, position };
    });
  }

  async eventLogStats(): Promise<EventLogStats> {
    // One statement for the totals, one for the consumers: each a consistent snapshot.
    const totals = (
      await this.db.query<{ n: number; unsequenced: number; oldest: number | null; last: number; oldest_unsequenced_at: number | null }>(
        `SELECT (SELECT count(*) FROM ${this.t.log}) AS n,
                (SELECT count(*) FROM ${this.t.log} WHERE position IS NULL) AS unsequenced,
                (SELECT min(position) FROM ${this.t.log}) AS oldest,
                ${this.lastPositionSql} AS last,
                (SELECT at FROM ${this.t.log} WHERE position IS NULL ORDER BY id LIMIT 1) AS oldest_unsequenced_at`,
      )
    ).rows[0]!;
    const consumers = (
      await this.db.query<Row & { first_at: number | null }>(
        `SELECT c.*, (SELECT at FROM ${this.t.log} e WHERE e.position > c.position ORDER BY e.position LIMIT 1) AS first_at
           FROM ${this.t.consumers} c ORDER BY c.name`,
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
   * Each DELETE reads the lowest cursor in its own statement: a cursor moving meanwhile only moves
   * up, so what it read is never too high, and an unprocessed event is never deleted. Unsequenced
   * rows (position NULL) are never candidates. Rows are picked in a CTE (once) and locked SKIP
   * LOCKED, so two pruners don't wait on each other.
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

  // ---------------------------------------------------------------------------------------------
  // Jobs

  async insertJob(job: Job): Promise<RecordedEvent[]> {
    checkStorable(job);
    return this.db.transaction(async (tx) => {
      if (job.uniqueKey !== null && UNFINISHED_STATES.includes(job.state)) await this.lockKey(tx, job.queue, job.uniqueKey);
      await this.insertJobRow(tx, job);
      return this.recordEvents(tx, { kind: "insert", inserted: [job], settled: [] }, { wake: job.state === "waiting" ? [job.queue] : [] });
    });
  }

  private async insertJobRow(q: Queryable, job: Job, suffix = ""): Promise<number> {
    const res = await q.query(
      `INSERT INTO ${this.t.jobs} (${JOB_COLUMNS.join(", ")}) VALUES (${placeholders(JOB_COLUMNS.length)}) ${suffix}`,
      jobValues(job),
    );
    return res.rowCount;
  }

  async insertJobs(jobs: Job[], events: NewJobEvent[], dependencies: DependencyEdge[] = [], options: InsertOptions = {}): Promise<InsertResult> {
    jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const { stored, inserted, settled, wake } = await this.insertBatch(tx, jobs, events, dependencies, true);
      return { jobs: stored, settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled, firedSchedule: options.firedSchedule }, { wake }) };
    });
  }

  async insertFlow(flow: NewFlow): Promise<InsertFlowResult> {
    checkFlow(flow);
    flow.jobs.forEach(checkStorable);
    return this.db.transaction(async (tx) => {
      const { inserted, settled, wake } = await this.insertBatch(tx, flow.jobs, flow.events, flow.dependencies, false);
      return { settled, events: await this.recordEvents(tx, { kind: "insert", inserted, settled }, { wake }) };
    });
  }

  /**
   * insertJobs' and insertFlow's work, in their transaction. With `checkKeys`, a job whose
   * unique key an unfinished job holds isn't inserted, and neither are its events and edges.
   */
  private async insertBatch(
    tx: Queryable,
    jobs: Job[],
    events: NewJobEvent[],
    dependencies: DependencyEdge[],
    checkKeys: boolean,
  ): Promise<{ stored: Job[]; inserted: Job[]; settled: JobTransition[]; wake: string[] }> {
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
      stored.push(...jobs);
    } else {
      for (const job of jobs) {
        const holder = checkKeys ? await this.insertUnlessKeyHeld(tx, job) : await this.insertJobRow(tx, job).then(() => undefined);
        if (holder) notInserted.add(job.id);
        stored.push(holder ?? job);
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
      const rows = (await tx.query<{ id: string; state: JobState }>(`SELECT id, state FROM ${this.t.jobs} WHERE id = ANY($1::text[]) ORDER BY id FOR SHARE`, [parentIds])).rows;
      for (const r of rows) parents.set(r.id, r.state);
    }
    const children = new Set<string>();
    for (const d of edges) {
      const state = parents.get(d.parentId);
      if (state === undefined) throw new ValidationError(dependencyNotFound(d.parentId));
      if (d.onFailure === "fail" && FAILED_STATES.includes(state)) throw new ConflictError(dependencyAlreadyFailed(d.parentId, state));
      await tx.query(`INSERT INTO ${this.t.deps} (child_id, parent_id, on_failure) VALUES ($1, $2, $3)`, [d.childId, d.parentId, d.onFailure]);
      children.add(d.childId);
    }
    const settled: JobTransition[] = [];
    for (const id of children) {
      const job = stored.find((j) => j.id === id)!;
      const t = await this.settleChild(tx, id, job.updatedAt, null);
      if (t) settled.push(t);
    }
    const inserted = jobs.filter((j) => !notInserted.has(j.id) && !children.has(j.id));
    const wake = await this.queuesToWake(tx, [...inserted, ...settled.map((t) => t.job)]);
    return { stored, inserted: jobs.filter((j) => !notInserted.has(j.id)), settled, wake };
  }

  /** Job rows and history rows, in one statement (at most MAX_ROWS_PER_INSERT jobs). */
  private async insertRowsWithHistory(tx: Queryable, jobs: Job[], history: HistoryRow[]): Promise<void> {
    if (jobs.length === 0) return this.insertHistory(tx, history);
    const params: unknown[] = [];
    const values = jobs.map((j) => `(${jobValues(j).map((v) => `$${params.push(v)}`).join(", ")})`);
    const insertJobs = `INSERT INTO ${this.t.jobs} (${JOB_COLUMNS.join(", ")}) VALUES ${values.join(", ")}`;
    if (history.length === 0) {
      await tx.query(insertJobs, params);
      return;
    }
    // The history's foreign key is checked at the end of the statement, when the jobs are in.
    await tx.query(`WITH jobs_in AS (${insertJobs}) ${this.historySql(history, params)}`, params);
  }

  /** History rows (job_events), in one statement. */
  private async insertHistory(tx: Queryable, history: HistoryRow[]): Promise<void> {
    if (history.length === 0) return;
    const params: unknown[] = [];
    await tx.query(this.historySql(history, params), params);
  }

  /** An INSERT of history rows, in order, its parameters appended to `params`. */
  private historySql(history: HistoryRow[], params: unknown[]): string {
    const param = (v: unknown) => `$${params.push(v)}`;
    const data = (h: HistoryRow) => (h.data === null ? null : JSON.stringify(h.data));
    if (history.length <= MAX_VALUES_ROWS) {
      return `INSERT INTO ${this.t.events} (job_id, type, data, at) VALUES ${history.map((h) => `(${[h.jobId, h.type, data(h), h.at].map(param).join(", ")})`).join(", ")}`;
    }
    return `INSERT INTO ${this.t.events} (job_id, type, data, at)
      SELECT job_id, type, data, at
        FROM unnest(${param(history.map((h) => h.jobId))}::text[], ${param(history.map((h) => h.type))}::text[],
                    ${param(history.map(data))}::text[], ${param(history.map((h) => h.at))}::bigint[])
             WITH ORDINALITY AS h(job_id, type, data, at, n)
       ORDER BY n`;
  }

  /**
   * Insert a job, unless it is unfinished and an unfinished job already holds its queue and
   * unique key (stored before, or earlier in this transaction): then return that job instead.
   * ON CONFLICT waits for a concurrent insert of the same key to commit or roll back, and the
   * holder is read in a new statement, which sees it once committed. If the holder finished in
   * between, the insert is tried again.
   */
  private async insertUnlessKeyHeld(tx: Queryable, job: Job): Promise<Job | undefined> {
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
    await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:key'), hashtext($1 || '.' || $2 || chr(1) || $3))", [this.schema, queue, uniqueKey]);
  }

  private async holderOfKey(q: Queryable, queue: string, uniqueKey: string): Promise<Job | undefined> {
    const row = (
      await q.query(
        `SELECT * FROM ${this.t.jobs} WHERE queue = $1 AND unique_key = $2 AND state IN (${UNFINISHED_SQL}) ORDER BY id LIMIT 1`,
        [queue, uniqueKey],
      )
    ).rows[0];
    return row ? toJob(row) : undefined;
  }

  async getJob(id: string): Promise<Job | undefined> {
    return this.jobRow(this.db, id);
  }

  private async jobRow(q: Queryable, id: string): Promise<Job | undefined> {
    const row = (await q.query(`SELECT * FROM ${this.t.jobs} WHERE id = $1`, [id])).rows[0];
    return row ? toJob(row) : undefined;
  }

  async listJobs(filter: JobFilter): Promise<Page<Job>> {
    const where: string[] = [];
    const params: unknown[] = [];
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
        `SELECT * FROM ${this.t.jobs}${where.length ? ` WHERE ${where.join(" AND ")}` : ""} ORDER BY id DESC LIMIT $${params.length}`,
        params,
      )
    ).rows;
    const items = rows.slice(0, limit).map(toJob);
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.id : null };
  }

  async countJobs(queue?: string): Promise<QueueCounts> {
    const rows = queue
      ? (await this.db.query<{ state: JobState; n: number }>(`SELECT state, count(*) AS n FROM ${this.t.jobs} WHERE queue = $1 GROUP BY state`, [queue])).rows
      : (await this.db.query<{ state: JobState; n: number }>(`SELECT state, count(*) AS n FROM ${this.t.jobs} GROUP BY state`)).rows;
    const counts = emptyCounts();
    for (const r of rows) counts[r.state] = Number(r.n);
    return counts;
  }

  async countActive(queue: string): Promise<number> {
    const row = (await this.db.query<{ n: number }>(`SELECT count(*) AS n FROM ${this.t.jobs} WHERE queue = $1 AND state = 'active'`, [queue])).rows[0];
    return Number(row?.n ?? 0);
  }

  async oldestWaiting(queue: string): Promise<number | null> {
    const row = (await this.db.query<{ t: number | null }>(`SELECT min(run_at) AS t FROM ${this.t.jobs} WHERE queue = $1 AND state = 'waiting'`, [queue])).rows[0];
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
        `SELECT EXISTS (SELECT 1 FROM ${this.t.jobs} WHERE queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2) AS due,
                ARRAY(SELECT name FROM ${this.t.queues} WHERE name = ANY($1::text[]) AND concurrency > 0) AS limited`,
        [queues, p.now],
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
                    (SELECT count(*) FROM ${this.t.jobs} j WHERE j.queue = q.name AND j.state = 'active') AS active
               FROM ${this.t.queues} q WHERE q.name = ANY($1::text[])`,
            [queues],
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
                WHERE queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2
                ORDER BY priority DESC, run_at, id
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED)
             UPDATE ${this.t.jobs} j SET state = 'active', attempts = j.attempts + 1, worker_id = $3, lease_token = $4,
                    lease_expires_at = $5, started_at = $2, updated_at = $2, progress = 0
               FROM next WHERE j.id = next.id AND j.state = 'waiting'
             RETURNING j.*`,
            [open, p.now, p.workerId, p.leaseToken, p.leaseExpiresAt],
          )
        ).rows[0];
        if (!row) return { claimed: undefined };
        const job = toJob(row);
        const history = [{ jobId: job.id, type: "claimed", data: { workerId: p.workerId, attempt: job.attempts }, at: p.now }];
        return { claimed: { job, events: await this.recordEvents(tx, { kind: "claim", job, workerId: p.workerId, at: p.now }, { history }) } };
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
    await tx.query(`SELECT ${fn}(hashtext('conveyor:queue'), hashtext($1 || '.' || $2))`, [this.schema, queue]);
  }

  // ---------------------------------------------------------------------------------------------
  // Leases and transitions

  async extendLease(id: string, leaseToken: string, leaseExpiresAt: number, now: number): Promise<boolean> {
    const res = await this.db.query(`UPDATE ${this.t.jobs} SET lease_expires_at = $1, updated_at = $2 WHERE id = $3 AND state = 'active' AND lease_token = $4`, [
      leaseExpiresAt,
      now,
      id,
      leaseToken,
    ]);
    return res.rowCount > 0;
  }

  async updateProgress(id: string, leaseToken: string, progress: number, now: number): Promise<boolean> {
    const res = await this.db.query(`UPDATE ${this.t.jobs} SET progress = $1, updated_at = $2 WHERE id = $3 AND state = 'active' AND lease_token = $4`, [
      progress,
      now,
      id,
      leaseToken,
    ]);
    return res.rowCount > 0;
  }

  async completeJob(id: string, leaseToken: string, result: Json | null, now: number): Promise<TransitionResult | undefined> {
    return this.db.transaction(async (tx) => {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'completed', result = $1, finished_at = $2, updated_at = $2, progress = 1,
                  lease_token = NULL, lease_expires_at = NULL, last_error = NULL
            WHERE id = $3 AND state = 'active' AND lease_token = $4 RETURNING *, ${this.queueConcurrencySql}`,
          [result === null || result === undefined ? null : JSON.stringify(result), now, id, leaseToken],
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
            WHERE id = $4 AND state = 'active' AND lease_token = $5 RETURNING *, ${this.queueConcurrencySql}`,
          [runAt, error, now, id, leaseToken],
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
            WHERE id = $3 AND state = 'active' AND lease_token = $4 RETURNING *, ${this.queueConcurrencySql}`,
          [error, now, id, leaseToken],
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
      const sameLease = "id = $4 AND state = 'active' AND lease_token IS NOT DISTINCT FROM $5::text AND lease_expires_at = $6";
      const dead = p.retryAt === null;
      const row = (
        dead
          ? await tx.query(
              `UPDATE ${this.t.jobs} SET state = 'dead', last_error = $1, finished_at = $2, updated_at = $3,
                      lease_token = NULL, lease_expires_at = NULL
                WHERE ${sameLease} RETURNING *`,
              [p.error, p.now, p.now, p.id, p.leaseToken, p.leaseExpiresAt],
            )
          : await tx.query(
              `UPDATE ${this.t.jobs} SET state = 'delayed', run_at = $1, last_error = $2, updated_at = $3,
                      worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
                WHERE ${sameLease} RETURNING *`,
              [p.retryAt, p.error, p.now, p.id, p.leaseToken, p.leaseExpiresAt],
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
            WHERE id = $2 RETURNING *`,
          [now, id],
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
                WHERE id = $3 RETURNING *`,
              [state, now, id],
            )
          ).rows[0]!;
          await this.insertEvent(tx, id, "retried", { previousState: before.state, state }, now);
          const changed = await this.transitioned(tx, toJob(row), before.state, await this.reviveDependents(tx, id, now));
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
          `WITH old AS (SELECT id, worker_id FROM ${this.t.jobs} WHERE id = $2 AND state = 'active' AND lease_token = $3 FOR UPDATE)
           UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1, worker_id = NULL, lease_token = NULL,
                  lease_expires_at = NULL, attempts = GREATEST(j.attempts - 1, 0)
             FROM old WHERE j.id = old.id AND j.state = 'active' AND j.lease_token = $3
           RETURNING j.*, old.worker_id AS released_by`,
          [now, id, leaseToken],
        )
      ).rows[0];
      if (!row) return undefined;
      const changed = await this.transitioned(tx, toJob(row), "active", []);
      return this.withEvents(tx, changed, { kind: "release", job: changed.job, workerId: row.released_by, at: now }, [{ jobId: id, type: "released", data: null, at: now }]);
    });
  }

  private async lockedJob(tx: Queryable, id: string): Promise<Job | undefined> {
    const row = (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE id = $1 FOR UPDATE`, [id])).rows[0];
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
      const rows = (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE terminated_by = $1 AND state = 'cancelled' ORDER BY id FOR UPDATE`, [parentId])).rows;
      for (const child of rows.map(toJob)) {
        // Its unique key was taken while it was cancelled: it stays cancelled, and so do the
        // jobs cancelled because of it. (A key taken after this check fails the update on the
        // unique index; retryJob then runs again and this check sees the holder.)
        if (child.uniqueKey !== null) await this.lockKey(tx, child.queue, child.uniqueKey);
        if (child.uniqueKey !== null && (await this.holderOfKey(tx, child.queue, child.uniqueKey))) continue;
        const row = (
          await tx.query(
            `UPDATE ${this.t.jobs} SET state = 'blocked', updated_at = $1, finished_at = NULL, terminated_by = NULL, last_error = NULL, attempts = 0
              WHERE id = $2 AND state = 'cancelled' RETURNING *`,
            [now, child.id],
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
             LEFT JOIN ${this.t.jobs} p ON p.id = d.parent_id WHERE d.child_id = $1 ORDER BY d.parent_id`,
          [childId],
        )
      ).rows.map(toParentState);
    }
    const edges = (await tx.query<{ parent_id: string; on_failure: FailurePolicy }>(`SELECT parent_id, on_failure FROM ${this.t.deps} WHERE child_id = $1 ORDER BY parent_id`, [childId]))
      .rows;
    if (edges.length === 0) return [];
    const states = new Map(
      (
        await tx.query<{ id: string; state: JobState; last_error: string | null }>(
          `SELECT id, state, last_error FROM ${this.t.jobs} WHERE id = ANY($1::text[]) ORDER BY id FOR SHARE`,
          [edges.map((e) => e.parent_id)],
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
    const locked = (await tx.query<{ state: JobState; run_at: number; updated_at: number }>(`SELECT state, run_at, updated_at FROM ${this.t.jobs} WHERE id = $1 FOR UPDATE`, [childId]))
      .rows[0];
    if (locked?.state !== "blocked") return undefined;
    const decision = decideChild(await this.parentRows(tx, childId));
    if (decision.action === "stay") return undefined;
    if (decision.action === "cancel") {
      const row = (
        await tx.query(
          `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, terminated_by = $2, last_error = $3
            WHERE id = $4 RETURNING *`,
          [now, decision.dependency.id, decision.error, childId],
        )
      ).rows[0]!;
      await this.insertEvent(tx, childId, "cancelled", decision.event, now);
      return { job: toJob(row), from: "blocked", cause: decision.dependency.id };
    }
    // Nothing updates a blocked job, so updated_at is when it became blocked.
    const blockedSince = locked.updated_at;
    const release = decideRelease(locked.run_at, blockedSince, now);
    const row = (await tx.query(`UPDATE ${this.t.jobs} SET state = $1, run_at = $2, updated_at = $3 WHERE id = $4 RETURNING *`, [release.state, release.runAt, now, childId]))
      .rows[0]!;
    await this.insertEvent(tx, childId, "unblocked", { state: release.state }, now);
    return { job: toJob(row), from: "blocked", cause, blockedMs: Math.max(0, now - blockedSince) };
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
      const children = (await tx.query<{ child_id: string }>(`SELECT child_id FROM ${this.t.deps} WHERE parent_id = $1 ORDER BY child_id`, [parent])).rows;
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
    // A job's flow is set when it is inserted and never changes: the rows in hand have it.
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
    await tx.query("SELECT pg_advisory_xact_lock(hashtext('conveyor:flow'), hashtext($1 || '.' || $2))", [this.schema, flowId]);
  }

  /** flow.failed as soon as a job is dead or cancelled, flow.completed once all completed (decideFlowVerdict). */
  private async decideFlowOutcome(tx: Queryable, flowId: string, now: number): Promise<FlowOutcome | undefined> {
    if ((await tx.query(`SELECT 1 FROM ${this.t.flowEvents} WHERE flow_id = $1`, [flowId])).rows.length > 0) return undefined;
    const r = (
      await tx.query<{ dead_id: string | null; cancelled_id: string | null; not_completed: number }>(
        `SELECT min(CASE WHEN state = 'dead' THEN id END) AS dead_id,
                min(CASE WHEN state = 'cancelled' THEN id END) AS cancelled_id,
                count(*) FILTER (WHERE state <> 'completed') AS not_completed
           FROM ${this.t.jobs} WHERE flow_id = $1`,
        [flowId],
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
      `INSERT INTO ${this.t.flowEvents} (flow_id, event, reason, job_id, at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (flow_id) DO NOTHING`,
      [flowId, event, reason, jobId, now],
    );
    return res.rowCount === 0 ? undefined : { flowId, event, reason, jobId, at: now, dispatchedAt: null };
  }

  async reconcileBlocked(now: number, limit: number): Promise<ReconcileResult> {
    return this.db.transaction(async (tx) => {
      const rows = (
        await tx.query<{ id: string }>(
          `SELECT j.id FROM ${this.t.jobs} j WHERE j.state = 'blocked' AND (
             NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id
                          WHERE d.child_id = j.id AND p.state IN (${UNFINISHED_SQL}))
             OR EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id
                         WHERE d.child_id = j.id AND d.on_failure = 'fail' AND p.state IN ('dead', 'cancelled'))
             OR EXISTS (SELECT 1 FROM ${this.t.deps} d
                         WHERE d.child_id = j.id AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} p WHERE p.id = d.parent_id)))
           ORDER BY j.id LIMIT $1`,
          [limit],
        )
      ).rows;
      const out: JobTransition[] = [];
      for (const r of rows) {
        // Locked and checked again by settleChild: the sweep's read above is only a candidate list.
        const t = await this.settleChild(tx, r.id, now, null);
        if (!t) continue; // already settled by an earlier job's cascade in this batch, or by someone else
        out.push(t);
        if (t.job.state === "cancelled") out.push(...(await this.settleDependents(tx, t.job.id, now)));
      }
      await this.wake(tx, await this.queuesToWake(tx, out.map((t) => t.job)));
      const flowOutcomes = await this.recordFlowOutcomes(tx, out.map((t) => t.job), now);
      return { jobs: out, flowOutcomes, events: await this.recordEvents(tx, { kind: "reconcile", jobs: out, flowOutcomes, at: now }) };
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Maintenance

  async findExpiredLeases(now: number, limit: number): Promise<Job[]> {
    const rows = (
      await this.db.query(`SELECT * FROM ${this.t.jobs} WHERE state = 'active' AND lease_expires_at < $1 ORDER BY lease_expires_at, id LIMIT $2`, [now, limit])
    ).rows;
    return rows.map(toJob);
  }

  /**
   * The rows are picked in a CTE: a locking CTE runs once. (As `id IN (subquery ... LIMIT n FOR
   * UPDATE)`, the planner may rescan the subquery for every row, and each rescan skips the rows
   * already updated and finds new ones, so every delayed job is promoted whatever the limit.)
   * The condition is repeated outside it: a row that another transaction changed since it was
   * picked (promoted and claimed, say) is re-checked against its latest version, and left alone.
   * Rows another promoter holds are skipped, not waited for.
   */
  async promoteDelayed(now: number, limit: number): Promise<PromoteResult> {
    return this.db.transaction(async (tx) => {
      const jobs = (
        await tx.query(
          `WITH picked AS (
             SELECT id FROM ${this.t.jobs} WHERE state = 'delayed' AND run_at <= $1 ORDER BY run_at, id LIMIT $2 FOR UPDATE SKIP LOCKED)
           UPDATE ${this.t.jobs} j SET state = 'waiting', updated_at = $1
             FROM picked WHERE j.id = picked.id AND j.state = 'delayed' AND j.run_at <= $1
           RETURNING j.*`,
          [now, limit],
        )
      ).rows
        .map(toJob)
        .sort((a, b) => a.runAt - b.runAt || (a.id < b.id ? -1 : 1));
      // A notification per queue that got jobs, delivered when this commits.
      await this.wake(tx, jobs.map((j) => j.queue));
      return { jobs, events: await this.recordEvents(tx, { kind: "promote", jobs, at: now }) };
    });
  }

  /**
   * Retention: completed and cancelled jobs finished before `ts`, except those with an unfinished
   * dependent. The candidates are locked first, then deleted by a second statement that checks
   * for dependents again: it sees a dependent whose insert committed while this waited for the lock
   * (one statement would check against what it saw when it started, and delete the job anyway).
   */
  async deleteFinishedBefore(ts: number, limit: number): Promise<number> {
    const noUnfinishedDependent = `NOT EXISTS (SELECT 1 FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id
                                                WHERE d.parent_id = j.id AND c.state IN (${UNFINISHED_SQL}))`;
    return this.db.transaction(async (tx) => {
      const ids = (
        await tx.query<{ id: string }>(
          `SELECT j.id FROM ${this.t.jobs} j
            WHERE j.state IN ('completed', 'cancelled') AND j.finished_at < $1 AND ${noUnfinishedDependent}
            ORDER BY j.finished_at, j.id LIMIT $2 FOR UPDATE OF j SKIP LOCKED`,
          [ts, limit],
        )
      ).rows.map((r) => r.id);
      const deleted = ids.length === 0 ? 0 : (await tx.query(`DELETE FROM ${this.t.jobs} j WHERE j.id = ANY($1::text[]) AND ${noUnfinishedDependent}`, [ids])).rowCount;
      // A verdict goes once its flow has no jobs left (see SqliteStore).
      await tx.query(
        `DELETE FROM ${this.t.flowEvents} f WHERE f.at < $1 AND NOT EXISTS (SELECT 1 FROM ${this.t.jobs} j WHERE j.flow_id = f.flow_id)`,
        [ts],
      );
      return deleted;
    });
  }

  // ---------------------------------------------------------------------------------------------
  // Job history

  async appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void> {
    await this.insertEvent(this.db, jobId, type, data, at);
  }

  private async insertEvent(q: Queryable, jobId: string, type: string, data: Json | null, at: number): Promise<void> {
    await q.query(`INSERT INTO ${this.t.events} (job_id, type, data, at) VALUES ($1, $2, $3, $4)`, [
      jobId,
      type,
      data === null ? null : JSON.stringify(data),
      at,
    ]);
  }

  async listJobEvents(jobId: string): Promise<JobEvent[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.events} WHERE job_id = $1 ORDER BY id`, [jobId])).rows.map(toJobEvent);
  }

  // ---------------------------------------------------------------------------------------------
  // Queues

  async getQueue(name: string): Promise<QueueSettings | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.queues} WHERE name = $1`, [name])).rows[0];
    return row ? toQueue(row) : undefined;
  }

  /**
   * One transaction. The queue's advisory lock is taken exclusively first: updates of the queue
   * take turns, and the update waits for claims in flight on it, so once a pause has returned no
   * claim that saw the queue running can still commit. Then the row is read FOR UPDATE (in a new
   * statement, so it sees the update before), merged and checked, and only the patched columns
   * are written. queue.paused / queue.resumed are decided from that locked row (KB-28).
   */
  async updateQueue(name: string, patch: QueuePatch, now: number): Promise<QueueUpdate> {
    return this.db.transaction(async (tx) => {
      await this.lockQueue(tx, name, true);
      const row = (await tx.query(`SELECT * FROM ${this.t.queues} WHERE name = $1 FOR UPDATE`, [name])).rows[0];
      const before = row ? toQueue(row) : undefined;
      const after = mergeQueueSettings(before ?? defaultQueue(name, now), patch, now);
      if (!before) {
        // No row yet: nothing else inserts one while this holds the queue's lock.
        await tx.query(
          `INSERT INTO ${this.t.queues} (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
          [name, after.paused, after.concurrency, after.rateLimitMax, after.rateLimitIntervalMs, after.defaultMaxAttempts, after.createdAt, after.updatedAt],
        );
      } else {
        const keys = patchedKeys(patch);
        const values: unknown[] = keys.map((k) => after[k]);
        const sets = [...keys.map((k, i) => `${QUEUE_COLUMNS[k]} = $${i + 1}`), `updated_at = $${keys.length + 1}`];
        await tx.query(`UPDATE ${this.t.queues} SET ${sets.join(", ")} WHERE name = $${keys.length + 2}`, [...values, now, name]);
      }
      // Resumed, or given a higher limit: its waiting jobs may be claimable now.
      if (!after.paused) await this.wake(tx, [name]);
      return { before, after, events: await this.recordEvents(tx, { kind: "queue-update", before, after, patch, at: now }) };
    });
  }

  async listQueues(): Promise<QueueSettings[]> {
    // Including queues that only exist through their jobs, with the default settings.
    const rows = (
      await this.db.query(
        `SELECT name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at
           FROM ${this.t.queues}
         UNION ALL
         SELECT j.queue, false, 0, 0, 0, 3, min(j.created_at), min(j.created_at)
           FROM ${this.t.jobs} j WHERE NOT EXISTS (SELECT 1 FROM ${this.t.queues} q WHERE q.name = j.queue)
          GROUP BY j.queue
         ORDER BY name`,
      )
    ).rows;
    return rows.map(toQueue);
  }

  // ---------------------------------------------------------------------------------------------
  // Webhooks

  /** One statement: the webhook and its event consumer, after the last position given. */
  async insertWebhook(w: Webhook): Promise<void> {
    await this.db.query(
      `WITH hook AS (
         INSERT INTO ${this.t.webhooks} (id, url, secret, events, queues, enabled, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id)
       INSERT INTO ${this.t.consumers} (name, position, updated_at) SELECT $8, ${this.lastPositionSql}, $7 FROM hook
       ON CONFLICT (name) DO NOTHING`,
      [w.id, w.url, w.secret, JSON.stringify(w.events), JSON.stringify(w.queues), w.enabled, w.createdAt, webhookConsumer(w.id)],
    );
  }

  async listWebhooks(): Promise<Webhook[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.webhooks} ORDER BY created_at, id`)).rows.map(toWebhook);
  }

  async getWebhook(id: string): Promise<Webhook | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.webhooks} WHERE id = $1`, [id])).rows[0];
    return row ? toWebhook(row) : undefined;
  }

  async deleteWebhook(id: string): Promise<boolean> {
    return (
      await this.db.query(`WITH consumer AS (DELETE FROM ${this.t.consumers} WHERE name = $2) DELETE FROM ${this.t.webhooks} WHERE id = $1`, [id, webhookConsumer(id)])
    ).rowCount > 0;
  }

  async getDelivery(webhookId: string, deliveryId: string): Promise<WebhookDelivery | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.deliveries} WHERE webhook_id = $1 AND id = $2`, [webhookId, deliveryId])).rows[0];
    return row ? toDelivery(row) : undefined;
  }

  /**
   * The due deliveries are picked FOR UPDATE SKIP LOCKED in a CTE (once), and the UPDATE repeats
   * the lease condition: a delivery another claim is taking is skipped, not waited for, and one
   * that another claim leased meanwhile is left alone. The ordering check reads pending rows in the
   * statement's snapshot: an earlier delivery being sent is still pending, so the later one waits.
   */
  async claimDeliveries(p: ClaimDeliveriesParams): Promise<WebhookDelivery[]> {
    await this.db.query(
      `UPDATE ${this.t.deliveries} SET status = 'dead', next_attempt_at = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1,
              last_error = COALESCE(last_error, 'the sender of the last attempt lost its lease')
        WHERE status = 'pending' AND attempts >= $2 AND lease_expires_at IS NOT NULL AND lease_expires_at < $1`,
      [p.now, p.maxAttempts],
    );
    const free = "(d.lease_expires_at IS NULL OR d.lease_expires_at < $1)";
    const rows = (
      await this.db.query(
        `WITH picked AS (
           SELECT d.id FROM ${this.t.deliveries} d JOIN ${this.t.webhooks} w ON w.id = d.webhook_id AND w.enabled
            WHERE d.status = 'pending' AND COALESCE(d.next_attempt_at, 0) <= $1 AND ${free} AND d.attempts < $2
              AND (d.order_key IS NULL OR NOT EXISTS (
                SELECT 1 FROM ${this.t.deliveries} e
                 WHERE e.webhook_id = d.webhook_id AND e.order_key = d.order_key AND e.seq < d.seq AND e.status = 'pending'))
            ORDER BY COALESCE(d.next_attempt_at, 0), d.seq NULLS FIRST, d.id
            LIMIT $3
            FOR UPDATE OF d SKIP LOCKED)
         UPDATE ${this.t.deliveries} d SET lease_token = $4, lease_expires_at = $5, attempts = d.attempts + 1, updated_at = $1
           FROM picked WHERE d.id = picked.id AND d.status = 'pending' AND ${free}
         RETURNING d.*`,
        [p.now, p.maxAttempts, p.limit, p.leaseToken, p.now + p.leaseMs],
      )
    ).rows.map(toDelivery);
    return rows.sort((a, b) => (a.nextAttemptAt ?? 0) - (b.nextAttemptAt ?? 0) || (a.seq ?? 0) - (b.seq ?? 0) || (a.id < b.id ? -1 : 1));
  }

  async finishDelivery(d: WebhookDelivery, leaseToken: string, metrics?: MetricIncrements): Promise<boolean> {
    const update = `UPDATE ${this.t.deliveries} SET status = $1, last_status_code = $2, last_error = $3, next_attempt_at = $4, updated_at = $5,
              lease_token = NULL, lease_expires_at = NULL
        WHERE id = $6 AND lease_token = $7 AND status = 'pending'`;
    const params = [d.status, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.updatedAt, d.id, leaseToken];
    if (!metrics || metrics.samples.length === 0) return (await this.db.query(update, params)).rowCount > 0;
    return this.db.transaction(async (tx) => {
      const done = (await tx.query(update, params)).rowCount > 0;
      if (done) await this.addMetricSamples(tx, metrics);
      return done;
    });
  }

  /**
   * Add increments to metric_samples, capping the queue labels against those stored (capQueues).
   * The queues are read in the transaction; two transactions adding new queues at once may take
   * the count a little past the cap.
   */
  private async addMetricSamples(tx: Queryable, m: MetricIncrements): Promise<void> {
    if (m.samples.length === 0) return;
    const known = (await tx.query<{ queue: string }>(`SELECT DISTINCT queue FROM ${this.t.metrics}`)).rows.map((r) => r.queue);
    // In key order, so two transactions adding to the same rows lock them in the same order.
    const key = (x: MetricSample) => [x.name, x.queue, x.labels, x.le].join("\u0000");
    const xs = capQueues(m.samples, known, m.maxQueues).sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));
    await tx.query(
      `INSERT INTO ${this.t.metrics} (name, queue, labels, le, value)
       SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::float8[])
       ON CONFLICT (name, queue, labels, le) DO UPDATE SET value = ${this.t.metrics}.value + excluded.value`,
      [xs.map((x) => x.name), xs.map((x) => x.queue), xs.map((x) => x.labels), xs.map((x) => x.le), xs.map((x) => x.value)],
    );
  }

  async listMetricSamples(): Promise<MetricSample[]> {
    return (
      await this.db.query<{ name: string; queue: string; labels: string; le: string; value: number }>(
        `SELECT name, queue, labels, le, value FROM ${this.t.metrics} ORDER BY name, queue, labels, le`,
      )
    ).rows.map((r) => ({ ...r, value: Number(r.value) }));
  }

  async countDeliveries(): Promise<Record<string, number>> {
    const rows = (await this.db.query<{ status: string; n: number }>(`SELECT status, count(*) AS n FROM ${this.t.deliveries} GROUP BY status`)).rows;
    return Object.fromEntries(rows.map((r) => [r.status, Number(r.n)]));
  }

  async lastEventPosition(): Promise<number> {
    return Number((await this.db.query<{ p: number }>(`SELECT ${this.lastPositionSql} AS p`)).rows[0]!.p);
  }

  async insertDelivery(d: WebhookDelivery): Promise<void> {
    await this.insertDeliveryRow(this.db, d);
  }

  private async insertDeliveryRow(q: Queryable, d: WebhookDelivery): Promise<void> {
    await q.query(
      `INSERT INTO ${this.t.deliveries} (id, webhook_id, event, body, status, attempts, last_status_code, last_error, next_attempt_at, created_at, updated_at,
         event_uid, order_key, seq, traceparent)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
      [d.id, d.webhookId, d.event, d.body, d.status, d.attempts, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.createdAt, d.updatedAt, d.eventUid ?? null, d.orderKey ?? null, d.seq ?? null, d.traceparent ?? null],
    );
  }

  async updateDelivery(d: WebhookDelivery): Promise<void> {
    await this.db.query(
      `UPDATE ${this.t.deliveries} SET status = $1, attempts = $2, last_status_code = $3, last_error = $4, next_attempt_at = $5, updated_at = $6 WHERE id = $7`,
      [d.status, d.attempts, d.lastStatusCode, d.lastError, d.nextAttemptAt, d.updatedAt, d.id],
    );
  }

  async listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.deliveries} WHERE webhook_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2`, [webhookId, limit])).rows.map(
      toDelivery,
    );
  }

  async findPendingDeliveries(limit: number): Promise<WebhookDelivery[]> {
    // NULLS FIRST: SQLite's order, where NULL sorts before any number.
    return (
      await this.db.query(`SELECT * FROM ${this.t.deliveries} WHERE status = 'pending' ORDER BY next_attempt_at NULLS FIRST, created_at, id LIMIT $1`, [limit])
    ).rows.map(toDelivery);
  }

  // ---------------------------------------------------------------------------------------------
  // API tokens

  async insertToken(t: ApiToken): Promise<void> {
    await this.db.query(`INSERT INTO ${this.t.tokens} (id, name, hash, scopes, created_at, last_used_at, revoked_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
      t.id,
      t.name,
      t.hash,
      JSON.stringify(t.scopes),
      t.createdAt,
      t.lastUsedAt,
      t.revokedAt,
    ]);
  }

  async findTokenByHash(hash: string): Promise<ApiToken | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.tokens} WHERE hash = $1`, [hash])).rows[0];
    return row ? toToken(row) : undefined;
  }

  async listTokens(): Promise<ApiToken[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.tokens} ORDER BY created_at, id`)).rows.map(toToken);
  }

  async revokeToken(id: string, now: number): Promise<boolean> {
    return (await this.db.query(`UPDATE ${this.t.tokens} SET revoked_at = $1 WHERE id = $2 AND revoked_at IS NULL`, [now, id])).rowCount > 0;
  }

  async touchToken(id: string, now: number): Promise<void> {
    await this.db.query(`UPDATE ${this.t.tokens} SET last_used_at = $1 WHERE id = $2`, [now, id]);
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
      const jobs = (await tx.query(`SELECT * FROM ${this.t.jobs} WHERE flow_id = $1 ORDER BY id FOR UPDATE`, [flowId])).rows.map(toJob);
      if (jobs.length === 0) return undefined;
      const cancelled: JobTransition[] = [];
      for (const job of jobs.filter((j) => UNFINISHED_STATES.includes(j.state))) {
        const row = (
          await tx.query(
            `UPDATE ${this.t.jobs} SET state = 'cancelled', finished_at = $1, updated_at = $1, lease_token = NULL, lease_expires_at = NULL
              WHERE id = $2 RETURNING *`,
            [now, job.id],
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
    return (await this.db.query(`SELECT * FROM ${this.t.jobs} WHERE flow_id = $1 ORDER BY id`, [flowId])).rows.map(toJob);
  }

  async listFlowDependencies(flowId: string): Promise<DependencyEdge[]> {
    const rows = (
      await this.db.query<{ child_id: string; parent_id: string; on_failure: FailurePolicy }>(
        `SELECT d.child_id, d.parent_id, d.on_failure FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id
          WHERE c.flow_id = $1 ORDER BY d.child_id, d.parent_id`,
        [flowId],
      )
    ).rows;
    return rows.map((r) => ({ childId: r.child_id, parentId: r.parent_id, onFailure: r.on_failure }));
  }

  async getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.flowEvents} WHERE flow_id = $1`, [flowId])).rows[0];
    return row ? toFlowOutcome(row) : undefined;
  }

  // ---------------------------------------------------------------------------------------------
  // Dependencies (reads)

  async listDependencies(jobId: string): Promise<Dependency[]> {
    const rows = (
      await this.db.query<{ parent_id: string; on_failure: FailurePolicy }>(`SELECT parent_id, on_failure FROM ${this.t.deps} WHERE child_id = $1 ORDER BY parent_id`, [jobId])
    ).rows;
    return rows.map((r) => ({ jobId: r.parent_id, onFailure: r.on_failure }));
  }

  async listDependencyJobs(jobId: string, opts: { after?: string; limit?: number; visibleOnly?: boolean } = {}): Promise<LinkedJob[]> {
    const rows = (
      await this.db.query(
        `SELECT d.on_failure AS edge_on_failure, p.* FROM ${this.t.deps} d JOIN ${this.t.jobs} p ON p.id = d.parent_id
          WHERE d.child_id = $1 AND ($2::text IS NULL OR d.parent_id > $2)
            AND (NOT $3 OR d.on_failure <> 'ignore' OR p.state NOT IN ('dead', 'cancelled'))
          ORDER BY d.parent_id LIMIT $4`,
        [jobId, opts.after ?? null, opts.visibleOnly ?? false, opts.limit ?? null],
      )
    ).rows;
    return rows.map((r) => ({ onFailure: r.edge_on_failure as FailurePolicy, job: toJob(r) }));
  }

  async listDependentJobs(jobId: string, page: { cursor?: string; limit?: number }): Promise<Page<LinkedJob>> {
    const limit = Math.min(Math.max(page.limit ?? 50, 1), MAX_PAGE);
    const rows = (
      await this.db.query(
        `SELECT d.on_failure AS edge_on_failure, c.* FROM ${this.t.deps} d JOIN ${this.t.jobs} c ON c.id = d.child_id
          WHERE d.parent_id = $1 AND ($2::text IS NULL OR d.child_id < $2)
          ORDER BY d.child_id DESC LIMIT $3`,
        [jobId, page.cursor ?? null, limit + 1],
      )
    ).rows;
    const items = rows.slice(0, limit).map((r) => ({ onFailure: r.edge_on_failure as FailurePolicy, job: toJob(r) }));
    return { items, nextCursor: rows.length > limit ? items[items.length - 1]!.job.id : null };
  }

  // ---------------------------------------------------------------------------------------------
  // Schedules

  async insertSchedule(s: Schedule): Promise<void> {
    await this.db.query(
      `INSERT INTO ${this.t.schedules} (id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
      [s.id, s.name, s.queue, s.jobName, JSON.stringify(s.payload ?? null), s.cron, s.timezone, s.enabled, s.overlap, s.nextRunAt, s.lastRunAt, s.lastJobId, s.createdAt, s.updatedAt],
    );
  }

  /** Only the given columns, in one UPDATE, so an edit and a tick never undo each other. */
  async updateSchedule(id: string, patch: SchedulePatch): Promise<boolean> {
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
    params.push(id);
    return (await this.db.query(`UPDATE ${this.t.schedules} SET ${sets.join(", ")} WHERE id = $${params.length}`, params)).rowCount > 0;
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
      const row = (
        await tx.query<{ overlap: string }>(
          `SELECT overlap FROM ${this.t.schedules} WHERE id = $1 AND enabled AND next_run_at = $2 AND cron = $3 AND timezone = $4 FOR UPDATE`,
          [p.scheduleId, p.slot, p.cron, p.timezone],
        )
      ).rows[0];
      if (!row) return { outcome: "stale", events: [] };
      const skip =
        row.overlap === "skip" &&
        (await tx.query(`SELECT 1 FROM ${this.t.jobs} WHERE schedule_id = $1 AND state IN (${UNFINISHED_SQL}) LIMIT 1`, [p.scheduleId])).rows.length > 0;
      if (!skip) {
        await this.insertJobRow(tx, p.job);
        await this.insertEvent(tx, p.job.id, "enqueued", { state: p.job.state }, p.now);
        await this.wake(tx, await this.queuesToWake(tx, [p.job]));
      }
      // Only the timing columns: an edit made meanwhile to anything else is kept.
      await tx.query(
        `UPDATE ${this.t.schedules} SET last_run_at = $1, next_run_at = $2, updated_at = $3,
                last_job_id = CASE WHEN $4 THEN last_job_id ELSE $5 END
          WHERE id = $6`,
        [p.slot, p.nextRunAt, p.now, skip, p.job.id, p.scheduleId],
      );
      if (skip) return { outcome: "skipped", events: [] };
      return { outcome: "fired", events: await this.recordEvents(tx, { kind: "schedule-fire", scheduleId: p.scheduleId, job: p.job, at: p.now }) };
    });
  }

  async getSchedule(id: string): Promise<Schedule | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE id = $1`, [id])).rows[0];
    return row ? toSchedule(row) : undefined;
  }

  async getScheduleByName(name: string): Promise<Schedule | undefined> {
    const row = (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE name = $1`, [name])).rows[0];
    return row ? toSchedule(row) : undefined;
  }

  async listSchedules(): Promise<Schedule[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.schedules} ORDER BY name`)).rows.map(toSchedule);
  }

  async deleteSchedule(id: string): Promise<boolean> {
    return (await this.db.query(`DELETE FROM ${this.t.schedules} WHERE id = $1`, [id])).rowCount > 0;
  }

  async findDueSchedules(now: number, limit: number): Promise<Schedule[]> {
    return (await this.db.query(`SELECT * FROM ${this.t.schedules} WHERE enabled AND next_run_at <= $1 ORDER BY next_run_at, id LIMIT $2`, [now, limit])).rows.map(
      toSchedule,
    );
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
  return new PostgresStore({ db, schema, listen: options.listen });
}

/** Rows as returned; exported for tests. */
export type { Row };
