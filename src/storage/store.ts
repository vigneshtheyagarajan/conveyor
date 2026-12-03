import type {
  ApiToken,
  Dependency,
  DependencyEdge,
  Job,
  JobEvent,
  JobFilter,
  FlowOutcome,
  JobState,
  LinkedJob,
  Page,
  QueueCounts,
  QueueSettings,
  Schedule,
  Webhook,
  WebhookDelivery,
} from "../core/types.js";
import { JOB_STATES } from "../core/types.js";
import type { RecordedEvent } from "../core/events.js";
import type { MetricSample } from "../metrics/fold.js";
import type { MigrationStatus } from "./migrate.js";
import type { Json } from "../util/json.js";

export interface ClaimParams {
  queues: string[];
  workerId: string;
  leaseToken: string;
  leaseExpiresAt: number;
  now: number;
  /** Queues to leave out of this claim (e.g. out of rate-limit tokens in this process). */
  exclude?: string[];
}

/** Columns of a schedule to change; everything else is left as it is. */
export type SchedulePatch = Partial<Omit<Schedule, "id" | "createdAt">>;

export interface FireScheduleParams {
  scheduleId: string;
  /** The slot to fire, and the cron and timezone it came from, as read. */
  slot: number;
  cron: string;
  timezone: string;
  /** The slot after this one. */
  nextRunAt: number;
  now: number;
  /** The job to enqueue for the slot. */
  job: Job;
}

/**
 * fired: the job was enqueued and the schedule moved to the next slot.
 * skipped: overlap is "skip" and a run is unfinished, so nothing was enqueued; the schedule still
 *   moved to the next slot.
 * stale: nothing changed. The slot was fired already (by another process), or the schedule was
 *   disabled, retimed or deleted since it was read.
 */
export type FireOutcome = "fired" | "skipped" | "stale";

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
  jobs: Job[];
  dependencies: DependencyEdge[];
  events: NewJobEvent[];
}

/**
 * Every method that changes jobs or queues records its events (RecordedEvent) in the same
 * transaction as the change, and returns them in `events`, in the order they were recorded.
 * Callers publish exactly these on the EventBus once the call returned. A call that changed
 * nothing (refused, lost lease, rolled back) records none.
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

/** Options of insertJobs. */
export interface InsertOptions {
  /**
   * The jobs are a manual run of this schedule (Scheduler.trigger): record schedule.fired for
   * each inserted job of it, in the same transaction.
   */
  firedSchedule?: string;
}

/** The job a claim leased. */
export interface ClaimResult extends Recorded {
  job: Job;
}

/** The delayed jobs promoteDelayed made waiting. */
export interface PromoteResult extends Recorded {
  jobs: Job[];
}

export interface FireResult extends Recorded {
  outcome: FireOutcome;
}

/** The queue settings updateQueue can change. Only the given ones are written. */
export type QueuePatch = Partial<Pick<QueueSettings, "concurrency" | "rateLimitMax" | "rateLimitIntervalMs" | "defaultMaxAttempts" | "paused">>;

/** A queue's settings before and after updateQueue (before: undefined if it had none stored). */
export interface QueueUpdate extends Recorded {
  before: QueueSettings | undefined;
  after: QueueSettings;
}

/** An event as read back from the log. `data` is its JSON (eventRow in shared.ts). */
export interface StoredEvent {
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
export const SCHEMA_VERSION = 10;

/** A reader of the event log that keeps its place in the log (its cursor) in the database. */
export interface EventConsumer {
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
  /** Increments of the folded metrics (src/metrics/fold.ts). */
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
  /** Jobs may have become claimable in `queue` (a hint to look, never data). */
  onWake(queue: string): void;
  /** Hints may have been missed (the connection was lost and is back): look once, everywhere. */
  onReconnect?(): void;
}

export interface QueueWatch {
  close(): Promise<void>;
}

// Persistence contract
export interface Store {
  /**
   * True where positions are given when events are inserted (SQLite's single writer); false
   * where sequenceEvents must give them after commit (PostgreSQL), so a sequencer has to run.
   */
  readonly positionsOnInsert: boolean;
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

  // jobs
  /**
   * Insert one job as it is, recording job.enqueued. The database refuses a second unfinished job
   * with the same queue and unique key.
   */
  insertJob(job: Job): Promise<RecordedEvent[]>;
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
  insertJobs(jobs: Job[], events: NewJobEvent[], dependencies?: DependencyEdge[], options?: InsertOptions): Promise<InsertResult>;
  /**
   * Insert a flow in one transaction, like insertJobs, after checking that it is one: every
   * job belongs to it, keys are unique, and `jobs` is in dependency order (each edge between
   * flow jobs points to an earlier job), which also rules out cycles. Nothing is stored if any
   * check fails. Returns the jobs released at once (their dependencies had all completed).
   */
  insertFlow(flow: NewFlow): Promise<InsertFlowResult>;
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
   * Lease the next job for a worker, atomically: picks the best waiting, due job in `queues`
   * (highest priority, then earliest run_at, then id), skipping paused queues and queues at
   * their concurrency limit, activates it, counts the attempt and records a "claimed" event.
   * Safe against concurrent claims from any number of connections and processes: a job is
   * leased to one worker at a time and a queue never exceeds its concurrency limit.
   */
  claimNext(params: ClaimParams): Promise<ClaimResult | undefined>;

  // The lease calls below only change a job that is active *and* holds `leaseToken`. They return
  // false, changing nothing, when the lease is no longer held (expired and requeued, cancelled,
  // finished, or claimed again by another worker).
  extendLease(id: string, leaseToken: string, leaseExpiresAt: number, now: number): Promise<boolean>;
  updateProgress(id: string, leaseToken: string, progress: number, now: number): Promise<boolean>;

  // Transitions. Each one checks the state it expects (and, for a leased job, the lease token),
  // then writes the change, its history entry and the effect on dependents in one transaction.
  // It returns undefined, and changes nothing, if the job isn't in that state, doesn't hold that
  // lease, or doesn't exist. Implementations must make the dependent check atomic with the
  // change: two parents finishing at once, in different processes, must not both decide the
  // other is unfinished.

  /** active (holding `leaseToken`) -> completed. Unblocks dependents whose parents have all settled. */
  completeJob(id: string, leaseToken: string, result: Json | null, now: number): Promise<TransitionResult | undefined>;
  /** active (holding `leaseToken`) -> delayed until `runAt`, for another attempt. */
  scheduleRetry(id: string, leaseToken: string, error: string, runAt: number, now: number): Promise<TransitionResult | undefined>;
  /**
   * active (holding `leaseToken`) -> dead, and the dependents' failure policies applied. Every
   * path that ends a job as dead goes through the store's dead transition (the reaper too, in
   * expireLease), so propagation can't be skipped.
   */
  markDead(id: string, leaseToken: string, error: string, now: number): Promise<TransitionResult | undefined>;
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
   * dead | cancelled -> waiting (or blocked, for a job with dependencies), attempts reset.
   * Dependents cancelled because of this job come back as blocked, transitively. Throws a
   * ConflictError if one of the job's own `fail` dependencies is still dead or cancelled, or if
   * another unfinished job holds the job's queue and unique key. Undefined if the job doesn't
   * exist or is not dead or cancelled.
   */
  retryJob(id: string, now: number): Promise<TransitionResult | undefined>;
  /** active (holding `leaseToken`) -> waiting without counting the claim: attempts goes down by one (not below 0). */
  releaseLease(id: string, leaseToken: string, now: number): Promise<TransitionResult | undefined>;
  /**
   * Safety net: settle up to `limit` blocked jobs whose parents no longer keep them blocked.
   * The transitions above already do this, so in normal operation it finds nothing.
   */
  reconcileBlocked(now: number, limit: number): Promise<ReconcileResult>;

  // Flow verdicts. Every transition that finishes a flow job (or cancels a flow) records the
  // flow's verdict, if it decides one, in its own transaction. The primary key on the flow id
  // makes a second verdict impossible, however many processes race. The verdict is also an event
  // in the event log, and delivered to webhooks from there.

  getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined>;

  findExpiredLeases(now: number, limit: number): Promise<Job[]>;
  /** Make up to `limit` delayed jobs whose run time has come waiting (job.promoted for each). */
  promoteDelayed(now: number, limit: number): Promise<PromoteResult>;
  /**
   * Deletes completed and cancelled jobs finished before `ts`, except those with a dependent that
   * is unfinished. Dead jobs are kept.
   */
  deleteFinishedBefore(ts: number, limit: number): Promise<number>;

  // job events
  appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void>;
  listJobEvents(jobId: string): Promise<JobEvent[]>;

  // event log
  /**
   * Give unsequenced events their positions, up to `limit`, in the order they committed; returns
   * how many. PostgreSQL only: SQLite's single writer assigns positions on insert (returns 0).
   * Positions never go back and are never reused, so a reader that has seen position p has seen
   * every event before it.
   */
  sequenceEvents(limit: number): Promise<number>;
  /**
   * Sequenced events with a position after `after` (default 0), by position, at most `limit`: a
   * plain read from an explicit position (for a stream), which moves no cursor.
   */
  listEvents(opts?: { after?: number; limit?: number }): Promise<StoredEvent[]>;
  /**
   * Create a consumer's cursor unless it exists (an existing one is returned as it is). A new
   * one starts before the oldest event still in the log (`start`) or after the last one given
   * (`end`). From then on, events it has not processed are never deleted by pruneEvents.
   */
  registerConsumer(name: string, from: "start" | "end", now: number): Promise<EventConsumer>;
  listConsumers(): Promise<EventConsumer[]>;
  /** Remove a consumer's cursor: its events are no longer kept for it. False if there was none. */
  deleteConsumer(name: string): Promise<boolean>;
  /**
   * Hand the next events after the consumer's cursor (up to `limit`, by position) to `handle`,
   * store what it returns and move the cursor past them, in one transaction: a range of the log is
   * processed once, however many processes consume under the same name. The cursor row is locked
   * (PostgreSQL: FOR UPDATE SKIP LOCKED, so another process finds it `busy`; SQLite: BEGIN
   * IMMEDIATE, so it waits its turn and then gets the next range). `handle` must be synchronous
   * and have no effects outside what it returns: if it throws, nothing is stored and the cursor
   * stays. Throws a NotFoundError for a consumer that was never registered.
   */
  consumeEvents(name: string, limit: number, handle: (events: StoredEvent[]) => ConsumerWrites | void, now: number): Promise<ConsumeResult>;
  /** Counts for gauges and warnings (see EventLogStats). */
  eventLogStats(): Promise<EventLogStats>;
  /**
   * Retention for the event log. Deletes, oldest first and up to `limit` rows, events that are
   * both processed (at or below every consumer's cursor; with no consumer registered, any
   * sequenced event) and written before `before`. Then, if more than `maxRows` rows are left
   * (0: no cap), deletes processed events oldest first regardless of age until the cap is met.
   * Never deletes an unprocessed or unsequenced event. Positions are never reused: PostgreSQL's
   * counter (event_sequence) isn't touched; SQLite's trigger saves the newest position in it
   * before that row goes.
   */
  pruneEvents(before: number, limit: number, maxRows: number): Promise<PruneResult>;

  // queues
  getQueue(name: string): Promise<QueueSettings | undefined>;
  /**
   * Change a queue's settings in one transaction: read the current ones (the defaults if none are
   * stored) under a lock, apply `patch`, check the result (mergeQueueSettings in shared.ts, so
   * checks that compare settings see the current values), and write only the patched columns.
   * queue.paused or queue.resumed is recorded when `paused` is patched and changes. Throws a
   * ValidationError, changing nothing, for settings that don't make sense.
   */
  updateQueue(name: string, patch: QueuePatch, now: number): Promise<QueueUpdate>;
  listQueues(): Promise<QueueSettings[]>;

  // schedules
  insertSchedule(schedule: Schedule): Promise<void>;
  /** Change only the given columns. Returns false if there is no such schedule. */
  updateSchedule(id: string, patch: SchedulePatch): Promise<boolean>;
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
  deleteSchedule(id: string): Promise<boolean>;
  findDueSchedules(now: number, limit: number): Promise<Schedule[]>;

  // webhooks
  /**
   * Insert a webhook and, in the same transaction, its event consumer (webhookConsumer(id))
   * after the last position given: it is sent only events after its creation.
   */
  insertWebhook(webhook: Webhook): Promise<void>;
  listWebhooks(): Promise<Webhook[]>;
  getWebhook(id: string): Promise<Webhook | undefined>;
  /** Delete a webhook, its deliveries and its event consumer (its events are no longer kept for it). */
  deleteWebhook(id: string): Promise<boolean>;
  getDelivery(webhookId: string, deliveryId: string): Promise<WebhookDelivery | undefined>;
  /**
   * Lease up to `limit` deliveries that are due: pending, `nextAttemptAt` reached, not leased (or
   * their lease expired), of an enabled webhook, and not behind an earlier pending delivery of the
   * same webhook with the same orderKey (lower seq). Each gets `leaseToken`, a lease until
   * now + leaseMs, and one more attempt (counted now, so an attempt cut short by a crash counts).
   * Deliveries with no attempts left whose lease expired (their sender died on the last attempt)
   * go to dead. PostgreSQL: FOR UPDATE SKIP LOCKED; SQLite: one write transaction.
   */
  claimDeliveries(params: ClaimDeliveriesParams): Promise<WebhookDelivery[]>;
  /**
   * Record an attempt's outcome (status, code, error, next attempt) and end the lease, only if
   * the delivery still holds `leaseToken`: false, changing nothing, for a sender whose lease
   * expired and was taken over (fencing). `metrics` (the delivery's latency) are added in the same
   * transaction, only if the outcome was recorded.
   */
  finishDelivery(delivery: WebhookDelivery, leaseToken: string, metrics?: MetricIncrements): Promise<boolean>;
  /** The folded metrics' stored samples (metric_samples). */
  listMetricSamples(): Promise<MetricSample[]>;
  /** Deliveries by status, for metrics. */
  countDeliveries(): Promise<Record<string, number>>;
  /** The last position given in the event log (0 if none). */
  lastEventPosition(): Promise<number>;
  insertDelivery(delivery: WebhookDelivery): Promise<void>;
  /**
   * @deprecated Writes a delivery without checking its lease. Conveyor no longer uses it: a
   * delivery's outcome is recorded with finishDelivery (fenced by its lease token).
   */
  updateDelivery(delivery: WebhookDelivery): Promise<void>;
  listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]>;
  /**
   * @deprecated Deliveries still to be (re)tried, soonest `nextAttemptAt` first, ignoring leases
   * and the per-job order. Conveyor no longer uses it: senders take deliveries with
   * claimDeliveries.
   */
  findPendingDeliveries(limit: number): Promise<WebhookDelivery[]>;

  // tokens
  insertToken(token: ApiToken): Promise<void>;
  findTokenByHash(hash: string): Promise<ApiToken | undefined>;
  listTokens(): Promise<ApiToken[]>;
  revokeToken(id: string, now: number): Promise<boolean>;
  touchToken(id: string, now: number): Promise<void>;
}

export function emptyCounts(): QueueCounts {
  return Object.fromEntries(JOB_STATES.map((s) => [s, 0])) as QueueCounts;
}
