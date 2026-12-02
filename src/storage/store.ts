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

/** What cancelling a flow changed. */
export interface FlowCancellation {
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
export interface TransitionResult {
  job: Job;
  from: JobState;
  /** Dependents changed as a consequence, in the order they changed. */
  dependents: JobTransition[];
  /** Flow verdicts this transition recorded (at most one per flow, ever). */
  flowOutcomes: FlowOutcome[];
}

/** What the reconcile sweep changed. */
export interface ReconcileResult {
  jobs: JobTransition[];
  flowOutcomes: FlowOutcome[];
}

/** What insertJobs stored. */
export interface InsertResult {
  /**
   * For each job passed in, the job now holding its place: the job itself if it was inserted,
   * otherwise the unfinished job that holds its queue and unique key.
   */
  jobs: Job[];
  /** Jobs with dependencies that were settled in the insert's transaction (see insertJobs). */
  settled: JobTransition[];
}

/**
 * The schema version every backend's migrations end at. A version means the same logical schema
 * (tables, columns, constraints) in every backend, so a migration that changes it is added to each
 * backend's list in the same change, and this number goes up by one. `migrate()` returns it.
 */
export const SCHEMA_VERSION = 9;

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
  /** Insert one job as it is. The database refuses a second unfinished job with the same queue and unique key. */
  insertJob(job: Job): Promise<void>;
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
  insertJobs(jobs: Job[], events: NewJobEvent[], dependencies?: DependencyEdge[]): Promise<InsertResult>;
  /**
   * Insert a flow in one transaction, like insertJobs, after checking that it is one: every
   * job belongs to it, keys are unique, and `jobs` is in dependency order (each edge between
   * flow jobs points to an earlier job), which also rules out cycles. Nothing is stored if any
   * check fails. Returns the jobs released at once (their dependencies had all completed).
   */
  insertFlow(flow: NewFlow): Promise<JobTransition[]>;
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
  claimNext(params: ClaimParams): Promise<Job | undefined>;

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
  // makes a second verdict impossible, however many processes race.

  getFlowOutcome(flowId: string): Promise<FlowOutcome | undefined>;
  /** Verdicts no dispatcher has claimed yet, oldest first. */
  listPendingFlowOutcomes(limit: number): Promise<FlowOutcome[]>;
  /**
   * Claim a verdict for delivery and store its webhook deliveries, in one transaction. False,
   * storing nothing, if another dispatcher claimed it first.
   */
  claimFlowOutcome(flowId: string, now: number, deliveries: WebhookDelivery[]): Promise<boolean>;

  findExpiredLeases(now: number, limit: number): Promise<Job[]>;
  promoteDelayed(now: number, limit: number): Promise<number>;
  /**
   * Deletes completed and cancelled jobs finished before `ts`, except those with a dependent that
   * is unfinished. Dead jobs are kept.
   */
  deleteFinishedBefore(ts: number, limit: number): Promise<number>;

  // job events
  appendJobEvent(jobId: string, type: string, data: Json | null, at: number): Promise<void>;
  listJobEvents(jobId: string): Promise<JobEvent[]>;

  // queues
  getQueue(name: string): Promise<QueueSettings | undefined>;
  upsertQueue(settings: QueueSettings): Promise<void>;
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
  fireSchedule(params: FireScheduleParams): Promise<FireOutcome>;
  getSchedule(id: string): Promise<Schedule | undefined>;
  getScheduleByName(name: string): Promise<Schedule | undefined>;
  listSchedules(): Promise<Schedule[]>;
  deleteSchedule(id: string): Promise<boolean>;
  findDueSchedules(now: number, limit: number): Promise<Schedule[]>;

  // webhooks
  insertWebhook(webhook: Webhook): Promise<void>;
  listWebhooks(): Promise<Webhook[]>;
  getWebhook(id: string): Promise<Webhook | undefined>;
  deleteWebhook(id: string): Promise<boolean>;
  insertDelivery(delivery: WebhookDelivery): Promise<void>;
  updateDelivery(delivery: WebhookDelivery): Promise<void>;
  listDeliveries(webhookId: string, limit: number): Promise<WebhookDelivery[]>;
  /** Deliveries still to be (re)tried, across all webhooks, soonest `nextAttemptAt` first. */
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
