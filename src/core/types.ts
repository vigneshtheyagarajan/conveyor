import type { TenantId } from "./tenant.js";
import type { QueueHours } from "./hours.js";
import type { BackoffStrategy } from "../util/backoff.js";
import type { Json } from "../util/json.js";

/**
 * `blocked`: waiting for its dependencies to finish. Not claimable; it moves to `waiting` or
 * `delayed` once every dependency has settled, or to `cancelled` when one fails under the
 * `fail` policy.
 *
 * `expired`: its deadline (`expiresAt`) passed while it was waiting or delayed, so it was never
 * started again and never will be. Terminal, and a failure for its dependents (like dead and
 * cancelled).
 */
export type JobState = "blocked" | "delayed" | "waiting" | "active" | "completed" | "dead" | "cancelled" | "expired";

export const JOB_STATES: JobState[] = ["blocked", "delayed", "waiting", "active", "completed", "dead", "cancelled", "expired"];
export const TERMINAL_STATES: JobState[] = ["completed", "dead", "cancelled", "expired"];
/** States a job can still leave: everything that is not terminal. */
export const UNFINISHED_STATES: JobState[] = JOB_STATES.filter((s) => !TERMINAL_STATES.includes(s));

/**
 * What a dependent does when a dependency ends dead or cancelled instead of completed.
 * - `fail` (default): the dependent is cancelled without running.
 * - `ignore`: the dependency counts as settled; the dependent runs and doesn't see it.
 * - `continue`: the dependency counts as settled; the dependent runs and sees its state and error.
 */
export type FailurePolicy = "fail" | "ignore" | "continue";
export const FAILURE_POLICIES: FailurePolicy[] = ["fail", "ignore", "continue"];

/** One dependency of a job. */
export interface Dependency {
  /** The job that has to finish first. */
  jobId: string;
  onFailure: FailurePolicy;
}

/** A dependency as given to enqueue: a job id, or a job id with a policy. */
export type DependencyInput = string | { jobId: string; onFailure?: FailurePolicy };

/** One edge of the dependency graph: `childId` waits for `parentId`. */
export interface DependencyEdge {
  childId: string;
  parentId: string;
  onFailure: FailurePolicy;
}

/** A job at the other end of a dependency edge, with the edge's policy. */
export interface LinkedJob {
  onFailure: FailurePolicy;
  job: Job;
}

/**
 * A dependency of a flow job: the key of another job in the flow (a string or `{key}`), or
 * the id of a job that already exists (`{jobId}`).
 */
export type FlowDependencyInput = string | { key: string; onFailure?: FailurePolicy } | { jobId: string; onFailure?: FailurePolicy };

/**
 * One job of a flow. Flow jobs can't have a uniqueKey. They can have a deadline: one that expires
 * fails the flow with reason "cancelled", naming the expired job (the verdict table knows only
 * dead and cancelled).
 */
export interface FlowJobInput extends Omit<EnqueueRequest, "dependsOn" | "uniqueKey"> {
  /** Names the job within the flow, for other jobs' dependsOn. */
  key: string;
  dependsOn?: FlowDependencyInput[];
}

export interface FlowRequest {
  jobs: FlowJobInput[];
  /** W3C trace context for every job of the flow (a job's own traceparent wins). Invalid: ignored. */
  traceparent?: string;
  /** Policy for every dependency that doesn't name one. Default "fail". */
  onFailure?: FailurePolicy;
}

/**
 * Derived from the flow's jobs: `running` while any is unfinished; once all have finished,
 * `completed` if every one completed, `failed` if any is dead, otherwise `cancelled`.
 */
export type FlowStatus = "running" | "completed" | "failed" | "cancelled";

export type FlowEventName = "flow.completed" | "flow.failed";

/**
 * A flow's verdict: `flow.failed` as soon as one of its jobs is dead or cancelled (directly,
 * by its dependency, or by cancelFlow), `flow.completed` once every job has completed. Recorded
 * once, by whichever happens first; later changes (such as retries) don't record another.
 */
export interface FlowOutcome {
  tenantId: TenantId;
  flowId: string;
  event: FlowEventName;
  /** For flow.failed: whether a job died or was cancelled. Dead wins if both. */
  reason: "dead" | "cancelled" | null;
  /** For flow.failed: the job that died or was cancelled; null when cancelFlow cancelled the flow. */
  jobId: string | null;
  at: number;
  /** When a webhook dispatcher claimed it for delivery; null until then. */
  dispatchedAt: number | null;
}

export interface Flow {
  id: string;
  status: FlowStatus;
  /** The verdict, once there is one. */
  outcome: FlowOutcome | null;
  counts: Record<JobState, number>;
  /** In dependency order: every job comes after the flow jobs it depends on. */
  jobs: Job[];
  /** Every dependency of the flow's jobs, including ones on jobs outside the flow. */
  edges: DependencyEdge[];
}

export interface Job {
  /** The tenant the job belongs to; never changes. */
  tenantId: TenantId;
  id: string;
  queue: string;
  name: string;
  payload: Json;
  state: JobState;
  /** Higher runs first. */
  priority: number;
  /** Number of times the job has been claimed. */
  attempts: number;
  maxAttempts: number;
  backoff: BackoffStrategy | null;
  /** Hard limit for one attempt; 0 means no limit. */
  timeoutMs: number;
  /** Earliest time the job may run (ms since epoch). */
  runAt: number;
  /**
   * Deadline (ms since epoch): no attempt of the job starts at or after it. A job still waiting
   * or delayed then is never claimed, and the expiry sweep marks it `expired`. An attempt that
   * started before it runs to its end. Null: no deadline (none was given, or it is relative and
   * the job is blocked: see expireAfterMs).
   */
  expiresAt: number | null;
  /**
   * A relative deadline: the job must start within this many ms of becoming runnable. The store
   * sets expiresAt from it in the same transaction that makes the job runnable: when it is
   * inserted waiting (from then) or delayed (from its run time), when its last dependency settles
   * (from then, or its run time if later), and when it comes back for another attempt (a retry:
   * from when the retry is due; a released lease or a manual retry: from then). A blocked job has
   * no deadline, so one whose dependencies never finish never expires. Null: the deadline, if any,
   * is absolute (expiresAt as given) and never moves.
   */
  expireAfterMs: number | null;
  createdAt: number;
  updatedAt: number;
  startedAt: number | null;
  finishedAt: number | null;
  workerId: string | null;
  leaseToken: string | null;
  leaseExpiresAt: number | null;
  progress: number;
  result: Json | null;
  lastError: string | null;
  uniqueKey: string | null;
  /**
   * The concurrency group the job belongs to within its queue (one customer, one outside API),
   * or null for none. A group's limit (GroupLimit) caps how many of its jobs run at once; a job
   * without a key is in no group. Set at enqueue and never changed.
   */
  concurrencyKey: string | null;
  scheduleId: string | null;
  /** The flow this job was submitted in, and its key there. Null for jobs enqueued on their own. */
  flowId: string | null;
  flowKey: string | null;
  /** The dependency whose failure or cancellation cancelled this job without running it. */
  terminatedBy: string | null;
  /**
   * W3C trace context (`traceparent`) given when the job was enqueued; null if none (or an
   * invalid one) was. Its events, its worker's log lines and its webhook deliveries carry the trace.
   */
  traceparent: string | null;
  /**
   * The job's group within its queue (a customer, a source...), if it has one; absent if not.
   * Claims take a queue's ready jobs in turns across its groups (docs/fairness.md).
   */
  group?: string;
  /** The batch the job was submitted in; null for a job enqueued on its own. Never changes. */
  batchId: string | null;
  /**
   * Labels a worker must have, every one of them, to claim this job (see WorkerRecord.labels):
   * sorted, without duplicates, each matching LABEL_PATTERN. Absent when the job requires none,
   * which any worker can claim, registered or not: such a job is stored, claimed and reported
   * exactly as before labels existed (its event snapshots and webhook bodies have no such key).
   */
  requiredLabels?: string[];
  /**
   * Short labels for finding the job later (a customer id, a campaign): distinct, in the order
   * given, at most MAX_TAGS. Empty for a job enqueued without tags. See docs/tags.md.
   */
  tags: string[];
}

/**
 * `open`: jobs can still be added (created empty, or with `open: true`). `running`: closed, some
 * job unfinished. Once closed and every job has finished, the batch is:
 * - `cancelled` if it was cancelled (cancelBatch) since it last started running, whatever its
 *   jobs did, dead ones included (the event's counts show them);
 * - otherwise `failed` if a job is dead;
 * - otherwise `cancelled` if a job was cancelled on its own;
 * - otherwise `completed` (every job completed; also an empty batch that is closed).
 * A finished batch whose job is retried (retryJob, or retryBatch) is `running` again, its cancel
 * forgotten, and finishes again once its jobs have.
 */
export type BatchState = "open" | "running" | "completed" | "failed" | "cancelled";
export const BATCH_STATES: BatchState[] = ["open", "running", "completed", "failed", "cancelled"];
export const FINISHED_BATCH_STATES: BatchState[] = ["completed", "failed", "cancelled"];

/**
 * Jobs submitted as one unit. `counts` are kept by the store in the same transaction as every
 * change of one of its jobs, so reading a batch never reads its jobs. A job deleted by retention
 * stays counted in the state it was deleted in, so the counts always add up to `total`: every
 * job ever added.
 */
export interface Batch {
  tenantId: TenantId;
  id: string;
  name: string;
  metadata: Json;
  state: BatchState;
  /** The job enqueued each time the batch finishes; null for none. */
  callback: BatchCallback | null;
  counts: Record<JobState, number>;
  total: number;
  createdAt: number;
  updatedAt: number;
  /** When it was closed (no more jobs can be added); null while open. */
  closedAt: number | null;
  /** When it last finished; null while open or running. */
  finishedAt: number | null;
  /**
   * When it was cancelled (cancelBatch), since it last started running: a batch cancelled
   * finishes as `cancelled` whatever its jobs did. Cleared when it runs again (a retry).
   */
  cancelledAt: number | null;
}

/** A whole-batch retry, as its event (batch.retried) records it. */
export interface BatchRetried {
  tenantId: TenantId;
  batchId: string;
  name: string;
  /** How many of its dead or cancelled jobs were retried (not counting dependents they brought back). */
  retried: number;
  at: number;
}

/** How a batch ended, each time it finishes. */
export type BatchOutcome = "completed" | "failed" | "cancelled";
export const BATCH_OUTCOMES: BatchOutcome[] = ["completed", "failed", "cancelled"];
export type BatchEventName = "batch.completed" | "batch.failed" | "batch.cancelled";

/**
 * The job a batch enqueues each time it finishes, in the transaction that finishes it: a waiting
 * job on `queue`, named `name`, whose payload is `data` with `batchId` and `outcome` added. It is
 * not one of the batch's jobs, and no job quota refuses it (that would refuse the finish itself).
 */
export interface BatchCallback {
  queue: string;
  name: string;
  data: { [key: string]: Json };
  maxAttempts: number;
  backoff: BackoffStrategy | null;
}

/** One finish of a batch: what its event (batch.completed, batch.failed or batch.cancelled) records. */
export interface BatchFinish {
  tenantId: TenantId;
  batchId: string;
  name: string;
  outcome: BatchOutcome;
  /** The counts as the finishing transaction left them. */
  counts: Record<JobState, number>;
  total: number;
  /** When the batch was created (its duration, for metrics, is `at` minus this). */
  createdAt: number;
  /** The callback job this finish enqueued; null if the batch has no callback. */
  callbackJobId: string | null;
  at: number;
}

export interface BatchRequest {
  /** 1-256 characters; none: "". */
  name?: string;
  /** Any JSON, kept with the batch (at most maxPayloadBytes). */
  metadata?: Json;
  /**
   * A job to enqueue each time the batch finishes: `data` (a JSON object, default {}) gets
   * `batchId` and `outcome` added, so it can't have keys of those names.
   */
  callback?: { queue: string; name: string; data?: { [key: string]: Json } };
  /** Jobs created with the batch, in one transaction (at most batchMaxJobs). */
  jobs?: EnqueueRequest[];
  /**
   * Keep the batch open for addToBatch (then closeBatch). Default: open if no jobs are given,
   * closed if some are.
   */
  open?: boolean;
}

/** The most tags one job can have. */
export const MAX_TAGS = 10;
/**
 * The most times one job's tags can be changed (addJobTags, removeJobTags calls that changed
 * something). Each change keeps a history row for as long as the job exists: this bounds them.
 * A change that changes nothing isn't counted (and records nothing). See docs/tags.md, "Abuse and
 * limits".
 */
export const MAX_TAG_CHANGES_PER_JOB = 100;
/** The longest tag, in characters. */
export const MAX_TAG_LENGTH = 64;
/**
 * A tag: 1-MAX_TAG_LENGTH of ASCII letters, digits and `_ . : -`, starting with a letter or
 * digit. Case-sensitive ("Acme" and "acme" are different tags).
 */
export const TAG_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$/;

export interface EnqueueOptions {
  /**
   * Labels a worker must have to claim the job (Job.requiredLabels): at most MAX_LABELS, each a
   * valid label (LABEL_PATTERN, e.g. "gpu" or "region=eu"). Any order; stored sorted, without
   * duplicates. Empty or left out: any worker can claim it.
   */
  requiredLabels?: string[];
  priority?: number;
  /** Delay in ms from now. Ignored if runAt is set. */
  delayMs?: number;
  runAt?: number;
  maxAttempts?: number;
  backoff?: BackoffStrategy;
  timeoutMs?: number;
  /**
   * Relative deadline: the job must start within this many ms of becoming runnable, or it expires
   * without running (see Job.expireAfterMs). Default: the queue's defaultExpireAfterMs. 0: no
   * deadline, whatever the queue's default. Not together with expiresAt.
   */
  expireAfterMs?: number;
  /**
   * Absolute deadline (ms since epoch); it never moves. Overrides the queue's default. Must be
   * later than now and than the job's run time. Not together with expireAfterMs.
   */
  expiresAt?: number;
  uniqueKey?: string;
  /**
   * Put the job in this concurrency group of its queue (1-256 characters, no NUL). Absent or null:
   * no group. See Job.concurrencyKey.
   */
  concurrencyKey?: string | null;
  scheduleId?: string;
  /**
   * Jobs that must finish first. The job stays `blocked` until they have; see FailurePolicy for
   * what happens when one doesn't complete. Every job must already exist.
   */
  dependsOn?: DependencyInput[];
  /** W3C trace context to keep on the job. An invalid value is ignored (the job has none). */
  traceparent?: string;
  /**
   * The job's group within its queue, up to MAX_GROUP_LENGTH characters; "" or absent means none.
   * Scoped to the tenant and the queue, like everything else the job has.
   */
  group?: string;
  /**
   * Add the job to this batch, which must be open and the tenant's own (Conveyor.enqueue only:
   * it is addToBatch with one job). A batch job can't have a uniqueKey.
   */
  batchId?: string;
  /**
   * Tags for the job (see TAG_PATTERN and MAX_TAGS). A repeated tag is kept once; an invalid one
   * is a ValidationError. Omitted (or empty): the job has no tags.
   */
  tags?: string[];
}

export interface EnqueueRequest extends EnqueueOptions {
  queue: string;
  name: string;
  payload?: Json;
}

/** How a tag filter matches: jobs with every given tag ("all") or at least one ("any"). */
export type TagMatch = "all" | "any";
export const TAG_MATCHES: TagMatch[] = ["all", "any"];
/** The most distinct tags one job filter can name. */
export const MAX_FILTER_TAGS = 5;

/** Which jobs listJobs returns: every condition given must hold. */
export interface JobFilter {
  queue?: string;
  state?: JobState;
  name?: string;
  scheduleId?: string;
  /** Only the jobs of this batch. */
  batchId?: string;
  /** Only jobs with this concurrency key. */
  concurrencyKey?: string;
  /**
   * Jobs with these tags: every one of them, or any one with `tagMatch: "any"`. At most
   * MAX_FILTER_TAGS distinct tags, each a valid tag; repeats count once. Omitted or empty: no
   * tag condition. See docs/tags.md.
   */
  tags?: string[];
  /** Default "all". */
  tagMatch?: TagMatch;
  /** Jobs created at or after this time (ms since the epoch, a whole number). */
  createdFrom?: number;
  /** Jobs created before this time (ms since the epoch, a whole number). */
  createdBefore?: number;
  /**
   * Return jobs with id < cursor (ids are time-sortable): the last id of the previous page. Ids
   * never change, so a job is never returned twice, and one that matches all along is never
   * skipped, whatever is added, changed or deleted between pages.
   */
  cursor?: string;
  limit?: number;
}

/**
 * What a bulk action does to each job it matches (see docs/tags.md, "Bulk actions"):
 * - `cancel`: an unfinished job is cancelled, as by a single cancel (its dependents' policies
 *   applied; a running job loses its lease);
 * - `retry`: a dead or cancelled job is retried, as by a single retry;
 * - `delete`: a finished job (completed, cancelled or dead) is deleted with its history, unless
 *   an unfinished job depends on it (as retention keeps it).
 */
export type BulkAction = "cancel" | "retry" | "delete";
export const BULK_ACTIONS: BulkAction[] = ["cancel", "retry", "delete"];
/** The most jobs one bulk execute call acts on (dependents changed with them included); and its default. */
export const MAX_BULK_BATCH = 500;
export const DEFAULT_BULK_BATCH = 100;
/** A preview counts matching jobs up to this many; beyond it, it says "more than" this. */
export const PREVIEW_COUNT_CAP = 10_000;
/** The most jobs a preview shows; and its default. */
export const MAX_PREVIEW_SAMPLE = 100;
export const DEFAULT_PREVIEW_SAMPLE = 10;

/**
 * Why a bulk action left a job it matched alone:
 * - `changed`: the job changed after it was matched (it is in another state, holds another lease,
 *   was changed otherwise, no longer matches the filter, or is gone), so it was not acted on;
 * - `unique_key`: retry only: another unfinished job holds its queue and unique key;
 * - `dependency`: retry only: one of its `fail` dependencies is dead, cancelled or gone;
 * - `dependents`: delete only: an unfinished job depends on it;
 * - `rate_window`: delete only: the tenant has an enqueue rate quota, and the job was created
 *   within its window (deleting it would make room under the quota).
 */
export const BULK_SKIP_REASONS = ["changed", "unique_key", "dependency", "deadline", "dependents", "rate_window"] as const;
export type BulkSkipReason = (typeof BULK_SKIP_REASONS)[number];
export type BulkSkips = Record<BulkSkipReason, number>;

/** The jobs a bulk action (or its preview) is about: a job listing's filters, without paging. */
export type BulkFilter = Omit<JobFilter, "cursor" | "limit">;

export interface Page<T> {
  items: T[];
  nextCursor: string | null;
}

export interface QueueSettings {
  name: string;
  paused: boolean;
  /** Max jobs active at once across all workers; 0 = unlimited. */
  concurrency: number;
  /** Token bucket: at most rateLimitMax claims per rateLimitIntervalMs. 0 = unlimited. */
  rateLimitMax: number;
  rateLimitIntervalMs: number;
  defaultMaxAttempts: number;
  /**
   * The relative deadline (Job.expireAfterMs) of jobs enqueued without one of their own. Present
   * only when a queue has one (setting it to 0 clears it), so a queue without looks as it always
   * has. Copied onto each job when it is enqueued, so changing it leaves queued jobs as they are.
   */
  defaultExpireAfterMs?: number;
  /** The queue's circuit breaker (see docs/circuit-breaker.md); null: none. */
  breaker: BreakerSettings | null;
  /**
   * When the queue hands out jobs: weekly ranges in a time zone, minus blackouts (see
   * src/core/hours.ts and docs/queue-hours.md). Null: always (unless paused). Enforced by claims.
   */
  hours: QueueHours | null;
  createdAt: number;
  updatedAt: number;
  /**
   * Limits each group of the queue has on its own (docs/fairness.md); present only when set,
   * like a job's group. At most groupConcurrency jobs of one group active at once, and at most
   * groupRateLimitMax claims of one group per groupRateLimitIntervalMs. Jobs without a group are
   * held to the queue's own limits only.
   */
  groupConcurrency?: number;
  groupRateLimitMax?: number;
  groupRateLimitIntervalMs?: number;
  /**
   * Priority aging (docs/fairness.md); present only when set. A job ready for at least this long
   * counts as the highest priority in its group, and such jobs go oldest first.
   */
  agingMs?: number;
}

/** One group of a queue, as listGroups shows it. */
export interface GroupStatus {
  group: string;
  /** Its jobs waiting, and active (running). */
  waiting: number;
  running: number;
  /** Whether a claim would pass the group over right now: at its concurrency limit, or out of rate-limit tokens. */
  atConcurrencyLimit: boolean;
  atRateLimit: boolean;
  /** When a claim last took one of its jobs in its turn; null if never. */
  lastServedAt: number | null;
}

/**
 * A queue's own retention limits for its finished jobs (docs/retention.md). A job goes once
 * either its age or its count limit says so, and never while a job that depends on it is
 * unfinished.
 *
 * Max ages, in ms after the job finished: null falls back to the global setting
 * (CONVEYOR_RETENTION_MS for completed and cancelled jobs; dead jobs are kept), 0 keeps them.
 * Max counts: keep at most the newest n of that state (by finishedAt); null is no cap.
 */
export interface QueueRetention {
  completedMaxAgeMs: number | null;
  cancelledMaxAgeMs: number | null;
  deadMaxAgeMs: number | null;
  completedMaxCount: number | null;
  cancelledMaxCount: number | null;
  deadMaxCount: number | null;
  /**
   * Copy each job into the archive before retention deletes it, in the same transaction (list
   * and restore them with listArchivedJobs / restoreArchivedJob). Default false.
   */
  archive: boolean;
}

/**
 * Which dead jobs of a queue to replay (docs/retention.md). All given conditions must hold.
 * Times are exclusive: diedBefore t matches finishedAt < t, diedAfter t finishedAt > t.
 */
export interface ReplayFilter {
  /** The job's last error contains this text (case-sensitive). */
  errorContains?: string;
  minAttempts?: number;
  diedBefore?: number;
  diedAfter?: number;
  /** Only these jobs (at most 1000 ids). */
  jobIds?: string[];
}

/** Conveyor.replayDeadJobs's options: the filter, and how much to do. */
export interface ReplayOptions extends ReplayFilter {
  /**
   * Change nothing: do what a real call with these options would, in a transaction that is then
   * rolled back, and report it (the jobs it would replay and skip, and why).
   */
  dryRun?: boolean;
  /** Jobs examined (replayed or skipped) at most in this call: 1 to 10000, default 1000. */
  max?: number;
  /** At most this many replays per second (batches of max(1, floor(rate)), a pause after each). */
  ratePerSecond?: number;
  /** Continue after where a previous call stopped (its `cursor`). */
  cursor?: string;
}

/** What Conveyor.replayDeadJobs did (or, for a dry run, would do: the same fields, predicted). */
export interface ReplayResult {
  dryRun: boolean;
  /** Dry run only: how many dead jobs match after the cursor (all of them, not just this call's). */
  matched?: number;
  /** The ids replayed, in replay order. */
  replayed: string[];
  /** Dead jobs that stay dead, with why (unique key held, a dependency gone or failed, the quota). */
  skipped: { jobId: string; error: string }[];
  /** Where to continue (pass it as `cursor`); null when nothing matching is left after it. */
  cursor: string | null;
  /** Stopped at the tenant's job quota (the job that hit it is the last skipped, and the cursor is before it). */
  quotaReached: boolean;
}

/**
 * Conveyor.purgeDeadJobs's options (the filter is replay's) and purgeArchive's. Without
 * `confirm` nothing is deleted: the call reports how many would be. A real call passes back
 * exactly that count as `confirm`, and deletes exactly those jobs in one transaction, or nothing
 * (a changed count, or a job changed meanwhile, is refused with a ConflictError).
 */
export interface PurgeControl {
  confirm?: number;
  /**
   * The most one purge may delete, 1 to 10000 (default 1000): one that matches more is refused,
   * deleting nothing. Narrow the filter (diedBefore, say) to purge a larger set in parts.
   */
  max?: number;
}
export type PurgeOptions = ReplayFilter & PurgeControl;
export interface ArchivePurgeOptions extends PurgeControl {
  /** Only entries archived before this time (ms). */
  archivedBefore?: number;
}

/** What a purge did, or (no confirm) would do. */
export interface PurgeResult {
  dryRun: boolean;
  /** How many would be (or were) deleted: what `confirm` must be. */
  matched: number;
  /** Dead jobs that match but stay, because an unfinished job depends on them (0 for the archive). */
  kept: number;
  deleted: number;
  /** The call's limit (max): a purge matching more is refused. */
  limit: number;
}

/** A queue's retention usage (Conveyor.retentionUsage). */
export interface RetentionUsage {
  queue: string;
  counts: QueueCounts;
  /** Jobs in the archive. */
  archived: number;
  /** When the oldest completed or cancelled job finished, and how long ago (ms); null if none. */
  oldestFinishedAt: number | null;
  oldestFinishedAgeMs: number | null;
  oldestDeadAt: number | null;
  oldestDeadAgeMs: number | null;
}

/** Why retention archived a job: past its queue's max age, or beyond its max count. */
export type ArchiveReason = "age" | "count";

/** A job as retention archived it: the whole job, and the dependencies it had. */
export interface ArchivedJob {
  /** Exactly as it was when it was deleted (restoreArchivedJob puts it back as such). */
  job: Job;
  /** The jobs it depended on, and how (restored with it; a dependency may no longer exist). */
  dependencies: { parentId: string; onFailure: FailurePolicy }[];
  archivedAt: number;
  reason: ArchiveReason;
}

/** The finished states retention applies to. */
export const RETAINED_STATES = ["completed", "cancelled", "dead"] as const satisfies readonly JobState[];
export type RetainedState = (typeof RETAINED_STATES)[number];

/**
 * The states retention works through, group by group: the retained ones, and expired. Expired jobs
 * follow the limits of cancelled ones (a job that never ran), are counted among themselves, and are
 * deleted, never archived.
 */
export type FinishedGroupState = RetainedState | "expired";
/**
 * The limit of one concurrency group: at most `limit` jobs of `queue` whose concurrencyKey is
 * `concurrencyKey` are active at once, in the tenant. A group with no limit stored has none.
 */
export interface GroupLimit {
  tenantId: TenantId;
  queue: string;
  concurrencyKey: string;
  /** How many of the group's jobs may be active at once: a whole number from 1. */
  limit: number;
  createdAt: number;
  updatedAt: number;
}

/** A full concurrency group of a queue, and what it holds back (see TenantStore.heldGroups). */
export interface HeldGroup {
  concurrencyKey: string;
  /** The group's limit. */
  limit: number;
  /** Its jobs running now (at or above its limit: the group is full). */
  active: number;
  /** Its waiting jobs, which no claim takes while it is full; counted up to the count cap. */
  waiting: number;
  /** True if `waiting` stopped at the count cap: there are at least that many. */
  waitingCapped: boolean;
}

/** What a queue's full concurrency groups hold back. */
export interface HeldBack {
  queue: string;
  /** Full groups, in key order (byte order), at most the limit asked for. */
  groups: HeldGroup[];
  /** True if more groups are full than were returned. */
  truncated: boolean;
}

/** One concurrency group with a limit, as the group metrics show it (TenantStore.groupGauges). */
export interface GroupGauge {
  queue: string;
  concurrencyKey: string;
  /** The group's limit. */
  limit: number;
  active: number;
  /** Waiting jobs, counted up to the count cap (at the cap: at least that many). */
  waiting: number;
}

/** The groups the metrics show: full ones first, then the rest in queue and key order. */
export interface GroupGauges {
  groups: GroupGauge[];
  /** True if the tenant has more limits than were returned. */
  truncated: boolean;
}

/**
 * A queue's circuit breaker. It opens when, over the last `windowMs`, at least `minCalls` outcomes
 * were counted and at least `failureRate` of them were failures; stays open `cooldownMs`; then lets
 * up to `probes` jobs run, and closes once `probes` of them have succeeded. A failed probe opens it
 * again for twice the previous cool-down, at most `maxCooldownMs`. Limits: BREAKER_LIMITS
 * (src/core/breaker.ts).
 */
export interface BreakerSettings {
  /** Greater than 0, at most 1. */
  failureRate: number;
  minCalls: number;
  windowMs: number;
  cooldownMs: number;
  /** The longest a cool-down grows to by doubling; at least `cooldownMs`. */
  maxCooldownMs: number;
  probes: number;
}

/**
 * What is stored of a breaker (the queue_breakers row). Half-open is not stored: it is `open` once
 * `openUntil` has passed (see breakerStatus in src/storage/shared.ts).
 *
 * - `closed`: outcomes are counted in the window.
 * - `open`: until `openUntil`; then half-open, and the outcomes of jobs claimed from `openUntil`
 *   on are the probes'.
 * - `forced_open`: opened by an operator; stays open, counting nothing, until reset.
 */
export type StoredBreakerState = "closed" | "open" | "forced_open";

/** The state as seen at a given time: `half_open` is an `open` breaker past its `openUntil`. */
export type BreakerStatus = "closed" | "open" | "half_open" | "forced_open";

export interface BreakerState {
  queue: string;
  state: StoredBreakerState;
  /**
   * When the current period began: only outcomes of jobs claimed at or after it count (for a
   * half-open breaker, from `openUntil`).
   */
  since: number;
  /** `open`: when the cool-down ends. Null otherwise. */
  openUntil: number | null;
  /** `open`: the length of this cool-down (doubled from the last one after a failed probe). Null otherwise. */
  cooldownMs: number | null;
  /** The sliding window (closed): the current bucket's start and counts, and the previous bucket's counts. */
  windowStart: number;
  calls: number;
  failures: number;
  prevCalls: number;
  prevFailures: number;
  /** Half-open: probes that succeeded so far. */
  probeSuccesses: number;
  updatedAt: number;
}

/**
 * Why a breaker opened: its failure rate over the window (`threshold`), a failed probe while
 * half-open (`probe_failed`), or an operator (`forced`).
 */
export type BreakerOpenReason = "threshold" | "probe_failed" | "forced";
/**
 * Why a breaker closed: its probes succeeded (`probes_succeeded`), an operator reset it (`reset`),
 * or turned it off while it was open (`turned_off`: its queue's jobs are handed out again).
 */
export type BreakerCloseReason = "probes_succeeded" | "reset" | "turned_off";

/** What queue.breaker_opened carries (besides the queue and its tenant). */
export interface BreakerOpened {
  reason: BreakerOpenReason;
  /**
   * The outcomes that decided it: `threshold`, the sliding window's estimate (the previous bucket
   * weighted, so they can be fractional; rounded to 2 decimals); `probe_failed`, the probes of the
   * half-open period (the failed one and those that succeeded before it); `forced`, the window of a
   * closed breaker at that moment (0 if it wasn't closed). `failureRate` is failures / calls
   * (null with no calls).
   */
  failureRate: number | null;
  calls: number;
  failures: number;
  /** When the cool-down ends; null when forced open (held until reset). */
  openUntil: number | null;
  at: number;
}

/** What queue.breaker_closed carries (besides the queue and its tenant). */
export interface BreakerClosed {
  reason: BreakerCloseReason;
  at: number;
}

/** A change of a breaker's state that records an event (see BreakerOpened and BreakerClosed). */
export type BreakerChange = ({ kind: "opened" } & Omit<BreakerOpened, "at">) | ({ kind: "closed" } & Omit<BreakerClosed, "at">);

/**
 * A breaker as seen at a time (Conveyor.breaker, the API's queue view): its settings and its state,
 * half-open worked out from the clock.
 */
export interface BreakerView {
  settings: BreakerSettings;
  state: BreakerStatus;
  /** When the current period began; null when no state is stored yet (closed since an import). */
  since: number | null;
  /** Open or half-open: when the cool-down ends (ended). Null otherwise. */
  openUntil: number | null;
  /** Open or half-open: the length of this cool-down. Null otherwise. */
  cooldownMs: number | null;
  /** Closed: the sliding window's estimate now (calls and failures rounded to 2 decimals). Zero otherwise. */
  window: { calls: number; failures: number; failureRate: number | null };
  /** Half-open: probes that succeeded so far. */
  probeSuccesses: number;
}

/** What an operator can do to a breaker through the queue's settings (QueuePatch.breakerControl). */
export type BreakerControl = "force_open" | "reset";
export const BREAKER_CONTROLS: BreakerControl[] = ["force_open", "reset"];

export type QueueCounts = Record<JobState, number>;

/**
 * Whether a queue hands out jobs right now, worked out from the clock when asked (never stored):
 * paused first, then its hours (hoursAt), as a claim decides.
 */
export interface QueueOpenState {
  open: boolean;
  /** Why it is closed: paused, outside its weekly hours, or in a blackout. Null when open. */
  closedBy: "paused" | "hours" | "blackout" | null;
  /** When it next opens by its hours (ms); null when open, paused, or no opening is known. */
  opensAt: number | null;
  /** When its hours next close it (ms); null when closed, or when they don't (no hours). */
  closesAt: number | null;
}

export interface QueueStats extends QueueSettings, QueueOpenState {
  counts: QueueCounts;
  oldestWaitingAt: number | null;
}

export type OverlapPolicy = "allow" | "skip";

export interface Schedule {
  tenantId: TenantId;
  id: string;
  name: string;
  queue: string;
  jobName: string;
  payload: Json;
  cron: string;
  timezone: string;
  enabled: boolean;
  /** "skip" does not enqueue if the previous run is still unfinished. */
  overlap: OverlapPolicy;
  /** The concurrency key the schedule's jobs are enqueued with; null: none (see Job.concurrencyKey). */
  concurrencyKey: string | null;
  /** The tags every job of the schedule gets (the rules of a job's tags). Empty: none. */
  tags: string[];
  nextRunAt: number;
  lastRunAt: number | null;
  lastJobId: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface Webhook {
  tenantId: TenantId;
  id: string;
  url: string;
  secret: string;
  /** Event names, or ["*"]. */
  events: string[];
  /** Restrict to these queues; empty = all. */
  queues: string[];
  /**
   * Restrict to events of jobs with these tags (at most MAX_FILTER_TAGS, checked like a job list's
   * tag filter); empty = any tags, or none. Matched against the tags the event recorded: see
   * docs/tags.md, "Events, webhooks and the event stream".
   */
  tags: string[];
  /** "all": a job with every one of `tags`; "any": with at least one. "all" when not given. */
  tagMatch: TagMatch;
  enabled: boolean;
  createdAt: number;
  /**
   * The secret a rotation replaced. Deliveries are signed with both secrets (a v1 signature for
   * each) until `previousSecretExpiresAt`, so receivers can switch over without missing any.
   */
  previousSecret: string | null;
  previousSecretExpiresAt: number | null;
}

/**
 * `pending`: to be sent (again). `succeeded`: the receiver answered 2xx. `dead`: given up after
 * webhookMaxAttempts (shown as "failed" by the API). `failed`: the same, as versions before the
 * event log recorded it.
 */
export type DeliveryStatus = "pending" | "succeeded" | "dead" | "failed";

export interface WebhookDelivery {
  id: string;
  webhookId: string;
  event: string;
  body: string;
  status: DeliveryStatus;
  /** The event's public id (its uid in the event log); the same for every delivery of the event. Null for deliveries made before the event log. */
  eventUid: string | null;
  /** Deliveries of one webhook with the same key are sent in `seq` order (see claimDeliveries). Null: unordered. */
  orderKey: string | null;
  /** The event's position in the log. */
  seq: number | null;
  /** The event's trace context (its job's): each attempt sends the trace with a new span id. */
  traceparent: string | null;
  attempts: number;
  lastStatusCode: number | null;
  lastError: string | null;
  nextAttemptAt: number | null;
  createdAt: number;
  updatedAt: number;
}

/** `metrics` is only GET /metrics (for a scraper); `admin` includes every scope. */
export type Scope = "jobs:read" | "jobs:write" | "workers" | "metrics" | "admin";
export const ALL_SCOPES: Scope[] = ["jobs:read", "jobs:write", "workers", "metrics", "admin"];

export interface ApiToken {
  /** The tenant the token authenticates to. */
  tenantId: TenantId;
  id: string;
  name: string;
  /** sha256 of the secret, hex. */
  hash: string;
  scopes: Scope[];
  createdAt: number;
  lastUsedAt: number | null;
  revokedAt: number | null;
  /** Refused from this time on (ms since the epoch); null: never expires. */
  expiresAt: number | null;
  /** The token a rotation replaced this one with (this one then expires after the grace period). */
  replacedBy: string | null;
}

/**
 * A system-admin token: manages tenants and mints tenant tokens, and can't be used for any
 * tenant's jobs. It belongs to no tenant and has no scopes. Created only by the CLI.
 */
export interface SystemToken {
  id: string;
  name: string;
  /** sha256 of the secret, hex. */
  hash: string;
  createdAt: number;
  lastUsedAt: number | null;
  revokedAt: number | null;
  /** Refused from this time on; null: never expires. */
  expiresAt: number | null;
}

export interface JobEvent {
  id: number;
  jobId: string;
  type: string;
  data: Json | null;
  at: number;
}

/**
 * A row as a caller hands it to a tenant's store: without its tenant (the store sets it), or with
 * it, in which case it must be the store's own.
 */
/**
 * A registered worker's state. Only an `active` worker can claim: the claim itself refuses any
 * other (a worker that never registered claims as it always did).
 * - `active`: heartbeating; claims as usual.
 * - `draining`: told by an operator to take no new work; it keeps its running jobs. It leaves
 *   (`left`) once they have finished, or at its drain deadline, when the jobs still running are
 *   handed over. It can be resumed (back to `active`) until then.
 * - `stale`: no heartbeat within the timeout; its running jobs were taken back.
 * - `left`: drained. Nothing brings a stale or left worker back but registering again.
 */
export type WorkerStatus = "active" | "draining" | "stale" | "left";
export const WORKER_STATES: WorkerStatus[] = ["active", "draining", "stale", "left"];

/** A worker in the registry (the workers table), within its tenant. */
export interface WorkerRecord {
  tenantId: TenantId;
  /** The id it claims with (ClaimParams.workerId). */
  id: string;
  /** What it offers: it may claim a job only if it has every one of the job's requiredLabels. Sorted, no duplicates. */
  labels: string[];
  /** The queues it takes work from, as it registered them (informational). */
  queues: string[];
  state: WorkerStatus;
  /** When it (last) registered. */
  registeredAt: number;
  lastHeartbeatAt: number;
  /** When `state` last changed (registering counts as a change to active). */
  stateChangedAt: number;
  /** While draining: when the jobs it still runs are handed over (null: it waits for them). Null otherwise. */
  drainDeadline: number | null;
  /** What it said about itself when it registered (null: not given). */
  name: string | null;
  version: string | null;
  host: string | null;
  /** How many jobs it runs at once. */
  concurrency: number | null;
}

/** What a worker registers with. */
export interface NewWorker {
  id: string;
  /** Any order, duplicates allowed: stored sorted and de-duplicated. */
  labels: string[];
  queues: string[];
  /** A display name (1-200 characters). */
  name?: string | null;
  /** Its software's version (1-100 characters). */
  version?: string | null;
  /** The host it runs on (1-255 characters). */
  host?: string | null;
  /** How many jobs it runs at once (1-10000). */
  concurrency?: number | null;
}

/** The registry's events (recorded in the event log with the change, like job events). */
export type WorkerEventType = "worker.registered" | "worker.draining" | "worker.resumed" | "worker.stale" | "worker.left";

export type Unscoped<T extends { tenantId: TenantId }> = Omit<T, "tenantId"> & { tenantId?: TenantId };

/** Who made a change: a tenant's token, a system token, the CLI, or code using the library. */
export type AuditActorKind = "tenant" | "system" | "cli" | "library";

export interface AuditActor {
  kind: AuditActorKind;
  /** The token's id (never its secret); null for the CLI, the library, or with authentication off. */
  tokenId: string | null;
  /** The API request's x-request-id (given or generated); null outside the API. */
  requestId: string | null;
}

export const AUDIT_ACTIONS = [
  "token.create",
  "token.revoke",
  "token.rotate",
  "tenant.create",
  "tenant.suspend",
  "tenant.resume",
  "tenant.quota",
  "tenant.log_caps",
  "webhook.create",
  "webhook.rotate_secret",
  "webhook.delete",
  "schedule.create",
  "schedule.update",
  "schedule.delete",
  "queue.pause",
  "queue.resume",
  "queue.update",
  "job.restore",
  // Retention's own trail (docs/retention.md): one summary per tenant a cleanup pass touched, and
  // one entry per replay, purge, archive purge and archive import call (never for a dry run).
  "retention.cleanup",
  "job.replay",
  "job.purge",
  "archive.purge",
  "archive.import",
  "batch.create",
  "batch.close",
  "batch.cancel",
  "batch.retry",
  /** The maintenance sweep took a job from a worker that stopped sending heartbeats (target: the job). */
  "job.stale_release",
  /** The maintenance sweep handed over a job its draining worker had not finished by the drain deadline (target: the job). */
  "job.drain_handover",
  /** A worker registered (or registered again) (target: the worker). */
  "worker.register",
  /** A worker was drained (target: the worker). */
  "worker.drain",
  /** A draining worker was put back in service (target: the worker). */
  "worker.resume",
  /** A job retried with a new deadline; details: its deadline before and after. */
  "job.deadline",
  "group_limit.set",
  "group_limit.delete",
  "job.tag",
  "job.untag",
  "jobs.bulk_cancel",
  "jobs.bulk_retry",
  "jobs.bulk_delete",
] as const;
export type AuditAction = (typeof AUDIT_ACTIONS)[number];

/** What a store writes to the audit log with a change, in the same transaction. */
export interface AuditInput {
  actor: AuditActor;
  action: AuditAction;
  /** The changed thing's id (token, tenant, webhook, schedule, batch or job id, or queue name; a bulk action's own id). */
  targetId: string;
  at: number;
  /** queue.update: each setting it changed, with its old and new value (null: unset). */
  changes?: AuditChanges;
  /** What the action did, for actions that do more than change one thing (counts, filters); JSON. */
  details?: Json;
}

/** The settings a change changed, each with its old and new value (null: unset). */
export type AuditChanges = Record<string, { from: number | boolean | null; to: number | boolean | null }>;

/** One audit log row. */
export interface AuditEntry {
  id: string;
  tenantId: TenantId;
  actor: { kind: AuditActorKind; tokenId: string | null };
  action: AuditAction;
  targetId: string;
  at: number;
  requestId: string | null;
  /** queue.update entries: the settings it changed, old and new (absent on every other entry). */
  changes?: AuditChanges;
  /** AuditInput.details; null for actions without them. */
  details: Json | null;
}

/** Conveyor itself (a maintenance sweep), acting for no one. */
export const SYSTEM_ACTOR: AuditActor = { kind: "system", tokenId: null, requestId: null };

/** Code using the library directly, with no token (the default actor). */
export const LIBRARY_ACTOR: AuditActor = { kind: "library", tokenId: null, requestId: null };
