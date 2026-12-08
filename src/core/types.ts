import type { TenantId } from "./tenant.js";
import type { BackoffStrategy } from "../util/backoff.js";
import type { Json } from "../util/json.js";

/**
 * `blocked`: waiting for its dependencies to finish. Not claimable; it moves to `waiting` or
 * `delayed` once every dependency has settled, or to `cancelled` when one fails under the
 * `fail` policy.
 */
export type JobState = "blocked" | "delayed" | "waiting" | "active" | "completed" | "dead" | "cancelled";

export const JOB_STATES: JobState[] = ["blocked", "delayed", "waiting", "active", "completed", "dead", "cancelled"];
export const TERMINAL_STATES: JobState[] = ["completed", "dead", "cancelled"];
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

/** One job of a flow. Flow jobs can't have a uniqueKey. */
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
   * Short labels for finding the job later (a customer id, a campaign): distinct, in the order
   * given, at most MAX_TAGS. Empty for a job enqueued without tags. See docs/tags.md.
   */
  tags: string[];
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
  priority?: number;
  /** Delay in ms from now. Ignored if runAt is set. */
  delayMs?: number;
  runAt?: number;
  maxAttempts?: number;
  backoff?: BackoffStrategy;
  timeoutMs?: number;
  uniqueKey?: string;
  scheduleId?: string;
  /**
   * Jobs that must finish first. The job stays `blocked` until they have; see FailurePolicy for
   * what happens when one doesn't complete. Every job must already exist.
   */
  dependsOn?: DependencyInput[];
  /** W3C trace context to keep on the job. An invalid value is ignored (the job has none). */
  traceparent?: string;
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
export const BULK_SKIP_REASONS = ["changed", "unique_key", "dependency", "dependents", "rate_window"] as const;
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
  createdAt: number;
  updatedAt: number;
}

export type QueueCounts = Record<JobState, number>;

export interface QueueStats extends QueueSettings {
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
  "webhook.create",
  "webhook.rotate_secret",
  "webhook.delete",
  "schedule.create",
  "schedule.update",
  "schedule.delete",
  "queue.pause",
  "queue.resume",
  "queue.update",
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
  /** The changed thing's id (token, tenant, webhook, schedule or job id, or queue name; a bulk action's own id). */
  targetId: string;
  at: number;
  /** What a bulk action was asked to do and did (its filter and counts); none for other actions. Never secrets or payloads. */
  details?: Json;
}

/** One audit log row. */
export interface AuditEntry {
  id: string;
  tenantId: TenantId;
  actor: { kind: AuditActorKind; tokenId: string | null };
  action: AuditAction;
  targetId: string;
  at: number;
  requestId: string | null;
  /** A bulk action's filter and counts; null for other actions. */
  details: Json | null;
}

/** Code using the library directly, with no token (the default actor). */
export const LIBRARY_ACTOR: AuditActor = { kind: "library", tokenId: null, requestId: null };
