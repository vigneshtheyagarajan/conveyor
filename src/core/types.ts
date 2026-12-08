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
   * Labels a worker must have, every one of them, to claim this job (see WorkerRecord.labels):
   * sorted, without duplicates, each matching LABEL_PATTERN. Absent when the job requires none,
   * which any worker can claim, registered or not: such a job is stored, claimed and reported
   * exactly as before labels existed (its event snapshots and webhook bodies have no such key).
   */
  requiredLabels?: string[];
}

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
  uniqueKey?: string;
  scheduleId?: string;
  /**
   * Jobs that must finish first. The job stays `blocked` until they have; see FailurePolicy for
   * what happens when one doesn't complete. Every job must already exist.
   */
  dependsOn?: DependencyInput[];
  /** W3C trace context to keep on the job. An invalid value is ignored (the job has none). */
  traceparent?: string;
}

export interface EnqueueRequest extends EnqueueOptions {
  queue: string;
  name: string;
  payload?: Json;
}

export interface JobFilter {
  queue?: string;
  state?: JobState;
  name?: string;
  scheduleId?: string;
  /** Return jobs with id < cursor (ids are time-sortable). */
  cursor?: string;
  limit?: number;
}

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
  "webhook.create",
  "webhook.rotate_secret",
  "webhook.delete",
  "schedule.create",
  "schedule.update",
  "schedule.delete",
  "queue.pause",
  "queue.resume",
  "queue.update",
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
] as const;
export type AuditAction = (typeof AUDIT_ACTIONS)[number];

/** What a store writes to the audit log with a change, in the same transaction. */
export interface AuditInput {
  actor: AuditActor;
  action: AuditAction;
  /** The changed thing's id (token, tenant, webhook, schedule id, or queue name). */
  targetId: string;
  at: number;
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
}

/** Conveyor itself (a maintenance sweep), acting for no one. */
export const SYSTEM_ACTOR: AuditActor = { kind: "system", tokenId: null, requestId: null };

/** Code using the library directly, with no token (the default actor). */
export const LIBRARY_ACTOR: AuditActor = { kind: "library", tokenId: null, requestId: null };
