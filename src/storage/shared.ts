// Logic every Store backend shares: the decisions a store makes inside its transactions, the
// texts of the errors it stores or throws, and the mapping of database rows to Conveyor's types.
// Nothing here touches a database, so two backends can't drift apart on what they decide; they
// differ only in how they read, lock and write.
import { ConflictError, QuotaExceededError, ValidationError } from "../core/errors.js";
import type {
  Unscoped,
  ApiToken,
  FailurePolicy,
  FlowOutcome,
  Job,
  JobEvent,
  JobState,
  QueueSettings,
  Schedule,
  Scope,
  SystemToken,
  Webhook,
  WebhookDelivery,
  AuditAction,
  AuditActorKind,
  AuditEntry,
  AuditInput,
} from "../core/types.js";
import { TERMINAL_STATES, UNFINISHED_STATES } from "../core/types.js";
import type { DomainEvent, JobDomainEvent } from "../core/events.js";
import type { BackoffStrategy } from "../util/backoff.js";
import { safeParse, type Json } from "../util/json.js";
import { storedErrorText, withoutNul } from "../util/text.js";
import { QUOTA_NAMES, USAGE_COUNT_CAP, type QuotaName, type Tenant, type TenantId, type TenantQuotas, type TenantStatus, type TenantUsage } from "../core/tenant.js";
import { MAX_CLAIM_QUEUES } from "../util/validate.js";
import type { ClaimParams, Credential, EventConsumer, JobTransition, NewFlow, QueuePatch, SchedulePatch, StoredEvent } from "./store.js";

/** Longest relative deadline a queue default can have: 100 years (MAX_DELAY_MS in Conveyor). */
const MAX_DEADLINE_MS = 100 * 365.25 * 24 * 60 * 60 * 1000;

/** Largest page listJobs and listDependentJobs return. */
export const MAX_PAGE = 500;

/** The states a dependency can end in other than completed: dead, cancelled and expired. */
export const FAILED_STATES: JobState[] = TERMINAL_STATES.filter((st) => st !== "completed");

/**
 * The states retryJob brings a job back from: every way a job can end other than completing. An
 * expired job comes back with a new deadline (see retryDeadline).
 */
export const RETRYABLE_STATES: JobState[] = ["dead", "cancelled", "expired"];

/**
 * The finished states retention (deleteFinishedBefore) deletes, after CONVEYOR_RETENTION_MS: every
 * one but dead (kept for inspection). Expired is here: a job that never ran, like a cancelled one.
 * Written as idx_jobs_finished's WHERE is, so that the planner can use it.
 */
export const RETAINED_STATES: JobState[] = ["completed", "cancelled", "expired"];

/** The states a job's deadline applies to: it hasn't started (again) yet, and could be claimed. */
export const EXPIRABLE_STATES: JobState[] = ["waiting", "delayed"];

// ---------------------------------------------------------------------------------------------
// Deadlines: when a relative one (expireAfterMs) is counted from
//
// A relative deadline is counted from the moment the job becomes runnable, and every transition
// that makes a job runnable sets expires_at in its own statement (the stores write
// `expires_at = CASE WHEN expire_after_ms IS NULL THEN expires_at ELSE <runnable at> + expire_after_ms END`),
// so a job is never waiting or delayed without its deadline. An absolute one (expire_after_ms
// NULL) is never changed. A blocked job has no relative deadline: it gets one when its last
// dependency settles, so a blocked job whose dependencies never finish never expires.

/** When a job inserted in this state becomes runnable: now (its creation) or its later run time; null if blocked. */
function runnableAtInsert(job: Pick<Job, "state" | "runAt" | "createdAt">): number | null {
  return job.state === "waiting" || job.state === "delayed" ? Math.max(job.runAt, job.createdAt) : null;
}

/**
 * The deadline a job is inserted with. Relative: counted from when it becomes runnable if it is
 * waiting or delayed; none while blocked; as given in any other state (a row copied as it was).
 * Absolute: as given.
 */
export function insertDeadline(job: Pick<Job, "state" | "runAt" | "createdAt" | "expiresAt"> & { expireAfterMs?: number | null }): number | null {
  if (job.expireAfterMs === null || job.expireAfterMs === undefined) return job.expiresAt ?? null;
  if (job.state === "blocked") return null;
  const from = runnableAtInsert(job);
  return from === null ? (job.expiresAt ?? null) : from + job.expireAfterMs;
}

/** A deadline given with a retry: relative (expireAfterMs), absolute (expiresAt), or none (both null). */
export interface RetryDeadline {
  expireAfterMs: number | null;
  expiresAt: number | null;
}

/**
 * The deadline a retried job (dead, cancelled or expired) comes back with. One given with the
 * retry replaces the job's own (checked: ValidationError). Otherwise the job keeps its own: a
 * relative one counts again from when the job becomes runnable (retriedExpiresAt); an absolute one
 * is kept while it is still ahead, and once it has passed the retry is refused (ConflictError),
 * since the job could only expire again.
 */
export function retryDeadline(job: Pick<Job, "id" | "expireAfterMs" | "expiresAt">, given: RetryDeadline | undefined, now: number): RetryDeadline {
  if (given) {
    if (given.expireAfterMs !== null && given.expiresAt !== null) throw new ValidationError("give expireAfterMs or expiresAt, not both");
    if (given.expireAfterMs !== null && (!Number.isSafeInteger(given.expireAfterMs) || given.expireAfterMs < 1)) throw new ValidationError("expireAfterMs must be a positive integer");
    if (given.expiresAt !== null && (!Number.isSafeInteger(given.expiresAt) || given.expiresAt <= now)) throw new ValidationError("expiresAt must be later than now");
    return given;
  }
  if (job.expireAfterMs !== null) return { expireAfterMs: job.expireAfterMs, expiresAt: null };
  if (job.expiresAt !== null && job.expiresAt <= now) throw new ConflictError(retryDeadlinePassed(job.id, job.expiresAt));
  return { expireAfterMs: null, expiresAt: job.expiresAt };
}

/** The expires_at a retried job is stored with: a relative deadline from now if it comes back waiting, none while blocked. */
export function retriedExpiresAt(d: RetryDeadline, state: JobState, now: number): number | null {
  if (d.expireAfterMs === null) return d.expiresAt;
  return state === "waiting" ? now + d.expireAfterMs : null;
}

/**
 * A job as the stores insert it: checked (checkStorable), and with the deadline it must have in
 * its state (insertDeadline), so no caller can insert a runnable job without it.
 */
export function storableJob<J extends Unscoped<Job>>(job: J): J {
  checkStorable(job);
  return { ...job, expireAfterMs: job.expireAfterMs ?? null, expiresAt: insertDeadline(job) };
}

// ---------------------------------------------------------------------------------------------
// Dependencies: the child check

/** A job's dependency with its current state; `state` is null for one that was deleted. */
export interface ParentState {
  id: string;
  onFailure: FailurePolicy;
  state: JobState | null;
  lastError: string | null;
}

/**
 * What the child check decides for a blocked job, from its dependencies' current states:
 * - cancel: a dependency was deleted, or a `fail` dependency ended dead or cancelled. A deleted
 *   dependency ends the job whatever its policy: it must never run without it.
 * - stay: some dependency is unfinished.
 * - release: every dependency has settled.
 */
export type ChildDecision =
  | { action: "cancel"; dependency: ParentState; error: string; event: Json }
  | { action: "stay" }
  | { action: "release" };

export function decideChild(parents: ParentState[]): ChildDecision {
  const failed =
    parents.find((p) => p.state === null) ?? parents.find((p) => p.onFailure === "fail" && FAILED_STATES.includes(p.state!));
  if (failed) {
    return {
      action: "cancel",
      dependency: failed,
      error: dependencyFailedError(failed),
      event: { previousState: "blocked", dependencyId: failed.id, dependencyState: failed.state ?? "deleted" },
    };
  }
  if (parents.some((p) => UNFINISHED_STATES.includes(p.state!))) return { action: "stay" };
  return { action: "release" };
}

/**
 * How a blocked job whose dependencies have all settled is released at `now`:
 * - Its run_at becomes `now`, unless it is later: the queue orders by run_at, and queue lag and
 *   wait time are measured from it, so time spent blocked must not count as time spent waiting.
 * - It is `delayed` only if it was given a later run time, meaning a run_at after the moment it
 *   became blocked (`blockedSince`) that is still ahead. Otherwise it is `waiting`. Comparing with
 *   `now` alone is not enough: `now` comes from the process making the change, which may read its
 *   clock before the job's own creation time was read by another process (or on another host),
 *   and a job that was due when it was created must not wait for the promoter because of that.
 */
export function decideRelease(runAt: number, blockedSince: number, now: number): { state: "waiting" | "delayed"; runAt: number } {
  const later = runAt > blockedSince && runAt > now;
  return { state: later ? "delayed" : "waiting", runAt: Math.max(runAt, now) };
}

/** The last error of a job cancelled because of `failed`. */
export function dependencyFailedError(failed: Pick<ParentState, "id" | "state" | "lastError">): string {
  if (failed.state === null) return `dependency ${failed.id} no longer exists`;
  // The dependency's error may predate NUL replacement (a row written by an older version).
  if (failed.state === "dead") return `dependency ${failed.id} is dead${failed.lastError === null ? "" : `: ${withoutNul(failed.lastError)}`}`;
  if (failed.state === "expired") return `dependency ${failed.id} expired before it started`;
  return `dependency ${failed.id} was cancelled`;
}

// ---------------------------------------------------------------------------------------------
// What every backend refuses to store, or stores changed

/**
 * Throws a ValidationError for a job no backend can store. Conveyor refuses these requests
 * first; this keeps every store consistent for callers that use one directly.
 */
export function checkStorable(job: Pick<Job, "id" | "uniqueKey"> & { expireAfterMs?: number | null }): void {
  if (job.uniqueKey?.includes("\0")) throw new ValidationError(`job ${job.id}: uniqueKey must not contain NUL characters`);
  const rel = job.expireAfterMs;
  if (rel !== null && rel !== undefined && (!Number.isSafeInteger(rel) || rel < 1)) throw new ValidationError(`job ${job.id}: expireAfterMs must be a positive integer or null`);
}

/** Throws a ValidationError for a claim no backend can store (a worker id with NUL). */
export function checkClaim(params: Pick<ClaimParams, "workerId"> & Partial<Pick<ClaimParams, "queues">>): void {
  if (params.workerId.includes("\0")) throw new ValidationError("workerId must not contain NUL characters");
  // Each queue costs a lock (PostgreSQL) and a settings read inside the claim's transaction.
  if (params.queues && params.queues.length > MAX_CLAIM_QUEUES) throw new ValidationError(`a claim can name at most ${MAX_CLAIM_QUEUES} queues`);
}

/** Error text as it is stored: NUL replaced with U+FFFD, and at most MAX_ERROR_BYTES long. */
export const errorText = storedErrorText;

// ---------------------------------------------------------------------------------------------
// Flows

/** A flow's jobs summarised: the smallest dead and cancelled job ids, and how many have not completed. */
export interface FlowSummary {
  deadId: string | null;
  /** The smallest id of a job that is cancelled or expired (the stores count both: see decideFlowVerdict). */
  cancelledId: string | null;
  notCompleted: number;
}

export type FlowVerdict = Pick<FlowOutcome, "event" | "reason" | "jobId">;

/**
 * flow.failed as soon as a job is dead (reason "dead") or cancelled (reason "cancelled"),
 * flow.completed once every job has completed; otherwise no verdict yet. An expired job counts as
 * cancelled (the verdict table's reasons are dead and cancelled only), and the verdict's jobId
 * names it, so the cause is there to see.
 */
export function decideFlowVerdict(summary: FlowSummary): FlowVerdict | undefined {
  if (summary.deadId !== null) return { event: "flow.failed", reason: "dead", jobId: summary.deadId };
  if (summary.cancelledId !== null) return { event: "flow.failed", reason: "cancelled", jobId: summary.cancelledId };
  if (summary.notCompleted === 0) return { event: "flow.completed", reason: null, jobId: null };
  return undefined;
}

/**
 * Check that a flow is one before anything is stored: every job belongs to it, keys are present
 * and unique, and `jobs` is in dependency order (each edge between flow jobs points to an earlier
 * job), which also rules out cycles. Throws a ValidationError.
 */
export function checkFlow(flow: NewFlow): void {
  const position = new Map<string, number>();
  const keys = new Set<string>();
  flow.jobs.forEach((job, i) => {
    if (job.flowId !== flow.id) throw new ValidationError(`job ${job.id} does not belong to flow ${flow.id}`);
    if (job.flowKey === null || keys.has(job.flowKey)) throw new ValidationError(`flow keys must be present and unique (${job.flowKey})`);
    keys.add(job.flowKey);
    position.set(job.id, i);
  });
  for (const d of flow.dependencies) {
    const child = position.get(d.childId);
    if (child === undefined) throw new ValidationError(`dependency of ${d.childId}, which is not in flow ${flow.id}`);
    const parent = position.get(d.parentId);
    // An edge to a later (or the same) job means the order isn't a topological one, which
    // is always the case when there is a cycle.
    if (parent !== undefined && parent >= child) {
      throw new ValidationError(`flow jobs are not in dependency order: ${d.childId} depends on ${d.parentId}`);
    }
  }
}

// ---------------------------------------------------------------------------------------------
// Events: what each change records
//
// Every store method that changes jobs or queues describes what it did as a Transition and writes
// eventsFor(transition) in the same transaction, after the rows it changed (so a job's events are
// always written while the transaction holds that job's row). The same list is returned to the
// caller, which publishes it on the EventBus after commit: one function decides both.

/** What a job transition changed, as the store knows it at the end of its transaction. */
interface Changed {
  job: Job;
  from: JobState;
  dependents: JobTransition[];
  flowOutcomes: FlowOutcome[];
}

export type Transition =
  /** Jobs inserted (insertJob, insertJobs, insertFlow), and those settled in the same transaction. */
  | { kind: "insert"; inserted: Job[]; settled: JobTransition[]; firedSchedule?: string }
  | { kind: "claim"; job: Job; workerId: string; at: number }
  | ({ kind: "complete"; at: number } & Changed)
  /** Broker.fail with attempts left: the attempt failed and the job waits for its retry. */
  | { kind: "retry-scheduled"; job: Job; error: string; delayMs: number; at: number }
  /** Broker.fail without attempts left (or unrecoverable). */
  | ({ kind: "dead"; error: string; at: number } & Changed)
  /** The reaper ended an expired lease: a failed attempt, retried after `delayMs` or (null) dead. */
  | ({ kind: "reaped"; error: string; delayMs: number | null; at: number } & Changed)
  | ({ kind: "cancel"; at: number } & Changed)
  | { kind: "cancel-flow"; jobs: JobTransition[]; dependents: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  /** A dead or cancelled job requeued (Conveyor.retry). */
  | ({ kind: "retry"; at: number } & Changed)
  | { kind: "release"; job: Job; workerId: string | null; at: number }
  | { kind: "promote"; jobs: Job[]; at: number }
  /** Waiting or delayed jobs whose deadline passed (expireOverdue), then their dependents and the verdicts those decided. */
  | { kind: "expire"; jobs: JobTransition[]; dependents: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  | { kind: "reconcile"; jobs: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  | { kind: "schedule-fire"; scheduleId: string; job: Job; at: number }
  | { kind: "queue-update"; tenantId: TenantId; before: QueueSettings | undefined; after: QueueSettings; patch: QueuePatch; at: number };

/** The events a transition records, in order. Pure: the stores call it inside their transactions. */
export function eventsFor(t: Transition): DomainEvent[] {
  switch (t.kind) {
    case "insert": {
      const out: DomainEvent[] = [];
      for (const job of t.inserted) {
        out.push({ type: "job.enqueued", job, from: null, cause: null, at: job.createdAt });
        if (t.firedSchedule !== undefined && job.scheduleId === t.firedSchedule) {
          out.push({ type: "schedule.fired", scheduleId: t.firedSchedule, job, at: job.createdAt });
        }
      }
      // Settled in the insert's transaction, at the jobs' own time (settleChild's `now`).
      return [...out, ...t.settled.flatMap((d) => dependentEvents([d], d.job.updatedAt))];
    }
    case "claim":
      return [{ type: "job.claimed", job: t.job, from: "waiting", cause: null, workerId: t.workerId, at: t.at }];
    case "complete":
      return [{ type: "job.completed", job: t.job, from: t.from, cause: null, at: t.at }, ...consequences(t, t.at)];
    case "retry-scheduled":
      return [
        { type: "job.failed", job: t.job, from: "active", cause: null, error: t.error, at: t.at },
        { type: "job.retrying", job: t.job, from: "active", cause: null, error: t.error, delayMs: t.delayMs, at: t.at },
      ];
    case "dead":
      return [
        { type: "job.failed", job: t.job, from: t.from, cause: null, error: t.error, at: t.at },
        { type: "job.dead", job: t.job, from: t.from, cause: null, error: t.error, at: t.at },
        ...consequences(t, t.at),
      ];
    case "reaped": {
      const base = { job: t.job, from: t.from, cause: null, at: t.at };
      return [
        { type: "job.reaped", ...base },
        { type: "job.failed", ...base, error: t.error },
        t.delayMs === null ? { type: "job.dead", ...base, error: t.error } : { type: "job.retrying", ...base, error: t.error, delayMs: t.delayMs },
        ...consequences(t, t.at),
      ];
    }
    case "cancel":
      return [{ type: "job.cancelled", job: t.job, from: t.from, cause: null, at: t.at }, ...consequences(t, t.at)];
    case "cancel-flow":
      return [
        ...t.jobs.map((c): DomainEvent => ({ type: "job.cancelled", job: c.job, from: c.from, cause: null, at: t.at })),
        ...consequences(t, t.at),
      ];
    case "retry":
      return [{ type: "job.enqueued", job: t.job, from: t.from, cause: null, at: t.at }, ...consequences(t, t.at)];
    case "release":
      return [{ type: "job.released", job: t.job, from: "active", cause: null, workerId: t.workerId, at: t.at }];
    case "promote":
      return t.jobs.map((job) => ({ type: "job.promoted", job, from: "delayed", cause: null, at: t.at }));
    case "expire":
      return [
        ...t.jobs.map((e): DomainEvent => ({ type: "job.expired", job: e.job, from: e.from, cause: null, at: t.at })),
        ...consequences(t, t.at),
      ];
    case "reconcile":
      return [...dependentEvents(t.jobs, t.at), ...flowEvents(t.flowOutcomes)];
    case "schedule-fire":
      return [
        { type: "job.enqueued", job: t.job, from: null, cause: null, at: t.at },
        { type: "schedule.fired", scheduleId: t.scheduleId, job: t.job, at: t.at },
      ];
    case "queue-update": {
      const was = t.before?.paused ?? false;
      if (t.patch.paused === undefined || t.after.paused === was) return [];
      return [{ type: t.after.paused ? "queue.paused" : "queue.resumed", queue: t.after.name, tenantId: t.tenantId, at: t.at }];
    }
  }
}

/** Dependents a change settled or brought back, then the flow verdicts it recorded. */
function consequences(t: { dependents: JobTransition[]; flowOutcomes: FlowOutcome[] }, at: number): DomainEvent[] {
  return [...dependentEvents(t.dependents, at), ...flowEvents(t.flowOutcomes)];
}

/**
 * A dependent's change: cancelled by its dependency, released from blocked (unblocked, after
 * `blockedMs`, 0 if the store didn't say), or brought back by a retry of its dependency (enqueued).
 */
function dependentEvents(ts: JobTransition[], at: number): DomainEvent[] {
  return ts.map(({ job, from, cause, blockedMs }): DomainEvent => {
    if (job.state === "cancelled") return { type: "job.cancelled", job, from, cause, at };
    if (from === "blocked") return { type: "job.unblocked", job, from, cause, blockedMs: blockedMs ?? 0, at };
    return { type: "job.enqueued", job, from, cause, at };
  });
}

function flowEvents(outcomes: FlowOutcome[]): DomainEvent[] {
  return outcomes.map((outcome) => ({ type: outcome.event, outcome, at: outcome.at }));
}

/** The columns of an event's row in the `events` table. */
export interface EventRow {
  type: string;
  jobId: string | null;
  queue: string | null;
  flowId: string | null;
  /** Events with the same key must be handled in log order (webhook deliveries, later). */
  orderKey: string;
  /** JSON text. */
  data: string;
  /** The job's trace context, for job events and schedule.fired; null otherwise. */
  traceparent: string | null;
  at: number;
}

/**
 * A job as events show it: everything but its payload (large, and the producer's business), its
 * lease token (a secret that lets its holder complete the job), and its result except in
 * job.completed; its deadline (expiresAt, expireAfterMs) only if it has one.
 */
export function jobSnapshot(job: Job, withResult: boolean): Json {
  const { payload: _payload, leaseToken: _token, result, backoff, expiresAt, expireAfterMs, ...rest } = job;
  // The deadline only for a job that has one: a job without looks as it did before deadlines.
  const deadline = { ...(expiresAt !== null ? { expiresAt } : {}), ...(expireAfterMs !== null ? { expireAfterMs } : {}) };
  return { ...rest, ...deadline, backoff: backoff as Json, ...(withResult ? { result } : {}) } as Json;
}

export function eventRow(e: DomainEvent): EventRow {
  switch (e.type) {
    case "queue.paused":
    case "queue.resumed":
      return { type: e.type, jobId: null, queue: e.queue, flowId: null, orderKey: `queue:${e.queue}`, data: JSON.stringify({ queue: e.queue }), traceparent: null, at: e.at };
    case "schedule.fired":
      return {
        type: e.type,
        jobId: e.job.id,
        queue: e.job.queue,
        flowId: e.job.flowId,
        orderKey: `schedule:${e.scheduleId}`,
        data: JSON.stringify({ scheduleId: e.scheduleId, jobId: e.job.id }),
        traceparent: e.job.traceparent ?? null,
        at: e.at,
      };
    case "flow.completed":
    case "flow.failed": {
      const { dispatchedAt: _d, ...outcome } = e.outcome;
      return { type: e.type, jobId: e.outcome.jobId, queue: null, flowId: e.outcome.flowId, orderKey: `flow:${e.outcome.flowId}`, data: JSON.stringify(outcome), traceparent: null, at: e.at };
    }
    default: {
      const { type, job, from, cause, at } = e;
      const data = { job: jobSnapshot(job, type === "job.completed"), from, cause, ...jobEventExtras(e) };
      return { type, jobId: job.id, queue: job.queue, flowId: job.flowId, orderKey: `job:${job.id}`, data: JSON.stringify(data), traceparent: job.traceparent ?? null, at };
    }
  }
}

/** What a job event adds to the job, by type (named, so nothing else can slip into the log). */
function jobEventExtras(e: JobDomainEvent): Record<string, Json> {
  switch (e.type) {
    case "job.claimed":
    case "job.released":
      return { workerId: e.workerId };
    case "job.failed":
    case "job.dead":
      return { error: e.error };
    case "job.retrying":
      return { error: e.error, delayMs: e.delayMs };
    case "job.unblocked":
      return { blockedMs: e.blockedMs };
    default:
      return {};
  }
}

export function toStoredEvent(r: Row): StoredEvent {
  return {
    tenantId: tenantOf(r),
    id: n(r.id),
    position: nn(r.position),
    uid: s(r.uid),
    type: s(r.type),
    jobId: sn(r.job_id),
    queue: sn(r.queue),
    flowId: sn(r.flow_id),
    orderKey: s(r.order_key),
    data: safeParse<Json>(r.data as string, null),
    traceparent: sn(r.traceparent),
    at: n(r.at),
  };
}

export function toConsumer(r: Row): EventConsumer {
  return { tenantId: (r.tenant_id === undefined || r.tenant_id === null ? "" : s(r.tenant_id)) as EventConsumer["tenantId"], name: s(r.name), position: n(r.position), updatedAt: n(r.updated_at) };
}

/**
 * A consumer's handler runs inside the store's transaction, so it must be synchronous: a promise
 * would be settled after the transaction (with the cursor moved and nothing written).
 */
export function checkSynchronous<T>(result: T): T {
  if (typeof (result as { then?: unknown } | null)?.then === "function") {
    throw new TypeError("an event consumer's handler must be synchronous: it runs inside the store's transaction");
  }
  return result;
}

/** Thrown when an event would be written outside the transaction that makes its change. */
export class EventOutsideTransactionError extends Error {
  constructor() {
    super("events must be written inside the transaction that makes their change (a bug in the store)");
    this.name = "EventOutsideTransactionError";
  }
}

// ---------------------------------------------------------------------------------------------
// Queue settings

/** A queue's settings when none are stored: no limits, not paused. */
export function defaultQueue(name: string, now: number): QueueSettings {
  return { name, paused: false, concurrency: 0, rateLimitMax: 0, rateLimitIntervalMs: 0, defaultMaxAttempts: 3, createdAt: now, updatedAt: now };
}

/** The settings columns, by field, that updateQueue can write. */
export const QUEUE_COLUMNS: Record<keyof QueuePatch, string> = {
  paused: "paused",
  concurrency: "concurrency",
  rateLimitMax: "rate_limit_max",
  rateLimitIntervalMs: "rate_limit_interval_ms",
  defaultMaxAttempts: "default_max_attempts",
  defaultExpireAfterMs: "default_expire_after_ms",
};

/**
 * `current` with `patch` applied, checked. Called by updateQueue inside its transaction, with
 * the current settings read under its lock, so a check that compares two settings (a rate limit
 * needs its interval) sees the values it will be stored with. Throws a ValidationError.
 */
export function mergeQueueSettings(current: QueueSettings, patch: QueuePatch, now: number): QueueSettings {
  for (const key of Object.keys(patch)) {
    if (!(key in QUEUE_COLUMNS)) throw new ValidationError(`unknown queue setting ${key}`);
  }
  const defined = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
  const next: QueueSettings = { ...current, ...defined, updatedAt: now };
  // Whole numbers only: a fractional concurrency or rate limit has no meaning, and every
  // backend stores these in integer columns. 0 means "no limit" for the first three.
  for (const key of ["concurrency", "rateLimitMax", "rateLimitIntervalMs"] as const) {
    if (!Number.isSafeInteger(next[key]) || next[key] < 0) throw new ValidationError(`${key} must be a non-negative integer`);
  }
  if (!Number.isSafeInteger(next.defaultMaxAttempts) || next.defaultMaxAttempts < 1) {
    throw new ValidationError("defaultMaxAttempts must be a positive integer");
  }
  // 0: no default deadline (the field is then left out). At most 100 years, like every delay.
  const deadline = next.defaultExpireAfterMs ?? 0;
  if (!Number.isSafeInteger(deadline) || deadline < 0 || deadline > MAX_DEADLINE_MS) {
    throw new ValidationError(`defaultExpireAfterMs must be an integer from 0 to ${MAX_DEADLINE_MS}`);
  }
  if (deadline === 0) delete next.defaultExpireAfterMs;
  if (next.rateLimitMax > 0 && next.rateLimitIntervalMs === 0) {
    throw new ValidationError("rateLimitIntervalMs is required when rateLimitMax is set");
  }
  if (typeof next.paused !== "boolean") throw new ValidationError("paused must be true or false");
  return next;
}

/** The patched fields that are set (undefined means "leave it"). */
export function patchedKeys(patch: QueuePatch): (keyof QueuePatch)[] {
  return (Object.keys(QUEUE_COLUMNS) as (keyof QueuePatch)[]).filter((k) => patch[k] !== undefined);
}

// ---------------------------------------------------------------------------------------------
// Error texts

export const dependencyNotFound = (parentId: string) => `dependency ${parentId} not found`;

export const dependencyAlreadyFailed = (parentId: string, state: JobState) => `dependency ${parentId} is already ${state}`;

export function retryMissingDependencies(jobId: string, missing: string[]): string {
  return missing.length === 1
    ? `job ${jobId} can't be retried: its dependency ${missing[0]} no longer exists`
    : `job ${jobId} can't be retried: its dependencies ${missing.join(", ")} no longer exist`;
}

export const retryFailedDependency = (failed: Pick<ParentState, "id" | "state">) => `dependency ${failed.id} is ${failed.state}; retry it first`;

export const retryDeadlinePassed = (jobId: string, expiresAt: number) =>
  `job ${jobId} can't be retried: its deadline (${new Date(expiresAt).toISOString()}) has passed; give a new expireAfterMs or expiresAt with the retry`;

export const retryKeyHeld = (jobId: string, holderId: string, uniqueKey: string) =>
  `job ${jobId} cannot be retried: job ${holderId} with the same unique key "${uniqueKey}" is unfinished`;

// ---------------------------------------------------------------------------------------------
// Rows

/** A row as a driver returns it. Integers may come back as numbers, bigints or strings. */
export type Row = Record<string, unknown>;

const n = (v: unknown): number => Number(v);
const nn = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v));
const s = (v: unknown): string => String(v);
const sn = (v: unknown): string | null => (v === null || v === undefined ? null : String(v));
/** A boolean column: 1/0 in SQLite, true/false in databases with a boolean type. */
const flag = (v: unknown): boolean => v === true || Number(v) === 1;

export const str = s;
export const strOrNull = sn;

export function toJob(r: Row): Job {
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    queue: s(r.queue),
    name: s(r.name),
    payload: safeParse<Json>(r.payload as string, null),
    state: s(r.state) as JobState,
    priority: n(r.priority),
    attempts: n(r.attempts),
    maxAttempts: n(r.max_attempts),
    backoff: safeParse<BackoffStrategy | null>(r.backoff as string | null, null),
    timeoutMs: n(r.timeout_ms),
    runAt: n(r.run_at),
    expiresAt: nn(r.expires_at),
    expireAfterMs: nn(r.expire_after_ms),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
    startedAt: nn(r.started_at),
    finishedAt: nn(r.finished_at),
    workerId: sn(r.worker_id),
    leaseToken: sn(r.lease_token),
    leaseExpiresAt: nn(r.lease_expires_at),
    progress: n(r.progress),
    result: safeParse<Json | null>(r.result as string | null, null),
    lastError: sn(r.last_error),
    uniqueKey: sn(r.unique_key),
    scheduleId: sn(r.schedule_id),
    flowId: sn(r.flow_id),
    flowKey: sn(r.flow_key),
    terminatedBy: sn(r.terminated_by),
    traceparent: sn(r.traceparent),
  };
}

export function toParentState(r: Row): ParentState {
  return {
    id: s(r.parent_id),
    onFailure: s(r.on_failure) as FailurePolicy,
    state: sn(r.state) as JobState | null,
    lastError: sn(r.last_error),
  };
}

export function toJobEvent(r: Row): JobEvent {
  return {
    id: Number(r.id),
    jobId: String(r.job_id),
    type: String(r.type),
    data: safeParse<Json | null>(r.data as string | null, null),
    at: Number(r.at),
  };
}

export function toFlowOutcome(r: Row): FlowOutcome {
  return {
    tenantId: tenantOf(r),
    flowId: s(r.flow_id),
    event: s(r.event) as FlowOutcome["event"],
    reason: sn(r.reason) as FlowOutcome["reason"],
    jobId: sn(r.job_id),
    at: n(r.at),
    dispatchedAt: nn(r.dispatched_at),
  };
}

export function toQueue(r: Row): QueueSettings {
  return {
    name: s(r.name),
    paused: flag(r.paused),
    concurrency: n(r.concurrency),
    rateLimitMax: n(r.rate_limit_max),
    rateLimitIntervalMs: n(r.rate_limit_interval_ms),
    defaultMaxAttempts: n(r.default_max_attempts),
    // Only when the queue has one: a queue without looks as it did before deadlines.
    ...(Number(r.default_expire_after_ms ?? 0) > 0 ? { defaultExpireAfterMs: n(r.default_expire_after_ms) } : {}),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
  };
}

/** The column of each schedule field that updateSchedule can change. */
export const SCHEDULE_COLUMNS: Record<keyof SchedulePatch, string> = {
  name: "name",
  queue: "queue",
  jobName: "job_name",
  payload: "payload",
  cron: "cron",
  timezone: "timezone",
  enabled: "enabled",
  overlap: "overlap",
  nextRunAt: "next_run_at",
  lastRunAt: "last_run_at",
  lastJobId: "last_job_id",
  updatedAt: "updated_at",
};

export function toSchedule(r: Row): Schedule {
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    name: s(r.name),
    queue: s(r.queue),
    jobName: s(r.job_name),
    payload: safeParse<Json>(r.payload as string, null),
    cron: s(r.cron),
    timezone: s(r.timezone),
    enabled: flag(r.enabled),
    overlap: s(r.overlap) as Schedule["overlap"],
    nextRunAt: n(r.next_run_at),
    lastRunAt: nn(r.last_run_at),
    lastJobId: sn(r.last_job_id),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
  };
}

export function toWebhook(r: Row): Webhook {
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    url: s(r.url),
    secret: s(r.secret),
    events: safeParse<string[]>(r.events as string, []),
    queues: safeParse<string[]>(r.queues as string, []),
    enabled: flag(r.enabled),
    createdAt: n(r.created_at),
    previousSecret: sn(r.previous_secret),
    previousSecretExpiresAt: nn(r.previous_secret_expires_at),
  };
}

export function toDelivery(r: Row): WebhookDelivery {
  return {
    id: s(r.id),
    webhookId: s(r.webhook_id),
    event: s(r.event),
    body: s(r.body),
    status: s(r.status) as WebhookDelivery["status"],
    eventUid: sn(r.event_uid),
    orderKey: sn(r.order_key),
    seq: nn(r.seq),
    traceparent: sn(r.traceparent),
    attempts: n(r.attempts),
    lastStatusCode: nn(r.last_status_code),
    lastError: sn(r.last_error),
    nextAttemptAt: nn(r.next_attempt_at),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
  };
}

export function toToken(r: Row): ApiToken {
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    name: s(r.name),
    hash: s(r.hash),
    scopes: safeParse<Scope[]>(r.scopes as string, []),
    createdAt: n(r.created_at),
    lastUsedAt: nn(r.last_used_at),
    revokedAt: nn(r.revoked_at),
    expiresAt: nn(r.expires_at),
    replacedBy: sn(r.replaced_by),
  };
}

/** A row of findCredential's statement. */
export function toCredential(r: Row): Credential {
  if (r.kind === "system") return { kind: "system", token: toSystemToken(r) };
  return { kind: "tenant", token: toToken(r), tenantStatus: r.tenant_status == null ? null : (s(r.tenant_status) as TenantStatus) };
}

export function toSystemToken(r: Row): SystemToken {
  return {
    id: s(r.id),
    name: s(r.name),
    hash: s(r.hash),
    createdAt: n(r.created_at),
    lastUsedAt: nn(r.last_used_at),
    revokedAt: nn(r.revoked_at),
    expiresAt: nn(r.expires_at),
  };
}

// ---------------------------------------------------------------------------------------------
// Tenants

/** A row's tenant. Every tenant-scoped row has one; a row without it is a bug, refused loudly. */
export function tenantOf(r: Row): TenantId {
  if (typeof r.tenant_id !== "string" || r.tenant_id === "") throw new Error("row has no tenant_id");
  return r.tenant_id as TenantId;
}

/**
 * Throws unless a row handed to a tenant's store is that tenant's (or has no tenant, and so gets
 * the store's). A row of another tenant reaching a store is a bug in the caller: refused, loudly.
 */
export function checkOwnTenant(row: { tenantId?: TenantId }, tenant: TenantId, what: string): void {
  if (row.tenantId !== undefined && row.tenantId !== tenant) {
    throw new Error(`${what} belongs to tenant ${row.tenantId}, not ${tenant}`);
  }
}


export function toTenant(r: Row): Tenant {
  return { id: s(r.id) as TenantId, name: s(r.name), status: s(r.status) as TenantStatus, createdAt: n(r.created_at), updatedAt: n(r.updated_at), quotas: toQuotas(r) };
}

/** Each quota's column in tenants. */
export const QUOTA_COLUMNS: Record<QuotaName, string> = {
  maxUnfinishedJobs: "max_unfinished_jobs",
  maxSchedules: "max_schedules",
  maxWebhooks: "max_webhooks",
  maxTokens: "max_tokens",
  maxEnqueuePerMinute: "max_enqueue_per_minute",
};
/** The quota columns, for a SELECT list. */
export const QUOTA_SELECT = QUOTA_NAMES.map((q) => QUOTA_COLUMNS[q]).join(", ");

export function toQuotas(r: Row): TenantQuotas {
  return Object.fromEntries(QUOTA_NAMES.map((q) => [q, nn(r[QUOTA_COLUMNS[q]])])) as unknown as TenantQuotas;
}

/** Checked quota values: each a whole number from 0, or null (unlimited). */
export function checkQuotas(quotas: Partial<TenantQuotas>): void {
  for (const [k, v] of Object.entries(quotas)) {
    if (!QUOTA_NAMES.includes(k as QuotaName)) throw new ValidationError(`unknown quota ${k}; use ${QUOTA_NAMES.join(", ")}`);
    if (v !== null && !(Number.isSafeInteger(v) && (v as number) >= 0)) throw new ValidationError(`${k} must be a whole number from 0, or null (unlimited)`);
  }
}

/**
 * The quotas a write is held to: `limited` are those set among `names`. A count above a limit
 * (after the write, in its transaction) fails it with QuotaExceededError.
 */
export function limitedQuotas(q: TenantQuotas, names: QuotaName[]): QuotaName[] {
  return names.filter((name) => q[name] !== null);
}

export function overQuota(name: QuotaName, limit: number, count: number): void {
  if (count > limit) throw new QuotaExceededError(name, limit);
}

/** How far back the enqueue rate looks. */
export const ENQUEUE_RATE_WINDOW_MS = 60_000;

export function toAuditEntry(r: Row): AuditEntry {
  return {
    id: String(r.id),
    tenantId: s(r.tenant_id) as TenantId,
    actor: { kind: s(r.actor_kind) as AuditActorKind, tokenId: sn(r.token_id) },
    action: s(r.action) as AuditAction,
    targetId: s(r.target_id),
    at: n(r.at),
    requestId: sn(r.request_id),
    // Only the actions that record values have details: the others look as they always have.
    ...(r.details === null || r.details === undefined ? {} : { details: safeParse<Json>(r.details as string, null) }),
  };
}

/**
 * The usage view's deadline counts from counts made up to USAGE_COUNT_CAP + 1: each only when
 * there are some, at most the cap, and deadlineCountsCapped when one went past it.
 */
export function deadlineUsageOf(expired: number, withDeadline: number): Pick<TenantUsage, "expiredJobs" | "jobsWithDeadline" | "deadlineCountsCapped"> {
  const capped = expired > USAGE_COUNT_CAP || withDeadline > USAGE_COUNT_CAP;
  return {
    ...(expired > 0 ? { expiredJobs: Math.min(expired, USAGE_COUNT_CAP) } : {}),
    ...(withDeadline > 0 ? { jobsWithDeadline: Math.min(withDeadline, USAGE_COUNT_CAP) } : {}),
    ...(capped ? { deadlineCountsCapped: true as const } : {}),
  };
}

/** An audit entry's details as stored (JSON text), or null. */
export const auditDetails = (a: AuditInput): string | null => (a.details === undefined ? null : JSON.stringify(a.details));

/**
 * The audit entry updateQueue writes with a change: `audit` as given, with the default deadline's
 * old and new value when the patch sets it; none (undefined) when the patch sets only the default
 * deadline and leaves it as it was (a no-op).
 */
export function queueUpdateAudit(audit: AuditInput | undefined, before: QueueSettings | undefined, after: QueueSettings, patch: QueuePatch): AuditInput | undefined {
  if (!audit || patch.defaultExpireAfterMs === undefined) return audit;
  const from = before?.defaultExpireAfterMs ?? 0;
  const to = after.defaultExpireAfterMs ?? 0;
  if (from === to && patchedKeys(patch).length === 1) return undefined;
  return { ...audit, details: { defaultExpireAfterMs: { from, to } } };
}

/** The audit entry of a retry given a new deadline: `audit` with the job's deadline before and after. */
export function retryAudit(audit: AuditInput, before: Pick<Job, "expireAfterMs" | "expiresAt">, after: Pick<Job, "expireAfterMs" | "expiresAt">): AuditInput {
  return { ...audit, details: { from: { expireAfterMs: before.expireAfterMs, expiresAt: before.expiresAt }, to: { expireAfterMs: after.expireAfterMs, expiresAt: after.expiresAt } } };
}

/** An audit cursor (an entry's id) as a number; ValidationError if it isn't one. */
export function auditCursor(cursor: string | undefined): number | undefined {
  if (cursor === undefined) return undefined;
  if (!/^\d{1,15}$/.test(cursor)) throw new ValidationError("invalid cursor");
  return Number(cursor);
}
