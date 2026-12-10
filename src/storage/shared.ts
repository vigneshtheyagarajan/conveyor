// Logic every Store backend shares: the decisions a store makes inside its transactions, the
// texts of the errors it stores or throws, and the mapping of database rows to Conveyor's types.
// Nothing here touches a database, so two backends can't drift apart on what they decide; they
// differ only in how they read, lock and write.
import { ConflictError, LimitExceededError, QuotaExceededError, ValidationError } from "../core/errors.js";
import type {
  Unscoped,
  ApiToken,
  Batch,
  BatchCallback,
  BatchEventName,
  BatchOutcome,
  BatchState,
  FailurePolicy,
  FlowOutcome,
  GroupLimit,
  GroupGauge,
  HeldGroup,
  Job,
  JobEvent,
  JobState,
  ArchivedJob,
  ArchiveReason,
  QueueRetention,
  QueueSettings,
  RetainedState,
  FinishedGroupState,
  Schedule,
  Scope,
  SystemToken,
  Webhook,
  WebhookDelivery,
  AuditAction,
  AuditActorKind,
  AuditEntry,
  AuditChanges,
  BreakerChange,
  BreakerSettings,
  BreakerState,
  BreakerStatus,
  BreakerView,
  GroupStatus,
  NewWorker,
  Page,
  WorkerRecord,
  WorkerStatus,
  StoredBreakerState,
} from "../core/types.js";
import { BREAKER_CONTROLS, BULK_SKIP_REASONS, FINISHED_BATCH_STATES, JOB_STATES, MAX_BULK_BATCH, MAX_PREVIEW_SAMPLE, MAX_TAG_CHANGES_PER_JOB, MAX_TAGS, PREVIEW_COUNT_CAP, RETAINED_STATES, TAG_MATCHES, TERMINAL_STATES, UNFINISHED_STATES, type AuditActor, type AuditInput, type BulkAction, type BulkFilter, type BulkSkips, type JobFilter, type TagMatch } from "../core/types.js";
import { bulkSamples, labelledSamples, METRICS, type FoldedMetric, type MetricSample } from "../metrics/fold.js";
import { BREAKER_KEYS, mergeBreakerSettings } from "../core/breaker.js";
import type { DomainEvent, JobDomainEvent, WorkerReleaseReason } from "../core/events.js";
import type { BackoffStrategy } from "../util/backoff.js";
import { safeParse, type Json } from "../util/json.js";
import { storedErrorText, withoutNul } from "../util/text.js";
import { DEFAULTED_QUOTAS, JOB_LOG_CAP_NAMES, QUOTA_NAMES, USAGE_COUNT_CAP, type DefaultedQuota, type JobLogCapName, type QuotaDefaults, type QuotaName, type Tenant, type TenantId, type TenantJobLogCaps, type TenantQuotas, type TenantStatus, type TenantUsage } from "../core/tenant.js";
import { checkConcurrencyKey, filterTags, jobTags, NAME_PATTERN, checkRegistryWorkerId, claimQueues, MAX_CLAIM_QUEUES, MAX_LABELS, normalizeLabels } from "../util/validate.js";
import type { ClaimParams, ClaimStats, Credential, EventConsumer, JobTransition, MetricIncrements, NewFlow, QueuePatch, QueueRetentionPatch, RetentionDefaults, SchedulePatch, StoredEvent } from "./store.js";
import { createHash } from "node:crypto";
import {
  checkJobLogCaps,
  checkJobLogLine,
  DEFAULT_JOB_LOG_PAGE,
  isJobLogLevel,
  JOB_LOG_MAX_BATCH,
  JOB_LOG_MAX_DROPPED_BEFORE,
  DEFAULT_JOB_LOG_PAGE_BYTES,
  levelsFrom,
  type JobLogAttempt,
  type JobLogCaps,
  type JobLogFields,
  type JobLogInput,
  type JobLogLevel,
  type JobLogLine,
  type JobLogPage,
  type JobLogQuery,
  type JobLogPruneLimits,
  type JobLogUsage,
} from "../core/job-logs.js";

/** Longest relative deadline a queue default can have: 100 years (MAX_DELAY_MS in Conveyor). */
const MAX_DEADLINE_MS = 100 * 365.25 * 24 * 60 * 60 * 1000;
import { hoursAt, isOpen, parseQueueHours, storedQueueHours, StoredHoursError } from "../core/hours.js";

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
export const FINISHED_RETAINED_STATES: JobState[] = ["completed", "cancelled", "expired"];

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
  if (job.expiresAt !== null && job.expiresAt <= now) throw new RetryConflict("deadline", retryDeadlinePassed(job.id, job.expiresAt));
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
export function checkStorable(job: Pick<Job, "id" | "uniqueKey" | "group" | "requiredLabels"> & { tags?: string[]; expireAfterMs?: number | null; concurrencyKey?: string | null }): void {
  if (job.uniqueKey?.includes("\0")) throw new ValidationError(`job ${job.id}: uniqueKey must not contain NUL characters`);
  if (job.group?.includes("\0")) throw new ValidationError(`job ${job.id}: group must not contain NUL characters`);
  if (job.concurrencyKey?.includes("\0")) throw new ValidationError(`job ${job.id}: concurrencyKey must not contain NUL characters`);
  const rel = job.expireAfterMs;
  if (rel !== null && rel !== undefined && (!Number.isSafeInteger(rel) || rel < 1)) throw new ValidationError(`job ${job.id}: expireAfterMs must be a positive integer or null`);
  requiredLabelsColumn(job);
  // Only tags as Conveyor leaves them (valid, no repeats): what the tag indexes rely on.
  checkTagList(job.tags, `job ${job.id}`);
}

/**
 * A job a claim could lease, from one of its queues (see claimNext); whether it is a group's turn;
 * and whether it is aged (priority aging: ready for at least its queue's agingMs).
 */
export interface ClaimCandidate {
  id: string;
  priority: number;
  runAt: number;
  inTurn: boolean;
  aged?: boolean;
}

/**
 * The candidate a claim leases: an aged one first (it counts as the highest priority), the oldest
 * of those (run_at, then id); otherwise the best by the claim order (priority, then run_at, then
 * id, as the claim index sorts them). Ids are compared by code unit: they are ASCII, so this is
 * the databases' byte order.
 */
export function bestCandidate<C extends Pick<ClaimCandidate, "id" | "priority" | "runAt" | "aged">>(candidates: C[]): C | undefined {
  let best: C | undefined;
  const earlier = (c: C, b: C) => c.runAt < b.runAt || (c.runAt === b.runAt && c.id < b.id);
  for (const c of candidates) {
    if (!best) best = c;
    else if (!!c.aged !== !!best.aged) {
      if (c.aged) best = c;
    } else if (c.aged ? earlier(c, best) : c.priority > best.priority || (c.priority === best.priority && earlier(c, best))) best = c;
  }
  return best;
}

/**
 * The required_labels column of a job: NULL when it requires none (absent), otherwise its labels
 * as a JSON array. Only the form they are read back in is accepted (non-empty, valid, sorted, no
 * duplicates: normalizeLabels), so a job is stored exactly as given. An empty list would be a
 * second way to say "none", and the claim must never meet one.
 */
export function requiredLabelsColumn(job: Pick<Job, "id" | "requiredLabels">): string | null {
  const labels = job.requiredLabels;
  if (labels === undefined) return null;
  // How many is the tenant's quota (maxLabelsPerJob, checked in the insert's transaction; never
  // above MAX_LABELS), not a validation rule: not counted here.
  const normal = normalizeLabels(labels, `job ${job.id}: requiredLabels`, Number.POSITIVE_INFINITY);
  if (normal.length === 0 || normal.length !== labels.length || normal.some((l, i) => l !== labels[i])) {
    throw new ValidationError(`job ${job.id}: requiredLabels must be non-empty, sorted and without duplicates (leave it out for none)`);
  }
  return JSON.stringify(normal);
}

/** A registration checked, with its lists as stored (JSON; labels sorted, duplicates dropped). */
export function workerRegistration(w: NewWorker): {
  id: string;
  labels: string;
  queues: string;
  name: string | null;
  version: string | null;
  host: string | null;
  concurrency: number | null;
} {
  const id = checkRegistryWorkerId(w.id);
  const text = (value: unknown, what: string, max: number): string | null => {
    if (value === undefined || value === null) return null;
    if (typeof value !== "string" || value.length === 0 || value.length > max) throw new ValidationError(`worker ${what} must be 1-${max} characters`);
    if (/[\u0000-\u001f\u007f]/.test(value)) throw new ValidationError(`worker ${what} must not contain control characters`);
    return value;
  };
  const concurrency = w.concurrency ?? null;
  if (concurrency !== null && (!Number.isSafeInteger(concurrency) || concurrency < 1 || concurrency > 10_000)) {
    throw new ValidationError("worker concurrency must be an integer from 1 to 10000");
  }
  return {
    id,
    labels: JSON.stringify(normalizeLabels(w.labels)),
    queues: JSON.stringify(claimQueues(w.queues)),
    name: text(w.name, "name", 200),
    version: text(w.version, "version", 100),
    host: text(w.host, "host", 255),
    concurrency,
  };
}

/**
 * The heartbeat time before which the worker sweep finds a worker stale: its last heartbeat is
 * more than `timeoutMs` before `now`.
 */
export function staleBefore(now: number, timeoutMs: number): number {
  if (!Number.isSafeInteger(now)) throw new ValidationError("now must be an integer (ms since the epoch)");
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) throw new ValidationError("the worker timeout must be a positive integer (ms)");
  return now - timeoutMs;
}

/** Throws a ValidationError for a schedule's concurrency key no backend can store (NUL). */
export function checkStorableScheduleKey(concurrencyKey: string | null | undefined): void {
  if (concurrencyKey?.includes("\0")) throw new ValidationError("concurrencyKey must not contain NUL characters");
}

/** A group limit list's cursor: the last limit's queue and key (JSON); the position it encodes. */
export const groupLimitCursor = (l: Pick<GroupLimit, "queue" | "concurrencyKey">) => JSON.stringify([l.queue, l.concurrencyKey]);

export function parseGroupLimitCursor(cursor: string | undefined): [string, string] | undefined {
  if (cursor === undefined) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(cursor);
  } catch {
    throw new ValidationError("invalid cursor");
  }
  if (!Array.isArray(parsed) || parsed.length !== 2 || typeof parsed[0] !== "string" || typeof parsed[1] !== "string") throw new ValidationError("invalid cursor");
  return [parsed[0], parsed[1]];
}

/** The held-back report's bounds, clamped: keys returned, and how far each group's waiting jobs are counted. */
export function heldBounds(opts: { limit?: number; countCap?: number } = {}): { limit: number; countCap: number } {
  const clamp = (v: number | undefined, dflt: number, max: number) => Math.min(Math.max(Math.trunc(v ?? dflt), 1), max);
  return { limit: clamp(opts.limit, 50, MAX_PAGE), countCap: clamp(opts.countCap, 10_000, MAX_HELD_COUNT) };
}

/** The group metrics' bounds, clamped: groups shown (1-1000), and how far their waiting jobs are counted. */
export function gaugeBounds(opts: { limit: number; countCap: number }): { limit: number; countCap: number } {
  const clamp = (v: number, max: number) => Math.min(Math.max(Math.trunc(v), 1), max);
  return { limit: clamp(opts.limit, 1000), countCap: clamp(opts.countCap, MAX_HELD_COUNT) };
}

/** A row of groupGauges' statement. */
export function toGroupGauge(r: Row): GroupGauge {
  return { queue: s(r.queue), concurrencyKey: s(r.concurrency_key), limit: n(r.max_active), active: n(r.active), waiting: n(r.waiting) };
}

/**
 * Where `id` stands among `ids` (a queue's waiting, due jobs in claim order, at most cap + 1 of
 * them): its index, or, if it isn't among them, how many there are (at least `cap` if the list
 * was full: capped).
 */
export function positionIn(ids: string[], id: string, cap: number): { ahead: number; capped: boolean } {
  const at = ids.indexOf(id);
  if (at >= 0) return { ahead: at, capped: false }; // at <= cap: the list holds at most cap + 1
  return ids.length > cap ? { ahead: cap, capped: true } : { ahead: ids.length, capped: false };
}

/** The most waiting jobs of one full group the held-back report counts. */
export const MAX_HELD_COUNT = 100_000;

/** A row of heldGroups' statement. */
export function toHeldGroup(r: Row, countCap: number): HeldGroup {
  const waiting = n(r.waiting);
  return { concurrencyKey: s(r.concurrency_key), limit: n(r.max_active), active: n(r.active), waiting, waitingCapped: waiting >= countCap };
}

/**
 * Throws a ValidationError for a group limit no backend stores: a queue name Conveyor wouldn't
 * accept, an invalid concurrency key (checkConcurrencyKey), or a limit that isn't a whole
 * number from 1. (0 is refused rather than meaning "unlimited": a group without a limit stored
 * has none, so removing a limit is deleteGroupLimit.)
 */
export function checkGroupLimit(queue: string, concurrencyKey: string, limit: number): void {
  if (typeof queue !== "string" || !NAME_PATTERN.test(queue)) throw new ValidationError("invalid queue name");
  checkConcurrencyKey(concurrencyKey);
  if (!Number.isSafeInteger(limit) || limit < 1) throw new ValidationError("limit must be a positive integer");
}

/**
 * Throws a ValidationError for tags no backend stores for a job or a schedule (`what` names it):
 * tags that break the rules, or repeat a tag. Conveyor and the Scheduler refuse them first.
 */
export function checkTagList(tags: readonly string[] | undefined, what: string): void {
  const given = tags ?? [];
  let checked: string[];
  try {
    checked = jobTags(given);
  } catch (err) {
    throw new ValidationError(`${what}: ${(err as Error).message}`);
  }
  if (checked.length !== given.length) throw new ValidationError(`${what}: tags must not repeat a tag`);
}

/**
 * A tag filter as webhooks and the event stream take it (docs/tags.md): `tags` checked like a job
 * list's (filterTags: at most MAX_FILTER_TAGS valid tags, repeats dropped), `tagMatch` "all" (the
 * default) or "any". Throws a ValidationError for anything else.
 */
export function checkTagFilter(tags: unknown, tagMatch: unknown): { tags: string[]; tagMatch: TagMatch } {
  const checked = filterTags(tags);
  const match = tagMatch ?? "all";
  if (!TAG_MATCHES.includes(match as TagMatch)) throw new ValidationError('tagMatch must be "all" or "any"');
  return { tags: checked, tagMatch: match as TagMatch };
}

/** Throws a ValidationError for a webhook tag filter no backend stores: one checkTagFilter refuses, or repeating a tag. */
export function checkStorableTagFilter(w: { id: string; tags?: readonly string[]; tagMatch?: TagMatch }): void {
  let checked: { tags: string[] };
  try {
    checked = checkTagFilter(w.tags ?? [], w.tagMatch ?? "all");
  } catch (err) {
    throw new ValidationError(`webhook ${w.id}: ${(err as Error).message}`);
  }
  if (checked.tags.length !== (w.tags ?? []).length) throw new ValidationError(`webhook ${w.id}: tags must not repeat a tag`);
}

/** The error for a job whose tags were changed MAX_TAG_CHANGES_PER_JOB times already (`changes`). */
export function tooManyTagChanges(jobId: string): LimitExceededError {
  return new LimitExceededError(
    "MAX_TAG_CHANGES_PER_JOB",
    MAX_TAG_CHANGES_PER_JOB,
    `job ${jobId}: its tags have been changed ${MAX_TAG_CHANGES_PER_JOB} times, the most a job's can be (each change keeps a history row); enqueue a new job instead`,
  );
}

/**
 * A change of a job's tags (addJobTags, removeJobTags), decided from the tags it has, read in the
 * change's transaction: `add` appended in the order given unless the job has them, `remove` taken
 * out wherever they are. Adding a tag the job has and removing one it hasn't change nothing. The
 * tags given are checked like an enqueue's; a result over MAX_TAGS is a ValidationError.
 */
export function planTagChange(jobId: string, current: string[], change: { add?: string[]; remove?: string[] }): { tags: string[]; added: string[]; removed: string[] } {
  let add: string[];
  let remove: string[];
  try {
    add = jobTags(change.add);
    remove = jobTags(change.remove);
  } catch (err) {
    throw new ValidationError(`job ${jobId}: ${(err as Error).message}`);
  }
  const removed = current.filter((t) => remove.includes(t));
  const kept = current.filter((t) => !remove.includes(t));
  const added = add.filter((t) => !kept.includes(t));
  const tags = [...kept, ...added];
  if (tags.length > MAX_TAGS) throw new ValidationError(`job ${jobId}: a job can have at most ${MAX_TAGS} tags (it has ${kept.length}, and ${added.length} would be added)`);
  return { tags, added, removed };
}

/** jobs.tags as stored: a JSON array. */
export function storedTags(job: Pick<Job, "tags">): string {
  return JSON.stringify(job.tags ?? []);
}

// ---------------------------------------------------------------------------------------------
// Listing jobs

/**
 * The tag slots: a job's k-th tag (0-based) is in slot k, and each slot has an index of its own
 * on both backends, (tenant_id, <the k-th tag>, id), only over jobs that have a k-th tag
 * (migration 14, idx_jobs_tag_0 ... idx_jobs_tag_9). One per tag a job can have.
 */
export const TAG_SLOTS = MAX_TAGS;

/** A JobFilter as the stores run it: checked, tags without repeats, a page size in range. */
export interface CheckedJobFilter extends Omit<JobFilter, "tags" | "tagMatch" | "limit"> {
  tags: string[];
  tagMatch: TagMatch;
  limit: number;
}

/** The longest id a filter names (a schedule id, a cursor): far past any id Conveyor makes. */
const MAX_ID_LENGTH = 256;

/** Throws a ValidationError for a filter no backend runs; see JobFilter and docs/tags.md. */
export function checkJobFilter(filter: JobFilter): CheckedJobFilter {
  // A value no job can have is an error, not an empty result, as for tags: the same on every
  // path (the library, GET /v1/jobs, bulk bodies, the CLI). "" (or nothing) is no condition.
  if (filter.state !== undefined && filter.state !== null && !JOB_STATES.includes(filter.state)) throw new ValidationError(`unknown state ${String(filter.state)}`);
  for (const [key, what] of [
    ["queue", "queue"],
    ["name", "job"],
  ] as const) {
    const v = filter[key];
    if (v !== undefined && v !== null && v !== "" && (typeof v !== "string" || !NAME_PATTERN.test(v))) throw new ValidationError(`invalid ${what} name ${JSON.stringify(v).slice(0, 80)}`);
  }
  const sid = filter.scheduleId;
  if (sid !== undefined && sid !== null && (typeof sid !== "string" || sid.length > MAX_ID_LENGTH)) throw new ValidationError(`scheduleId must be a string of at most ${MAX_ID_LENGTH} characters`);
  const cursor = filter.cursor;
  if (cursor !== undefined && cursor !== null && (typeof cursor !== "string" || cursor.length > MAX_ID_LENGTH)) throw new ValidationError(`cursor must be a job id (at most ${MAX_ID_LENGTH} characters)`);
  const tags = filterTags(filter.tags);
  const tagMatch = filter.tagMatch ?? "all";
  if (!TAG_MATCHES.includes(tagMatch)) throw new ValidationError('tagMatch must be "all" or "any"');
  const createdFrom = timeBound(filter.createdFrom, "createdFrom");
  const createdBefore = timeBound(filter.createdBefore, "createdBefore");
  if (createdFrom !== undefined && createdBefore !== undefined && createdFrom >= createdBefore) {
    throw new ValidationError("createdFrom must be before createdBefore");
  }
  const limit = Math.min(Math.max(filter.limit ?? 50, 1), MAX_PAGE);
  return { ...filter, tags, tagMatch, createdFrom, createdBefore, limit };
}

function timeBound(value: unknown, name: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new ValidationError(`${name} must be a whole number of milliseconds since the epoch`);
  }
  return value;
}

/**
 * One walk of one tag slot's index: the jobs whose tag in `slot` is `tag`, that also have every
 * tag of `has` and none of `lacks`. A tag filter is the union of its arms, each read newest first
 * and cut at the page size, so a page costs at most (arms x page size) index entries, however many
 * jobs have the tags.
 */
export interface TagArm {
  slot: number;
  tag: string;
  has: string[];
  lacks: string[];
}

/**
 * The arms of a tag filter. Each matching job comes from exactly one arm, so the arms' union has
 * no repeats (which would cost page slots):
 * - "all": the first tag in each slot, with the others required. A job holds a tag once, in one
 *   slot, so one arm finds it.
 * - "any": every tag in each slot, without the tags before it: a job is found by the arm of the
 *   first filter tag it has, in that tag's slot.
 */
export function tagArms(tags: string[], match: TagMatch): TagArm[] {
  const slots = Array.from({ length: TAG_SLOTS }, (_, k) => k);
  if (tags.length === 0) return [];
  if (match === "all") return slots.map((slot) => ({ slot, tag: tags[0]!, has: tags.slice(1), lacks: [] }));
  return tags.flatMap((tag, i) => slots.map((slot) => ({ slot, tag, has: [], lacks: tags.slice(0, i) })));
}

// ---------------------------------------------------------------------------------------------
// Bulk actions (docs/tags.md, "Bulk actions")

/** The states each bulk action applies to: it never matches a job in any other. */
export const BULK_ACTION_STATES: Record<BulkAction, JobState[]> = {
  cancel: UNFINISHED_STATES,
  retry: ["dead", "cancelled"],
  delete: ["completed", "cancelled", "dead"],
};

/**
 * The states a bulk action's candidates can be in: the action's, narrowed to the filter's own
 * state if it has one (empty: the filter asks for a state the action doesn't apply to).
 */
export function bulkStates(action: BulkAction, state: JobState | undefined): JobState[] {
  const states = BULK_ACTION_STATES[action];
  return state === undefined ? states : states.filter((s) => s === state);
}

/** Whether a job, as it is now, matches a (checked) filter: the conditions listJobs applies, in memory. */
export function matchesFilter(job: Job, f: CheckedJobFilter): boolean {
  if (f.queue && job.queue !== f.queue) return false;
  if (f.state && job.state !== f.state) return false;
  if (f.name && job.name !== f.name) return false;
  if (f.scheduleId && job.scheduleId !== f.scheduleId) return false;
  if (f.batchId && job.batchId !== f.batchId) return false;
  if (f.concurrencyKey !== undefined && job.concurrencyKey !== f.concurrencyKey) return false;
  if (f.createdFrom !== undefined && job.createdAt < f.createdFrom) return false;
  if (f.createdBefore !== undefined && job.createdAt >= f.createdBefore) return false;
  return tagsMatch(job.tags, f.tags, f.tagMatch);
}

/**
 * Whether a job with tags `has` matches a tag filter (`tags`, checked, and `match`): with "all"
 * it has every one of them, with "any" at least one. No tags in the filter: every job matches.
 * The one rule of job listing, bulk actions, webhooks and the event stream (docs/tags.md).
 */
export function tagsMatch(has: readonly string[], tags: readonly string[], match: TagMatch): boolean {
  if (tags.length === 0) return true;
  return match === "any" ? tags.some((t) => has.includes(t)) : tags.every((t) => has.includes(t));
}

/**
 * Whether a job is as it was when a bulk action matched it: in the same state and, while it runs,
 * under the same lease (heartbeats and progress move updatedAt, not the run); otherwise with the
 * same updatedAt, which every transition moves (a job claimed and released back to waiting has
 * changed). Tag changes don't move updatedAt: the filter is checked again separately.
 */
export function unchangedSince(matched: Job, now: Job): boolean {
  if (now.state !== matched.state) return false;
  return now.state === "active" ? now.leaseToken === matched.leaseToken : now.updatedAt === matched.updatedAt;
}

/** Whether a filter has no condition at all: a bulk action on it would match every job. */
export function isEmptyFilter(f: BulkFilter): boolean {
  return !f.queue && !f.state && !f.name && !f.scheduleId && !f.batchId && f.concurrencyKey === undefined && (f.tags ?? []).length === 0 && f.createdFrom === undefined && f.createdBefore === undefined;
}

/**
 * The folded metric samples of a bulk action call's apply step (bulkSamples), timed from `started`
 * (performance.now()) to now; `res` undefined for a call that failed. No queue label: the cap on
 * queue labels doesn't come into it.
 */
export function bulkMetrics(tenantId: TenantId, action: BulkAction, res: Parameters<typeof bulkSamples>[2], started: number): MetricIncrements {
  return { samples: bulkSamples(tenantId, action, res, (performance.now() - started) / 1000), maxQueues: 0 };
}

/** A checked filter as an audit entry records it (and API cursors bind it): only what is set, tags as a set. */
export function canonicalFilter(f: CheckedJobFilter): { [key: string]: Json } {
  const out: { [key: string]: Json } = {};
  for (const key of ["queue", "state", "name", "scheduleId", "batchId", "concurrencyKey"] as const) if (f[key]) out[key] = f[key]!;
  if (f.tags.length > 0) {
    out.tags = [...f.tags].sort();
    out.tagMatch = f.tagMatch;
  }
  if (f.createdFrom !== undefined) out.createdFrom = f.createdFrom;
  if (f.createdBefore !== undefined) out.createdBefore = f.createdBefore;
  return out;
}

/** A bulk batch size (or cap): a whole number from 1 to MAX_BULK_BATCH. */
export function checkBulkLimit(n: unknown, name: string): number {
  if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 1 || n > MAX_BULK_BATCH) throw new ValidationError(`${name} must be a whole number from 1 to ${MAX_BULK_BATCH}`);
  return n;
}

/** A preview's counting cap (at most PREVIEW_COUNT_CAP) and sample size (at most MAX_PREVIEW_SAMPLE). */
export function checkPreview(opts: { cap: number; sample: number }): { cap: number; sample: number } {
  if (!Number.isSafeInteger(opts.cap) || opts.cap < 0 || opts.cap > PREVIEW_COUNT_CAP) throw new ValidationError(`cap must be a whole number from 0 to ${PREVIEW_COUNT_CAP}`);
  if (!Number.isSafeInteger(opts.sample) || opts.sample < 0 || opts.sample > MAX_PREVIEW_SAMPLE) throw new ValidationError(`sample must be a whole number from 0 to ${MAX_PREVIEW_SAMPLE}`);
  return opts;
}

/** A bulk action's audit entry: what it was asked (the caller's details) and what it did. */
export function bulkAudit(
  audit: AuditInput,
  out: { changed: number; dependents: number; skipped: BulkSkips; processed: number; stoppedBy: string | null },
  more: boolean,
): AuditInput {
  const asked = audit.details !== null && typeof audit.details === "object" && !Array.isArray(audit.details) ? audit.details : {};
  return { ...audit, details: { ...asked, changed: out.changed, dependents: out.dependents, skipped: out.skipped, processed: out.processed, stoppedBy: out.stoppedBy, more } };
}

export const noSkips = (): BulkSkips => Object.fromEntries(BULK_SKIP_REASONS.map((r) => [r, 0])) as BulkSkips;

/**
 * A retry refused, with why, inside a store: a bulk retry counts it and goes on. A single retry
 * (retryJob) throws it on as the plain ConflictError it always was (asConflict).
 */
export class RetryConflict extends ConflictError {
  constructor(
    readonly reason: "unique_key" | "dependency" | "deadline",
    message: string,
  ) {
    super(message);
  }
}

/** A RetryConflict as callers of retryJob see a refusal: a ConflictError, the same message. */
export function asConflict(err: unknown): unknown {
  return err instanceof RetryConflict ? new ConflictError(err.message) : err;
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
// Batches
//
// A batch's counts move with its jobs, in the transaction that moves them. Every store method that
// changes jobs describes the change as a Transition and hands it to its store's recordEvents
// helper (see "Events" below); that helper applies batchMovesFor(transition) to the batches rows
// before it writes the events. So the counts see exactly the changes the event log sees, and no
// transition needs code of its own for them.

/** The count column of each job state in `batches`. */
export const BATCH_COUNT_COLUMNS: Record<JobState, string> = {
  blocked: "jobs_blocked",
  delayed: "jobs_delayed",
  waiting: "jobs_waiting",
  active: "jobs_active",
  completed: "jobs_completed",
  dead: "jobs_dead",
  cancelled: "jobs_cancelled",
  expired: "jobs_expired",
};

/** What one transaction changes in one batch's counts. */
export interface BatchMove {
  tenantId: TenantId;
  batchId: string;
  /** Added to each state's count (negative: jobs that left it). Sums to the jobs inserted. */
  delta: Record<JobState, number>;
  /** The transition's time (updated_at, and finished_at if it finishes the batch). */
  at: number;
}

/** Every job a transition moved, with the state it left (null: inserted), in the order they moved. */
function jobMoves(t: Transition): { job: Job; from: JobState | null }[] {
  const chain = (ts: JobTransition[]) => ts.map(({ job, from }) => ({ job, from }));
  switch (t.kind) {
    case "group-limit-set":
    case "group-limit-delete":
    case "tags":
    case "tenant-log-caps":
      return [];
    case "insert":
      return [...t.inserted.map((job) => ({ job, from: null })), ...chain(t.settled)];
    case "schedule-fire":
      return [{ job: t.job, from: null }];
    case "claim":
      return [{ job: t.job, from: "waiting" }];
    case "retry-scheduled":
    case "release":
      return [{ job: t.job, from: "active" }];
    case "promote":
      return t.jobs.map((job) => ({ job, from: "delayed" }));
    case "complete":
    case "dead":
    case "reaped":
    case "cancel":
    case "retry":
      return [{ job: t.job, from: t.from }, ...chain(t.dependents)];
    case "cancel-flow":
      return [...chain(t.jobs), ...chain(t.dependents)];
    case "reconcile":
      return chain(t.jobs);
    case "expire":
      return [...chain(t.jobs), ...chain(t.dependents)];
    case "cancel-batch":
      return [...chain(t.jobs), ...chain(t.dependents)];
    case "retry-batch":
      return t.retried.flatMap((r) => [{ job: r.job, from: r.from }, ...chain(r.dependents)]);
    case "worker-release":
      return t.released.flatMap((r) => [{ job: r.job, from: r.from }, ...chain(r.dependents)]);
    case "queue-update":
    case "batch-closed":
    case "worker":
      return [];
  }
}

/** When a transition happened: its `at`, or for an insert the latest time among its jobs. */
function transitionAt(t: Transition): number {
  if (t.kind !== "insert") return t.at;
  return Math.max(0, ...t.inserted.map((j) => j.createdAt), ...t.settled.map((s) => s.job.updatedAt));
}

/**
 * What a transition changes in the counts of its jobs' batches: one move per batch touched (jobs
 * of no batch are left out), in (tenant, batch id) order, which is the order stores lock batches
 * in. A batch whose moves cancel out (a job revived and cancelled again in one transaction) is
 * still listed: its state is looked at again all the same.
 */
export function batchMovesFor(t: Transition): BatchMove[] {
  const at = transitionAt(t);
  const moves = new Map<string, BatchMove>();
  for (const { job, from } of jobMoves(t)) {
    if (job.batchId === null || job.batchId === undefined) continue;
    if (from === job.state) continue;
    const key = `${job.tenantId}\u0000${job.batchId}`;
    let m = moves.get(key);
    if (!m) moves.set(key, (m = { tenantId: job.tenantId, batchId: job.batchId, delta: emptyStateCounts(), at }));
    if (from !== null) m.delta[from] -= 1;
    m.delta[job.state] += 1;
  }
  return [...moves.values()].sort((a, b) => (a.tenantId !== b.tenantId ? (a.tenantId < b.tenantId ? -1 : 1) : a.batchId < b.batchId ? -1 : a.batchId > b.batchId ? 1 : 0));
}

function emptyStateCounts(): Record<JobState, number> {
  return Object.fromEntries(JOB_STATES.map((st) => [st, 0])) as Record<JobState, number>;
}

/**
 * The state a batch must move to, given its state, its (already updated) counts and whether it was
 * cancelled as a whole, or undefined if it stays. Closed (running) with no unfinished job:
 * finished, as cancelled if it was cancelled, else failed if a job is dead or expired, cancelled if one is
 * cancelled, otherwise completed. Finished with an unfinished
 * job (one was retried): running again. Stores call it on the batch row their transaction has
 * just updated, and so holds locked, and write the change only if the state is still the one
 * read: of any number of transactions finishing a batch's last jobs at once, exactly one sees the
 * last unfinished job go and finishes it.
 */
export function nextBatchState(state: BatchState, counts: Record<JobState, number>, cancelled = false): BatchState | undefined {
  const unfinished = UNFINISHED_STATES.reduce((n, st) => n + counts[st], 0);
  // A batch cancelled as a whole (cancelBatch) ends cancelled, even with a dead job: the cancel
  // is what ended it (its counts still show what each job did).
  if (state === "running" && unfinished === 0) return cancelled ? "cancelled" : counts.dead + counts.expired > 0 ? "failed" : counts.cancelled > 0 ? "cancelled" : "completed";
  if (FINISHED_BATCH_STATES.includes(state) && unfinished > 0) return "running";
  return undefined;
}

export function toBatch(r: Row): Batch {
  const counts = Object.fromEntries(JOB_STATES.map((st) => [st, n(r[BATCH_COUNT_COLUMNS[st]])])) as Record<JobState, number>;
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    name: s(r.name),
    metadata: safeParse<Json>(r.metadata as string, null),
    state: s(r.state) as BatchState,
    callback: r.callback === null || r.callback === undefined ? null : safeParse<BatchCallback | null>(r.callback as string, null),
    counts,
    total: JOB_STATES.reduce((sum, st) => sum + counts[st], 0),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
    closedAt: nn(r.closed_at),
    finishedAt: nn(r.finished_at),
    cancelledAt: nn(r.cancelled_at),
  };
}

/** Throws a ValidationError unless every job is of this batch, and none has a unique key. */
export function checkBatchJobs(batchId: string, jobs: Pick<Job, "id" | "batchId" | "uniqueKey" | "flowId">[]): void {
  for (const job of jobs) {
    if (job.batchId !== batchId) throw new ValidationError(`job ${job.id} does not belong to batch ${batchId}`);
    // A job whose key is held is not inserted (the holder takes its place), and the holder is not
    // the batch's: the batch would finish without that work. So batch jobs can't have keys.
    if (job.uniqueKey !== null) throw new ValidationError(`job ${job.id}: batch jobs can't have a uniqueKey`);
    if (job.flowId !== null && job.flowId !== undefined) throw new ValidationError(`job ${job.id}: a job can't be in a flow and a batch`);
  }
}

/** The event of each way a batch can finish. */
export const BATCH_EVENTS: Record<BatchOutcome, BatchEventName> = { completed: "batch.completed", failed: "batch.failed", cancelled: "batch.cancelled" };

/**
 * The callback job a batch enqueues as it finishes with `outcome` (the batch must have a
 * callback): waiting at once, in no batch, its payload the callback's data with batchId and
 * outcome added. Exactly the row the stores insert for it.
 */
export function batchCallbackJob(batch: Batch, outcome: BatchOutcome, id: string, now: number): Job {
  const cb = batch.callback!;
  return {
    tenantId: batch.tenantId,
    id,
    queue: cb.queue,
    name: cb.name,
    payload: { ...cb.data, batchId: batch.id, outcome },
    state: "waiting",
    priority: 0,
    attempts: 0,
    maxAttempts: cb.maxAttempts,
    backoff: cb.backoff,
    timeoutMs: 0,
    runAt: now,
    createdAt: now,
    updatedAt: now,
    startedAt: null,
    finishedAt: null,
    workerId: null,
    leaseToken: null,
    leaseExpiresAt: null,
    progress: 0,
    result: null,
    lastError: null,
    uniqueKey: null,
    concurrencyKey: null,
    tags: [],
    scheduleId: null,
    flowId: null,
    flowKey: null,
    terminatedBy: null,
    traceparent: null,
    expiresAt: null,
    expireAfterMs: null,
    batchId: null,
  };
}

/** The history entry (job_events "enqueued") of a batch's callback job: the batch and outcome it is for. */
export function callbackHistory(job: Job): Json {
  const { batchId, outcome } = job.payload as { batchId: string; outcome: BatchOutcome };
  return { state: job.state, callbackOf: batchId, outcome };
}

/**
 * The events of one finish of a batch (its state is the outcome, its counts final), in order: the
 * batch's event, then its callback job's job.enqueued if it has one.
 */
export function batchFinishEvents(batch: Batch, callback: Job | null, now: number): DomainEvent[] {
  const outcome = batch.state as BatchOutcome;
  const finish = {
    tenantId: batch.tenantId,
    batchId: batch.id,
    name: batch.name,
    outcome,
    counts: batch.counts,
    total: batch.total,
    createdAt: batch.createdAt,
    callbackJobId: callback?.id ?? null,
    at: now,
  };
  const out: DomainEvent[] = [{ type: BATCH_EVENTS[outcome], batch: finish, at: now }];
  if (callback) out.push({ type: "job.enqueued", job: callback, from: null, cause: null, at: now });
  return out;
}

/**
 * The error of a whole-batch cancel or retry that one job refused (a conditional update that found
 * it changed, or an error writing it): a ConflictError naming the job. Nothing is changed, since
 * the transaction rolls back. PostgreSQL's deadlock and serialization failures are passed on as
 * they are, so that the transaction is run again.
 */
export function batchJobRefused(op: "cancelled" | "retried", batchId: string, jobId: string, err: unknown): Error {
  const code = (err as { code?: unknown })?.code;
  if (code === "40001" || code === "40P01") return err as Error;
  const why = err instanceof Error ? err.message : String(err);
  return new ConflictError(`job ${jobId} of batch ${batchId} refused to be ${op} (${why}); nothing was changed`);
}

/**
 * Why a batch retry found nothing to retry: no dead or cancelled job, or (its counts say it had
 * some) none left, because retention removed them (cancelled ones are removed like completed ones).
 */
export function nothingToRetry(batch: Pick<Batch, "id" | "counts">): string {
  const counted = batch.counts.dead + batch.counts.cancelled;
  return counted === 0
    ? `batch ${batch.id} has no dead or cancelled job to retry`
    : `batch ${batch.id} has no dead or cancelled job left to retry: ${counted === 1 ? "the 1 it had was" : `the ${counted} it had were`} removed by retention`;
}

/** The error of a whole-batch cancel or retry of more jobs than one call may touch (batchOperationMaxJobs). */
export function batchOperationTooLarge(op: "cancel" | "retry", batchId: string, limit: number): ValidationError {
  return new ValidationError(`batch ${batchId} has more than ${limit} jobs to ${op}, the most one call may touch (batchOperationMaxJobs); nothing was changed`);
}

/** Throws a ValidationError for a job with a batch: jobs join batches only through createBatch and addBatchJobs. */
export function checkUnbatched(jobs: Pick<Job, "id" | "batchId">[]): void {
  for (const job of jobs) {
    if (job.batchId !== null && job.batchId !== undefined) throw new ValidationError(`job ${job.id}: jobs are added to a batch with createBatch or addBatchJobs`);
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
  | { kind: "claim"; job: Job; workerId: string; at: number; aged?: boolean }
  | ({ kind: "complete"; at: number } & Changed & BreakerNote)
  /** Broker.fail with attempts left: the attempt failed and the job waits for its retry. */
  | ({ kind: "retry-scheduled"; job: Job; error: string; delayMs: number; at: number } & BreakerNote)
  /** Broker.fail without attempts left (or unrecoverable). */
  | ({ kind: "dead"; error: string; at: number } & Changed & BreakerNote)
  /** The reaper ended an expired lease: a failed attempt, retried after `delayMs` or (null) dead. */
  | ({ kind: "reaped"; error: string; delayMs: number | null; at: number } & Changed)
  | ({ kind: "cancel"; at: number } & Changed)
  | { kind: "cancel-flow"; jobs: JobTransition[]; dependents: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  /** A dead or cancelled job requeued (Conveyor.retry). */
  | ({ kind: "retry"; at: number } & Changed)
  | { kind: "release"; job: Job; workerId: string | null; at: number }
  /**
   * The worker sweep took jobs from workers that went stale, or had not finished draining by their
   * deadline: each is waiting again (its attempt counted) or, out of attempts, dead with its
   * consequences (sweepWorkers).
   */
  | {
      kind: "worker-release";
      /** Workers the sweep changed (stale, left): their events come first. */
      workers: { type: "worker.stale" | "worker.left"; worker: WorkerRecord }[];
      released: (Changed & { workerId: string; reason: WorkerReleaseReason })[];
      at: number;
    }
  /** A worker registered, was drained or resumed. */
  | { kind: "worker"; type: "worker.registered" | "worker.draining" | "worker.resumed"; worker: WorkerRecord; at: number }
  | { kind: "promote"; jobs: Job[]; at: number }
  /** Waiting or delayed jobs whose deadline passed (expireOverdue), then their dependents and the verdicts those decided. */
  | { kind: "expire"; jobs: JobTransition[]; dependents: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  | { kind: "reconcile"; jobs: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  | { kind: "schedule-fire"; scheduleId: string; job: Job; at: number }
  /** Tags added to or removed from a job (addJobTags, removeJobTags); its state is unchanged. */
  | { kind: "tags"; job: Job; added: string[]; removed: string[]; at: number }
  | ({ kind: "queue-update"; tenantId: TenantId; before: QueueSettings | undefined; after: QueueSettings; patch: QueuePatch; at: number } & BreakerNote)
  /**
   * A batch was closed (closeBatch, or createBatch without jobs and not open): no job changed, but
   * the batch is settled in recordEvents, which may finish it (its events and callback).
   */
  | { kind: "batch-closed"; batch: Batch; at: number }
  /**
   * cancelBatch: the batch marked cancelled (and closed), each of its unfinished jobs cancelled,
   * then their dependents outside it settled. recordEvents then finishes the batch (cancelled).
   */
  | { kind: "cancel-batch"; batch: Batch; jobs: JobTransition[]; dependents: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  /** retryBatch: each dead or cancelled job retried as retryJob does (with the dependents it brought back). */
  | { kind: "retry-batch"; batch: Batch; retried: { job: Job; from: JobState; dependents: JobTransition[] }[]; at: number }
  /** A group's limit set (before: the one it replaced, if any). */
  | { kind: "group-limit-set"; before: GroupLimit | undefined; after: GroupLimit; at: number }
  /** A group's limit removed. */
  | { kind: "group-limit-delete"; removed: GroupLimit; at: number }
  /** A tenant's own job log caps set (only if they changed: the store decides from the row it read). */
  | { kind: "tenant-log-caps"; tenantId: TenantId; before: TenantJobLogCaps; after: TenantJobLogCaps; at: number };

/** A change of the queue's circuit breaker made in the same transaction: it records its event. */
interface BreakerNote {
  breaker?: BreakerChange;
}

/** The event of a breaker's change. */
function breakerEvent(tenantId: TenantId, queue: string, change: BreakerChange, at: number): DomainEvent {
  if (change.kind === "opened") {
    const { kind: _k, ...opened } = change;
    return { type: "queue.breaker_opened", queue, tenantId, ...opened, at };
  }
  return { type: "queue.breaker_closed", queue, tenantId, reason: change.reason, at };
}

/** The breaker's event of a job transition, if it changed its queue's breaker (after the job's own events). */
const breakerOf = (t: BreakerNote & { job: Job; at: number }): DomainEvent[] => (t.breaker ? [breakerEvent(t.job.tenantId, t.job.queue, t.breaker, t.at)] : []);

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
      return [{ type: "job.claimed", job: t.job, from: "waiting", cause: null, workerId: t.workerId, at: t.at, ...(t.aged ? { aged: true as const } : {}) }];
    case "complete":
      return [{ type: "job.completed", job: t.job, from: t.from, cause: null, at: t.at }, ...breakerOf(t), ...consequences(t, t.at)];
    case "retry-scheduled":
      return [
        { type: "job.failed", job: t.job, from: "active", cause: null, error: t.error, at: t.at },
        { type: "job.retrying", job: t.job, from: "active", cause: null, error: t.error, delayMs: t.delayMs, at: t.at },
        ...breakerOf(t),
      ];
    case "dead":
      return [
        { type: "job.failed", job: t.job, from: t.from, cause: null, error: t.error, at: t.at },
        { type: "job.dead", job: t.job, from: t.from, cause: null, error: t.error, at: t.at },
        ...breakerOf(t),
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
    case "worker":
      return [{ type: t.type, worker: t.worker, at: t.at }];
    case "worker-release":
      // The workers' changes, then one event for each job taken; a job that died also settles
      // what depended on it.
      return [
        ...t.workers.map((w): DomainEvent => ({ type: w.type, worker: w.worker, at: t.at })),
        ...t.released.flatMap((r): DomainEvent[] =>
        r.job.state === "dead"
          ? [{ type: "job.dead", job: r.job, from: r.from, cause: null, error: r.job.lastError ?? "", reason: r.reason, at: t.at }, ...consequences(r, t.at)]
          : [{ type: "job.released", job: r.job, from: r.from, cause: null, workerId: r.workerId, reason: r.reason, at: t.at }],
        ),
      ];
    case "promote":
      return t.jobs.map((job) => ({ type: "job.promoted", job, from: "delayed", cause: null, at: t.at }));
    case "expire":
      return [
        ...t.jobs.map((e): DomainEvent => ({ type: "job.expired", job: e.job, from: e.from, cause: null, at: t.at })),
        ...consequences(t, t.at),
      ];
    case "reconcile":
      return [...dependentEvents(t.jobs, t.at), ...flowEvents(t.flowOutcomes)];
    case "tags":
      return [{ type: "job.tags_changed", job: t.job, from: t.job.state, cause: null, added: t.added, removed: t.removed, at: t.at }];
    case "schedule-fire":
      return [
        { type: "job.enqueued", job: t.job, from: null, cause: null, at: t.at },
        { type: "schedule.fired", scheduleId: t.scheduleId, job: t.job, at: t.at },
      ];
    case "queue-update": {
      const out: DomainEvent[] = [];
      const was = t.before?.paused ?? false;
      if (t.patch.paused !== undefined && t.after.paused !== was) {
        out.push({ type: t.after.paused ? "queue.paused" : "queue.resumed", queue: t.after.name, tenantId: t.tenantId, at: t.at });
      }
      // The change of hours opened or closed the queue at its own time (hours only: the pause has
      // its own events). What the clock does later isn't recorded here.
      if (t.patch.hours !== undefined) {
        const before = hoursAt(t.before?.hours ?? null, t.at);
        const after = hoursAt(t.after.hours, t.at);
        if (before.open !== after.open) {
          const closedBy = after.open ? before : after;
          const reason = closedBy.open ? "hours" : closedBy.reason;
          out.push({ type: after.open ? "queue.opened" : "queue.closed", queue: t.after.name, tenantId: t.tenantId, reason, at: t.at });
        }
      }
      if (t.breaker) out.push(breakerEvent(t.tenantId, t.after.name, t.breaker, t.at));
      return out;
    }
    case "batch-closed":
      // What closing decides (a finish) is added by recordEvents, which settles the batch.
      return [];
    case "cancel-batch":
      // Each job cancelled, then its consequences; the finish (batch.cancelled) is recordEvents'.
      return [
        ...t.jobs.map((c): DomainEvent => ({ type: "job.cancelled", job: c.job, from: c.from, cause: null, at: t.at })),
        ...consequences({ dependents: t.dependents, flowOutcomes: t.flowOutcomes }, t.at),
      ];
    case "retry-batch":
      // Each job as retryJob records it, then the batch's one event.
      return [
        ...t.retried.flatMap((r): DomainEvent[] => [{ type: "job.enqueued", job: r.job, from: r.from, cause: null, at: t.at }, ...dependentEvents(r.dependents, t.at)]),
        { type: "batch.retried", retry: { tenantId: t.batch.tenantId, batchId: t.batch.id, name: t.batch.name, retried: t.retried.length, at: t.at }, at: t.at },
      ];
    case "group-limit-set":
      return [{ type: "group.limit_set", limit: t.after, previous: t.before?.limit ?? null, at: t.at }];
    case "group-limit-delete":
      return [{ type: "group.limit_removed", limit: t.removed, at: t.at }];
    case "tenant-log-caps":
      if (JOB_LOG_CAP_NAMES.every((c) => t.before[c] === t.after[c])) return [];
      return [{ type: "tenant.log_caps", tenantId: t.tenantId, caps: t.after, before: t.before, at: t.at }];
  }
}

/**
 * The audit detail of a group limit's change: its key, and its limit before and after (null: none).
 * Written with the change's audit entry, in its transaction.
 */
export function groupLimitDetail(concurrencyKey: string, before: GroupLimit | undefined, after: GroupLimit | undefined): Json {
  return { concurrencyKey, before: before?.limit ?? null, after: after?.limit ?? null };
}

/**
 * Whether a change of a group's limit can make held jobs claimable: a limit removed, or raised.
 * (A new limit, or a lower one, only holds more back.) Workers are woken for its queue then.
 */
export function groupLimitFrees(t: Extract<Transition, { kind: "group-limit-set" | "group-limit-delete" }>): boolean {
  return t.kind === "group-limit-delete" || (t.before !== undefined && t.after.limit > t.before.limit);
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
 * job.completed; its deadline (expiresAt, expireAfterMs) and its concurrency key only if it has them.
 * Its tags come last, and only if it has any: a job without tags is recorded exactly as before tags
 * existed (docs/tags.md, "Events, webhooks and the event stream").
 */
export function jobSnapshot(job: Job, withResult: boolean): Json {
  // batchId only for a job in a batch, so that the events of every other job are as they were.
  const { payload: _payload, leaseToken: _token, result, backoff, batchId, expiresAt, expireAfterMs, concurrencyKey, tags, ...rest } = job;
  // The deadline only for a job that has one: a job without looks as it did before deadlines.
  const deadline = { ...(expiresAt !== null ? { expiresAt } : {}), ...(expireAfterMs !== null ? { expireAfterMs } : {}) };
  return { ...rest, ...deadline, backoff: backoff as Json, ...(withResult ? { result } : {}), ...(batchId !== null && batchId !== undefined ? { batchId } : {}), ...(concurrencyKey ? { concurrencyKey } : {}), ...(tags && tags.length > 0 ? { tags } : {}) } as Json;
}

export function eventRow(e: DomainEvent): EventRow {
  switch (e.type) {
    case "queue.paused":
    case "queue.resumed":
      return { type: e.type, jobId: null, queue: e.queue, flowId: null, orderKey: `queue:${e.queue}`, data: JSON.stringify({ queue: e.queue }), traceparent: null, at: e.at };
    case "group.limit_set":
    case "group.limit_removed": {
      const l = e.limit;
      // A group's events in their order: keyed by queue and key (JSON: keys may hold any character).
      const orderKey = `group:${JSON.stringify([l.queue, l.concurrencyKey])}`;
      const data =
        e.type === "group.limit_set"
          ? { queue: l.queue, concurrencyKey: l.concurrencyKey, limit: l.limit, previousLimit: e.previous }
          : { queue: l.queue, concurrencyKey: l.concurrencyKey, limit: null, previousLimit: l.limit };
      return { type: e.type, jobId: null, queue: l.queue, flowId: null, orderKey, data: JSON.stringify(data), traceparent: null, at: e.at };
    }
    case "queue.breaker_opened": {
      const data = { queue: e.queue, reason: e.reason, failureRate: e.failureRate, calls: e.calls, failures: e.failures, openUntil: e.openUntil };
      return { type: e.type, jobId: null, queue: e.queue, flowId: null, orderKey: `queue:${e.queue}`, data: JSON.stringify(data), traceparent: null, at: e.at };
    }
    case "queue.breaker_closed":
    case "queue.opened":
    case "queue.closed":
      return { type: e.type, jobId: null, queue: e.queue, flowId: null, orderKey: `queue:${e.queue}`, data: JSON.stringify({ queue: e.queue, reason: e.reason }), traceparent: null, at: e.at };
    case "schedule.fired":
      return {
        type: e.type,
        jobId: e.job.id,
        queue: e.job.queue,
        flowId: e.job.flowId,
        orderKey: `schedule:${e.scheduleId}`,
        // The job's tags (the schedule's), if it has any: what a tag filter matches the event on.
        data: JSON.stringify({ scheduleId: e.scheduleId, jobId: e.job.id, ...(e.job.tags.length > 0 ? { tags: e.job.tags } : {}) }),
        traceparent: e.job.traceparent ?? null,
        at: e.at,
      };
    case "tenant.log_caps":
      return {
        type: e.type,
        jobId: null,
        queue: null,
        flowId: null,
        orderKey: `tenant:${e.tenantId}`,
        data: JSON.stringify({ tenantId: e.tenantId, caps: e.caps, before: e.before }),
        traceparent: null,
        at: e.at,
      };
    case "flow.completed":
    case "flow.failed": {
      const { dispatchedAt: _d, ...outcome } = e.outcome;
      return { type: e.type, jobId: e.outcome.jobId, queue: null, flowId: e.outcome.flowId, orderKey: `flow:${e.outcome.flowId}`, data: JSON.stringify(outcome), traceparent: null, at: e.at };
    }
    case "batch.retried": {
      const { tenantId: _t, ...retry } = e.retry;
      return { type: e.type, jobId: null, queue: null, flowId: null, orderKey: `batch:${e.retry.batchId}`, data: JSON.stringify(retry), traceparent: null, at: e.at };
    }
    case "batch.completed":
    case "batch.failed":
    case "batch.cancelled": {
      // A batch's events go in order (a finish, then after a retry the next one): keyed by batch.
      const { tenantId: _t, ...finish } = e.batch;
      return { type: e.type, jobId: null, queue: null, flowId: null, orderKey: `batch:${e.batch.batchId}`, data: JSON.stringify(finish), traceparent: null, at: e.at };
    }
    case "worker.registered":
    case "worker.draining":
    case "worker.resumed":
    case "worker.stale":
    case "worker.left":
      // A worker's events are in order (one key per worker), and its id is in the data, as a job
      // event's worker is (workerId): the stream's worker filter reads it there.
      return { type: e.type, jobId: null, queue: null, flowId: null, orderKey: `worker:${e.worker.id}`, data: JSON.stringify(workerEventData(e.worker)), traceparent: null, at: e.at };
    default: {
      const { type, job, from, cause, at } = e;
      const data = { job: jobSnapshot(job, type === "job.completed"), from, cause, ...jobEventExtras(e) };
      return { type, jobId: job.id, queue: job.queue, flowId: job.flowId, orderKey: `job:${job.id}`, data: JSON.stringify(data), traceparent: job.traceparent ?? null, at };
    }
  }
}

/** A worker event's data: the worker as it is after the change, its id as workerId. */
export function workerEventData(w: WorkerRecord): Json {
  return {
    workerId: w.id,
    state: w.state,
    labels: w.labels,
    queues: w.queues,
    name: w.name,
    version: w.version,
    host: w.host,
    concurrency: w.concurrency,
    drainDeadline: w.drainDeadline,
    lastHeartbeatAt: w.lastHeartbeatAt,
  };
}

/** What a job event adds to the job, by type (named, so nothing else can slip into the log). */
function jobEventExtras(e: JobDomainEvent): Record<string, Json> {
  switch (e.type) {
    case "job.claimed":
      // aged only when the claim took it because it had aged: a plain claim's event is as before.
      return { workerId: e.workerId, ...(e.aged ? { aged: true } : {}) };
    case "job.released":
      // A hand-back by the worker is logged as it always was; a stale release says so.
      return e.reason ? { workerId: e.workerId, reason: e.reason } : { workerId: e.workerId };
    case "job.failed":
      return { error: e.error };
    case "job.dead":
      // A death by the worker sweep says why; any other is logged as it always was.
      return e.reason ? { error: e.error, reason: e.reason } : { error: e.error };
    case "job.retrying":
      return { error: e.error, delayMs: e.delayMs };
    case "job.unblocked":
      return { blockedMs: e.blockedMs };
    case "job.tags_changed":
      return { added: e.added, removed: e.removed };
    default:
      return {};
  }
}

/**
 * A stored event's data in today's shape. Events stay in the log as they were written, so a reader
 * (webhook fan-out, the event stream, listEvents) gets them through here: the group events written
 * before the limit was called `limit` had `maxActive` and `previousMaxActive` instead (deprecated
 * names, read only here). Their values are the same; nothing else changed.
 */
export function currentEventData(type: string, data: Json): Json {
  if ((type !== "group.limit_set" && type !== "group.limit_removed") || data === null || typeof data !== "object" || Array.isArray(data)) return data;
  if (!("maxActive" in data) && !("previousMaxActive" in data)) return data;
  const { maxActive, previousMaxActive, ...rest } = data;
  return { ...rest, limit: rest.limit ?? maxActive ?? null, previousLimit: rest.previousLimit ?? previousMaxActive ?? null };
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
    data: currentEventData(s(r.type), safeParse<Json>(r.data as string, null)),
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

/** A queue's settings when none are stored: no limits, not paused, no hours, no circuit breaker. */
export function defaultQueue(name: string, now: number): QueueSettings {
  return { name, paused: false, concurrency: 0, rateLimitMax: 0, rateLimitIntervalMs: 0, defaultMaxAttempts: 3, hours: null, breaker: null, createdAt: now, updatedAt: now };
}

/** The settings of QueuePatch that are one column each. */
export type QueueColumnKey = Exclude<keyof QueuePatch, "breaker" | "breakerControl">;

/** The settings columns, by field, that updateQueue can write (the breaker's: BREAKER_COLUMNS). */
export const QUEUE_COLUMNS: Record<QueueColumnKey, string> = {
  paused: "paused",
  concurrency: "concurrency",
  rateLimitMax: "rate_limit_max",
  rateLimitIntervalMs: "rate_limit_interval_ms",
  defaultMaxAttempts: "default_max_attempts",
  groupConcurrency: "group_concurrency",
  groupRateLimitMax: "group_rate_limit_max",
  groupRateLimitIntervalMs: "group_rate_limit_interval_ms",
  agingMs: "aging_ms",
  defaultExpireAfterMs: "default_expire_after_ms",
  // JSON text (queueHoursText), or NULL for none.
  hours: "hours",
};

/** The per-group limits, each present only when set (0 = none). */
export const GROUP_LIMITS = ["groupConcurrency", "groupRateLimitMax", "groupRateLimitIntervalMs"] as const;
/** The settings present only when set (0 = none): the per-group limits and aging. */
const OPTIONAL_SETTINGS = [...GROUP_LIMITS, "agingMs"] as const;
/** The circuit breaker's settings columns on queues, in BREAKER_KEYS order: all NULL for a queue without one. */
export const BREAKER_COLUMNS: Record<keyof BreakerSettings, string> = {
  failureRate: "breaker_failure_rate",
  minCalls: "breaker_min_calls",
  windowMs: "breaker_window_ms",
  cooldownMs: "breaker_cooldown_ms",
  maxCooldownMs: "breaker_max_cooldown_ms",
  probes: "breaker_probes",
};

/** The values of BREAKER_COLUMNS for these settings (NULLs for none), in BREAKER_KEYS order. */
export function breakerColumnValues(b: BreakerSettings | null): (number | null)[] {
  return BREAKER_KEYS.map((k) => (b ? b[k] : null));
}

/**
 * `current` with `patch` applied, checked. Called by updateQueue inside its transaction, with
 * the current settings read under its lock, so a check that compares two settings (a rate limit
 * needs its interval) sees the values it will be stored with. Throws a ValidationError.
 */
export function mergeQueueSettings(current: QueueSettings, patch: QueuePatch, now: number): QueueSettings {
  for (const key of Object.keys(patch)) {
    if (!(key in QUEUE_COLUMNS) && key !== "breaker" && key !== "breakerControl") throw new ValidationError(`unknown queue setting ${key}`);
  }
  const { breaker, breakerControl, hours, ...columns } = patch;
  const defined = Object.fromEntries(Object.entries(columns).filter(([, v]) => v !== undefined));
  const next: QueueSettings = { ...current, ...defined, updatedAt: now };
  // Checked only when given: hours already stored (with a blackout that has since ended, say)
  // never stand in the way of changing another setting. Hours that close nothing are none (null).
  if (hours !== undefined) next.hours = hours === null ? null : parseQueueHours(hours, now);
  // Whole numbers only: a fractional concurrency or rate limit has no meaning, and every
  // backend stores these in integer columns. 0 means "no limit" for the first three.
  for (const key of ["concurrency", "rateLimitMax", "rateLimitIntervalMs"] as const) {
    if (!Number.isSafeInteger(next[key]) || next[key] < 0) throw new ValidationError(`${key} must be a non-negative integer`);
  }
  // The per-group limits and aging: the same rules, and 0 clears one (it is then absent, like unset).
  for (const key of OPTIONAL_SETTINGS) {
    const v = next[key];
    if (v === undefined) continue;
    if (!Number.isSafeInteger(v) || v < 0) throw new ValidationError(`${key} must be a non-negative integer`);
    if (v === 0) delete next[key];
  }
  if (next.groupRateLimitMax !== undefined && next.groupRateLimitIntervalMs === undefined) {
    throw new ValidationError("groupRateLimitIntervalMs is required when groupRateLimitMax is set");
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
  if (breaker !== undefined) next.breaker = breaker === null ? null : mergeBreakerSettings(current.breaker, breaker);
  if (breakerControl !== undefined) {
    if (!BREAKER_CONTROLS.includes(breakerControl)) throw new ValidationError(`breakerControl must be one of ${BREAKER_CONTROLS.join(", ")}`);
    if (next.breaker === null) throw new ValidationError(`queue ${current.name} has no circuit breaker to ${breakerControl === "reset" ? "reset" : "force open"}`);
  }
  return next;
}

/**
 * Whether a queue whose stored hours are `text` is open at `now` (the claim's time): the decision
 * every store's claim makes, after the pause and before the concurrency limit. Hours that don't
 * read back close the queue (fail closed): a broken row must never open a queue its owner meant to
 * keep shut. The broker reads the same row first and logs the fault (Broker.claim).
 */
export function openByStoredHours(text: string, now: number): boolean {
  let hours;
  try {
    hours = storedQueueHours(text);
  } catch (err) {
    if (err instanceof StoredHoursError) return false;
    throw err;
  }
  return isOpen(hours, now);
}

/** The patched one-column fields that are set (undefined means "leave it"). */
export function patchedKeys(patch: QueuePatch): QueueColumnKey[] {
  return (Object.keys(QUEUE_COLUMNS) as QueueColumnKey[]).filter((k) => patch[k] !== undefined);
}

// ---------------------------------------------------------------------------------------------
// Circuit breakers (docs/circuit-breaker.md)

/** What a finished attempt was, for its queue's breaker. */
export type BreakerOutcome = "success" | "failure";

/**
 * A closed breaker with an empty window, counting the outcomes of jobs claimed from `since` on:
 * one just turned on, reset, or closed by its probes (`since` = now), or one with no stored state
 * (`since` = 0: every job counts; see getBreaker).
 */
export function closedBreaker(queue: string, now: number, since = now): BreakerState {
  return { queue, state: "closed", since, openUntil: null, cooldownMs: null, windowStart: now, calls: 0, failures: 0, prevCalls: 0, prevFailures: 0, probeSuccesses: 0, updatedAt: now };
}

/** A breaker opened at `now` for `cooldownMs`. */
function openedBreaker(queue: string, now: number, cooldownMs: number): BreakerState {
  return { ...closedBreaker(queue, now), state: "open", openUntil: now + cooldownMs, cooldownMs };
}

/** A breaker an operator forced open: it counts nothing until reset. */
export function forcedOpenBreaker(queue: string, now: number): BreakerState {
  return { ...closedBreaker(queue, now), state: "forced_open" };
}

/** The state as seen at `now`: an open breaker whose cool-down has ended is half-open. */
export function breakerStatus(state: Pick<BreakerState, "state" | "openUntil">, now: number): BreakerStatus {
  if (state.state === "open" && now >= state.openUntil!) return "half_open";
  return state.state;
}

/** What claims read of a queue: its settings, and its breaker's state if it has a breaker. */
export interface ClaimGate {
  paused: boolean;
  concurrency: number;
  /** The breaker's `probes`; null: the queue has no breaker (everything below is then ignored). */
  breakerProbes: number | null;
  /** The breaker's stored state; null: none stored (closed). */
  breakerState: StoredBreakerState | null;
  breakerOpenUntil: number | null;
}

/**
 * How a claim may take a job from a queue at `now`: `null`, not at all (paused, or its breaker open
 * or forced open); otherwise while fewer than the returned number of its jobs are active, 0 meaning
 * no limit. Half-open, that is the breaker's `probes`, or the concurrency limit if lower: the
 * queue's active jobs (probes, and any job still running from before the breaker opened) count
 * against it. A limit (> 0) is only exact where the count and the claim can't interleave
 * (PostgreSQL: under the queue's exclusive lock).
 */
export function claimLimit(q: ClaimGate, now: number): number | null {
  if (q.paused) return null;
  if (q.breakerProbes === null || q.breakerState === null) return q.concurrency;
  const status = breakerStatus({ state: q.breakerState, openUntil: q.breakerOpenUntil }, now);
  if (status === "open" || status === "forced_open") return null;
  if (status === "half_open") return q.concurrency > 0 ? Math.min(q.concurrency, q.breakerProbes) : q.breakerProbes;
  return q.concurrency;
}

/**
 * The window moved on to the bucket `now` falls in. Buckets are `windowMs` long and start at
 * `windowStart` plus a whole number of windows: the bucket before becomes the previous one, or
 * both are emptied when more than a window has gone by. A `now` before `windowStart` (another
 * process's clock, a little behind) stays in the current bucket.
 */
function rolledWindow(st: BreakerState, windowMs: number, now: number): Pick<BreakerState, "windowStart" | "calls" | "failures" | "prevCalls" | "prevFailures"> {
  const w = { windowStart: st.windowStart, calls: st.calls, failures: st.failures, prevCalls: st.prevCalls, prevFailures: st.prevFailures };
  if (now < w.windowStart + windowMs) return w;
  const elapsed = Math.floor((now - w.windowStart) / windowMs);
  return {
    windowStart: w.windowStart + elapsed * windowMs,
    calls: 0,
    failures: 0,
    prevCalls: elapsed === 1 ? w.calls : 0,
    prevFailures: elapsed === 1 ? w.failures : 0,
  };
}

/**
 * Calls and failures over the last `windowMs` (a sliding window approximated with two buckets):
 * the current bucket's, plus the previous bucket's weighted by how much of it is still within
 * the window.
 */
export function breakerWindow(st: Pick<BreakerState, "windowStart" | "calls" | "failures" | "prevCalls" | "prevFailures">, windowMs: number, now: number): { calls: number; failures: number } {
  const into = Math.min(Math.max(now - st.windowStart, 0), windowMs);
  const weight = 1 - into / windowMs;
  return { calls: st.calls + st.prevCalls * weight, failures: st.failures + st.prevFailures * weight };
}

/** A number as events and views show window counts: rounded to 2 decimals. */
const round2 = (x: number) => Math.round(x * 100) / 100;
/** A failure rate as events and views show it: failures / calls, rounded to 4 decimals; null without calls. */
const rateOf = (failures: number, calls: number) => (calls > 0 ? Math.round((failures / calls) * 10_000) / 10_000 : null);

/** What an outcome or an operator did to a breaker: its new state, and the change that records an event (null: none). */
export interface BreakerDecision {
  state: BreakerState;
  change: BreakerChange | null;
  /** The outcome was a probe's (a job claimed in the half-open period): counted in conveyor_breaker_probes_total. */
  probe?: BreakerOutcome;
}

/**
 * What one counted outcome does to a breaker: the new state to store, or undefined when it changes
 * nothing (breakerDecision without the event). See breakerDecision.
 */
export function decideBreaker(settings: BreakerSettings, st: BreakerState, outcome: BreakerOutcome, startedAt: number | null, now: number): BreakerState | undefined {
  return breakerDecision(settings, st, outcome, startedAt, now)?.state;
}

/**
 * What one counted outcome does to a breaker: its new state and, if it opened or closed, the
 * change (which records queue.breaker_opened or queue.breaker_closed); undefined when nothing
 * changes. `startedAt` is when the job's attempt was claimed: an outcome only counts for the
 * period in which its job was claimed, so jobs that were running when the breaker opened don't
 * push its cool-down on, aren't taken for probes, and don't trip it again just after it closed.
 *
 * - closed: counted in the window if claimed at or after `since`; opens (for cooldownMs, reason
 *   `threshold`) once the window holds at least minCalls calls and failures make up at least
 *   failureRate of them.
 * - open: only the outcomes of jobs claimed at or after `openUntil` count (the probes). A probe's
 *   failure opens it again (`probe_failed`) for twice the last cool-down, at most maxCooldownMs
 *   (and never less than cooldownMs); `probes` successes close it (`probes_succeeded`), with an
 *   empty window.
 * - forced_open: nothing counts.
 */
export function breakerDecision(settings: BreakerSettings, st: BreakerState, outcome: BreakerOutcome, startedAt: number | null, now: number): BreakerDecision | undefined {
  // No claim time (not a job that ran): nothing to attribute it to.
  if (startedAt === null) return undefined;
  switch (st.state) {
    case "forced_open":
      return undefined;
    case "open": {
      if (startedAt < st.openUntil!) return undefined;
      if (outcome === "failure") {
        const doubled = Math.min((st.cooldownMs ?? settings.cooldownMs) * 2, settings.maxCooldownMs);
        const state = openedBreaker(st.queue, now, Math.max(doubled, settings.cooldownMs));
        const calls = st.probeSuccesses + 1;
        return { state, change: { kind: "opened", reason: "probe_failed", failureRate: rateOf(1, calls), calls, failures: 1, openUntil: state.openUntil }, probe: "failure" };
      }
      const probeSuccesses = st.probeSuccesses + 1;
      if (probeSuccesses >= settings.probes) return { state: closedBreaker(st.queue, now), change: { kind: "closed", reason: "probes_succeeded" }, probe: "success" };
      return { state: { ...st, probeSuccesses, updatedAt: now }, change: null, probe: "success" };
    }
    case "closed": {
      if (startedAt < st.since) return undefined;
      const w = rolledWindow(st, settings.windowMs, now);
      w.calls++;
      if (outcome === "failure") w.failures++;
      const { calls, failures } = breakerWindow(w, settings.windowMs, now);
      if (calls >= settings.minCalls && failures / calls >= settings.failureRate) {
        const state = openedBreaker(st.queue, now, settings.cooldownMs);
        return { state, change: { kind: "opened", reason: "threshold", failureRate: rateOf(failures, calls), calls: round2(calls), failures: round2(failures), openUntil: state.openUntil } };
      }
      return { state: { ...st, ...w, updatedAt: now }, change: null };
    }
  }
}

/**
 * What updateQueue does to the breaker's stored state, given the settings before and after the
 * patch and the state stored now: nothing (`keep`), `delete` it (the breaker was turned off:
 * queue.breaker_closed, reason `turned_off`, if it was open or forced open), or `write` this one,
 * with the change it records an event for, if any. An operator's
 * `breakerControl` wins: `force_open` (queue.breaker_opened, reason `forced`, unless it was forced
 * open already), `reset` (queue.breaker_closed, reason `reset`, if it was open or forced open). A
 * breaker just turned on starts closed, counting jobs claimed from now on. Changing the settings
 * of a breaker leaves its state as it is.
 */
export function breakerAfterUpdate(
  before: QueueSettings | undefined,
  after: QueueSettings,
  patch: QueuePatch,
  stored: BreakerState | undefined,
  now: number,
): { kind: "keep" } | { kind: "delete"; change: BreakerChange | null } | ({ kind: "write" } & BreakerDecision) {
  // Turned off: its state goes. If it was holding the queue (open or forced open), that is a close.
  if (after.breaker === null) {
    if (!stored) return { kind: "keep" };
    return { kind: "delete", change: stored.state === "closed" ? null : { kind: "closed", reason: "turned_off" } };
  }
  if (patch.breakerControl === "force_open") {
    if (stored?.state === "forced_open") return { kind: "write", state: forcedOpenBreaker(after.name, now), change: null };
    // The window of a closed breaker (or one with no state stored: closed), as it stands now.
    const open = stored !== undefined && stored.state !== "closed";
    const { calls, failures } = open || !stored ? { calls: 0, failures: 0 } : breakerWindow(rolledWindow(stored, after.breaker.windowMs, now), after.breaker.windowMs, now);
    return {
      kind: "write",
      state: forcedOpenBreaker(after.name, now),
      change: { kind: "opened", reason: "forced", failureRate: rateOf(failures, calls), calls: round2(calls), failures: round2(failures), openUntil: null },
    };
  }
  if (patch.breakerControl === "reset") {
    const wasOpen = stored !== undefined && stored.state !== "closed";
    return { kind: "write", state: closedBreaker(after.name, now), change: wasOpen ? { kind: "closed", reason: "reset" } : null };
  }
  if (!before?.breaker) return { kind: "write", state: closedBreaker(after.name, now), change: null };
  return { kind: "keep" };
}

/**
 * A breaker as seen at `now` (the API's and the CLI's view): its settings, and its stored state
 * with half-open worked out from the clock; closed with an empty window when none is stored.
 */
export function breakerView(settings: BreakerSettings, stored: BreakerState | undefined, now: number): BreakerView {
  const st = stored ?? closedBreaker("", now, 0);
  const status = breakerStatus(st, now);
  const w = status === "closed" ? breakerWindow(rolledWindow(st, settings.windowMs, now), settings.windowMs, now) : { calls: 0, failures: 0 };
  return {
    settings,
    state: status,
    since: stored ? stored.since : null,
    openUntil: st.openUntil,
    cooldownMs: st.cooldownMs,
    window: { calls: round2(w.calls), failures: round2(w.failures), failureRate: rateOf(w.failures, w.calls) },
    probeSuccesses: st.probeSuccesses,
  };
}

/** The columns of queue_breakers written with a state, after tenant_id, in order. */
export const BREAKER_STATE_COLUMNS = [
  "queue",
  "state",
  "since",
  "open_until",
  "cooldown_ms",
  "window_start",
  "calls",
  "failures",
  "prev_calls",
  "prev_failures",
  "probe_successes",
  "updated_at",
] as const;

/** A state's values for BREAKER_STATE_COLUMNS, in order. */
export function breakerStateValues(b: BreakerState): (string | number | null)[] {
  return [b.queue, b.state, b.since, b.openUntil, b.cooldownMs, b.windowStart, b.calls, b.failures, b.prevCalls, b.prevFailures, b.probeSuccesses, b.updatedAt];
}

// ---------------------------------------------------------------------------------------------
// Queue retention (docs/retention.md)

/** The column of each retention limit, in the order migration 18 adds them. */
export const RETENTION_COLUMNS: Record<keyof QueueRetention, string> = {
  completedMaxAgeMs: "completed_max_age_ms",
  cancelledMaxAgeMs: "cancelled_max_age_ms",
  deadMaxAgeMs: "dead_max_age_ms",
  completedMaxCount: "completed_max_count",
  cancelledMaxCount: "cancelled_max_count",
  deadMaxCount: "dead_max_count",
  archive: "archive",
};

/** The limits among the retention settings (all but archive): numbers, or null to fall back. */
const RETENTION_LIMITS = ["completedMaxAgeMs", "cancelledMaxAgeMs", "deadMaxAgeMs", "completedMaxCount", "cancelledMaxCount", "deadMaxCount"] as const;

/** A queue's retention when it sets none: everything falls back, nothing is archived. */
export function noRetention(): QueueRetention {
  return { completedMaxAgeMs: null, cancelledMaxAgeMs: null, deadMaxAgeMs: null, completedMaxCount: null, cancelledMaxCount: null, deadMaxCount: null, archive: false };
}

/** The retention limits of a queues row (or of no row). */
export function toQueueRetention(r: Row | undefined): QueueRetention {
  const out = noRetention();
  if (!r) return out;
  for (const key of RETENTION_LIMITS) out[key] = nn(r[RETENTION_COLUMNS[key]]);
  // 0/1 on both backends; null (no queues row, in a LEFT JOIN) is off.
  out.archive = r.archive !== null && r.archive !== undefined && flag(r.archive);
  return out;
}

/** A retention setting as stored: the limit, or archive as 0/1. */
export function retentionColumnValue(r: QueueRetention, key: keyof QueueRetention): number | null {
  return key === "archive" ? (r.archive ? 1 : 0) : r[key];
}

/** The patched limits that are set (undefined means "leave it"; null is a value: fall back). */
export function retentionPatchedKeys(patch: QueueRetentionPatch): (keyof QueueRetention)[] {
  return (Object.keys(RETENTION_COLUMNS) as (keyof QueueRetention)[]).filter((k) => patch[k] !== undefined);
}

/** `current` with `patch` applied, checked. Throws a ValidationError. */
export function mergeQueueRetention(current: QueueRetention, patch: QueueRetentionPatch): QueueRetention {
  for (const key of Object.keys(patch)) {
    if (!(key in RETENTION_COLUMNS)) throw new ValidationError(`unknown retention setting ${key}`);
  }
  const next = { ...current, ...Object.fromEntries(retentionPatchedKeys(patch).map((k) => [k, patch[k]])) } as QueueRetention;
  if (typeof next.archive !== "boolean") throw new ValidationError("archive must be true or false");
  for (const state of RETAINED_STATES) {
    const age = next[`${state}MaxAgeMs`];
    if (age !== null && (!Number.isSafeInteger(age) || age < 0)) throw new ValidationError(`${state}MaxAgeMs must be a non-negative integer or null`);
    const count = next[`${state}MaxCount`];
    if (count !== null && (!Number.isSafeInteger(count) || count < 1)) throw new ValidationError(`${state}MaxCount must be a positive integer or null`);
  }
  return next;
}

/** The limits that apply to a queue's jobs in `state`: its own, or the default age. maxAgeMs 0: no age limit. */
export function retentionLimits(group: FinishedGroupState, q: QueueRetention, defaults: RetentionDefaults): { maxAgeMs: number; maxCount: number | null } {
  const state: RetainedState = group === "expired" ? "cancelled" : group; // expired jobs follow the cancelled limits
  return { maxAgeMs: q[`${state}MaxAgeMs`] ?? defaults[`${state}MaxAgeMs`], maxCount: q[`${state}MaxCount`] };
}

/** A position in a group's order: jobs go oldest first, by (finished_at, id). */
export interface RetentionKey {
  finishedAt: number;
  id: string;
}

/**
 * The bound below which a group's jobs are past their limits: a job goes if (finished_at, id) <
 * bound. The later of the age bound (now - maxAgeMs, '': every id is above '', so it is
 * finished_at < now - maxAgeMs) and `nth`, the maxCount-th newest job (undefined: the group has
 * no more than maxCount). Undefined: nothing is past a limit.
 */
export function retentionBound(now: number, limits: { maxAgeMs: number; maxCount: number | null }, nth: RetentionKey | undefined): RetentionKey | undefined {
  const byAge = limits.maxAgeMs > 0 ? { finishedAt: now - limits.maxAgeMs, id: "" } : undefined;
  const byCount = limits.maxCount !== null ? nth : undefined;
  if (!byAge) return byCount;
  if (!byCount) return byAge;
  if (byAge.finishedAt !== byCount.finishedAt) return byAge.finishedAt > byCount.finishedAt ? byAge : byCount;
  return byCount; // the same time: a real id is above ''
}

// ---------------------------------------------------------------------------------------------
// The job archive (docs/retention.md)

/** The columns of a job row, in the jobs table and the same ones in job_archive. */
export const JOB_ROW_COLUMNS =
  "id, queue, name, payload, state, priority, attempts, max_attempts, backoff, timeout_ms, run_at, created_at, updated_at, started_at, finished_at, " +
  "worker_id, lease_token, lease_expires_at, progress, result, last_error, unique_key, schedule_id, flow_id, flow_key, terminated_by, tenant_id, traceparent";

/** JOB_ROW_COLUMNS plus the job's group, batch, required labels and tags: what the job archive keeps and a restore puts back. */
export const ARCHIVED_JOB_COLUMNS = `${JOB_ROW_COLUMNS}, group_key, batch_id, required_labels, tags`;

/** A job's values in ARCHIVED_JOB_COLUMNS order. */
export function archivedJobValues(job: Job, tenant: TenantId): (string | number | null)[] {
  return [...jobRowValues(job, tenant), job.group ?? "", job.batchId ?? null, requiredLabelsColumn(job), storedTags(job)];
}

/** Why the pass deletes a job: past the age limit (checked first), or else beyond the count. */
export function archiveReason(now: number, limits: { maxAgeMs: number }, finishedAt: number): ArchiveReason {
  return limits.maxAgeMs > 0 && finishedAt < now - limits.maxAgeMs ? "age" : "count";
}

export function toArchivedJob(r: Row): ArchivedJob {
  const deps = safeParse<unknown>(s(r.dependencies), []);
  return {
    job: toJob({ ...r, concurrency_key: null }),
    dependencies: Array.isArray(deps) ? (deps as ArchivedJob["dependencies"]) : [],
    archivedAt: n(r.archived_at),
    reason: s(r.archive_reason) as ArchiveReason,
  };
}

/** A position (time, id) as a cursor: "time:id" (an archive page: archivedAt; a replay: finishedAt). */
export function keyCursor(cursor: string | undefined): RetentionKey | undefined {
  if (cursor === undefined) return undefined;
  const m = /^(-?\d{1,16}):(.+)$/s.exec(cursor);
  if (!m) throw new ValidationError("invalid cursor");
  return { finishedAt: Number(m[1]), id: m[2]! };
}

export const keyCursorOf = (k: RetentionKey) => `${k.finishedAt}:${k.id}`;

/** A page of the archive ends at (archivedAt, id). */
export function archiveCursor(cursor: string | undefined): { archivedAt: number; id: string } | undefined {
  const k = keyCursor(cursor);
  return k && { archivedAt: k.finishedAt, id: k.id };
}

export const archiveCursorOf = (a: ArchivedJob) => keyCursorOf({ finishedAt: a.archivedAt, id: a.job.id });

/** A job's values in JOB_ROW_COLUMNS order, as both stores store them (PostgresStore's jobValues writes the same). */
export function jobRowValues(job: Job, tenant: TenantId): (string | number | null)[] {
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
    tenant,
    job.traceparent ?? null,
  ];
}

/**
 * An archived job as read back from an export line: checked to be one (the shape
 * listArchivedJobs gives, of `tenant`), or a ValidationError saying what is wrong.
 */
export function checkArchivedJob(value: unknown, tenant: TenantId): ArchivedJob {
  const bad = (why: string): never => {
    throw new ValidationError(`not an archived job: ${why}`);
  };
  if (typeof value !== "object" || value === null) bad("not an object");
  const a = value as Record<string, unknown>;
  const job = a.job as Record<string, unknown> | undefined;
  if (typeof job !== "object" || job === null) bad("no job");
  const j = job as Record<string, unknown>;
  for (const k of ["id", "queue", "name"]) if (typeof j[k] !== "string" || (j[k] as string).length === 0) bad(`job.${k} must be a non-empty string`);
  if (j.tenantId !== tenant) bad(`job ${String(j.id)} belongs to tenant ${String(j.tenantId)}, not ${tenant}`);
  if (!(RETAINED_STATES as readonly unknown[]).includes(j.state)) bad(`job ${String(j.id)}: state must be completed, cancelled or dead`);
  for (const k of ["priority", "attempts", "maxAttempts", "timeoutMs", "runAt", "createdAt", "updatedAt", "progress"]) {
    if (typeof j[k] !== "number" || !Number.isFinite(j[k])) bad(`job ${String(j.id)}: ${k} must be a number`);
  }
  for (const k of ["startedAt", "finishedAt", "leaseExpiresAt"]) if (j[k] !== null && typeof j[k] !== "number") bad(`job ${String(j.id)}: ${k} must be a number or null`);
  // Tags are optional in a line (an export from before they existed has none): [] then.
  if (j.tags !== undefined) {
    if (!Array.isArray(j.tags) || j.tags.some((t) => typeof t !== "string")) bad(`job ${String(j.id)}: tags must be a list of strings`);
    try {
      checkTagList(j.tags as string[], `job ${String(j.id)}`);
    } catch (err) {
      bad((err as Error).message);
    }
  }
  for (const k of ["workerId", "leaseToken", "lastError", "uniqueKey", "scheduleId", "flowId", "flowKey", "terminatedBy", "traceparent"]) {
    if (j[k] !== null && j[k] !== undefined && typeof j[k] !== "string") bad(`job ${String(j.id)}: ${k} must be a string or null`);
  }
  if (!Array.isArray(a.dependencies) || a.dependencies.some((d) => typeof d?.parentId !== "string" || !["fail", "ignore", "continue"].includes(d?.onFailure))) {
    bad(`job ${String(j.id)}: dependencies must be a list of { parentId, onFailure }`);
  }
  if (typeof a.archivedAt !== "number" || !Number.isSafeInteger(a.archivedAt)) bad(`job ${String(j.id)}: archivedAt must be a time in ms`);
  if (a.reason !== "age" && a.reason !== "count") bad(`job ${String(j.id)}: reason must be age or count`);
  checkStorable(j as unknown as Job);
  const loaded = { ...(j as unknown as Job), payload: (j.payload ?? null) as Json, result: (j.result ?? null) as Json, backoff: (j.backoff as Job["backoff"]) ?? null };
  return { job: loaded, dependencies: a.dependencies as ArchivedJob["dependencies"], archivedAt: a.archivedAt as number, reason: a.reason as ArchiveReason };
}

/** Who wrote an entry the system made on its own (a retention pass): no token, no request. */
export const RETENTION_ACTOR: AuditActor = { kind: "system", tokenId: null, requestId: null };

/** What a retention pass did in one tenant: jobs deleted without a copy, and archived, by state, and where. */
export class CleanupTally {
  deleted: Record<FinishedGroupState, number> = { completed: 0, cancelled: 0, dead: 0, expired: 0 };
  archived: Record<RetainedState, number> = { completed: 0, cancelled: 0, dead: 0 };
  queues = new Set<string>();

  add(queue: string, state: FinishedGroupState, archived: boolean): void {
    if (archived && state !== "expired") this.archived[state]++;
    else this.deleted[state]++;
    this.queues.add(queue);
  }

  get empty(): boolean {
    return this.queues.size === 0;
  }

  /** What was deleted, by state; expired only if some were (it is not a state the other counts always show). */
  private deletedCounts(): Record<string, number> {
    const { expired, ...rest } = this.deleted;
    return expired > 0 ? { ...rest, expired } : { ...rest };
  }

  /** The pass's audit entry for the tenant (retention.cleanup): at most one per pass. */
  audit(at: number): AuditInput {
    const queues = [...this.queues].sort();
    return {
      actor: RETENTION_ACTOR,
      action: "retention.cleanup",
      targetId: queues.length === 1 ? queues[0]! : "*",
      at,
      details: { deleted: this.deletedCounts(), archived: { ...this.archived }, queues: queues.slice(0, 50), queueCount: queues.length },
    };
  }

  /** Its metric increments: the counters, and the archive gauge. */
  samples(tenant: TenantId): MetricSample[] {
    return [
      ...labelledSamples(METRICS.deleted, tenant, "state", this.deletedCounts()),
      ...labelledSamples(METRICS.archived, tenant, "state", this.archived),
      ...labelledSamples(METRICS.archiveSize, tenant, "state", this.archived),
    ];
  }
}

/** Jobs leaving the archive (restored, purged): `m` counted up, and the archive gauge down, by state. */
export function archiveOutSamples(m: FoldedMetric, tenant: TenantId, byState: Record<string, number>): MetricSample[] {
  return [...labelledSamples(m, tenant, "state", byState), ...labelledSamples(METRICS.archiveSize, tenant, "state", Object.fromEntries(Object.entries(byState).map(([k, v]) => [k, -v])))];
}

/** A replay's or purge's filter as its audit entry records it: ids counted (and the first 20 listed), error text cut at 200 characters. */
export function auditedFilter(f: { errorContains?: string; minAttempts?: number; diedBefore?: number; diedAfter?: number; jobIds?: string[] }): Json {
  const out: Record<string, Json> = {};
  if (f.errorContains !== undefined) out.errorContains = f.errorContains.slice(0, 200);
  if (f.minAttempts !== undefined) out.minAttempts = f.minAttempts;
  if (f.diedBefore !== undefined) out.diedBefore = f.diedBefore;
  if (f.diedAfter !== undefined) out.diedAfter = f.diedAfter;
  if (f.jobIds !== undefined) (out.jobIdCount = f.jobIds.length), (out.jobIds = f.jobIds.slice(0, 20));
  return out;
}

/**
 * A batch's audit entry with what it did merged into the details (BatchAudit), or none: no entry
 * asked for, or a batch that examined nothing and isn't the one every call must leave.
 */
export function batchEntry(b: { audit?: AuditInput; auditIfEmpty?: boolean }, examined: number, did: Record<string, Json>): AuditInput | undefined {
  if (!b.audit || (examined === 0 && !b.auditIfEmpty)) return undefined;
  return { ...b.audit, details: { ...((b.audit.details ?? {}) as Record<string, Json>), ...did } };
}

/** A purge that couldn't delete all it counted: something changed them meanwhile (it deleted nothing). */
export const purgeChanged = (expected: number, deleted: number) =>
  `purge refused: ${expected} were to be deleted, but only ${deleted} could be (others changed meanwhile); nothing was deleted, run it again without confirm`;

/** The most one purge may delete (its max can't be set higher). */
export const MAX_PURGE = 10_000;

/** A purge matching more than its limit. */
export const purgeTooLarge = (matched: number, max: number) =>
  `purge refused: ${matched} match, more than the ${max} one purge may delete; nothing was deleted. Narrow the filter (died before, error text, job ids) or raise the limit (at most ${MAX_PURGE})`;

/** A purge's confirmation that no longer holds. */
export const purgeCountChanged = (expected: number, actual: number) =>
  `purge refused: ${actual} match now, not the ${expected} confirmed; nothing was deleted. Run it again without confirm to see what it would delete`;

/** Why importArchivedJobs skips a job. */
export const IMPORT_SKIP = { archived: "already in the archive", live: "a live job has its id" } as const;

/** restoreArchivedJob's refusals. */
export const archivedJobNotFound = (id: string) => `archived job ${id} not found`;
export const restoreIdTaken = (id: string) => `archived job ${id} can't be restored: a job with this id exists`;
export const restoreKeyTaken = (id: string, other: string, queue: string, key: string) =>
  `archived job ${id} can't be restored: job ${other} in queue ${queue} has its unique key ${key}`;
export const restoreFlowKeyTaken = (id: string, flowId: string, key: string | null, other?: string) =>
  `archived job ${id} can't be restored: ${other ? `job ${other}` : "another job"} of flow ${flowId} has its flow key ${key}`;
export const restoreFlowGone = (id: string, flowId: string) => `archived job ${id} can't be restored: its flow ${flowId} has finished and its result was deleted`;

// ---------------------------------------------------------------------------------------------
// Error texts

export const dependencyNotFound = (parentId: string) => `dependency ${parentId} not found`;

/** Why a queue's breaker can't be turned on: the tenant has as many as it may (breakerMaxQueues). */
export const breakerLimitReached = (queue: string, max: number) =>
  `queue ${queue} can't have a circuit breaker: this tenant has the most queues with one it may have (${max}); turn one off first`;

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

/**
 * A job row's concurrency key. A row without the column (a statement that named its columns and
 * left it out) is a bug, refused loudly: reading it as "no key" would drop the key silently.
 */
function concurrencyKeyOf(r: Row): string | null {
  if (!("concurrency_key" in r)) throw new Error("job row has no concurrency_key column");
  return sn(r.concurrency_key);
}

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
    concurrencyKey: concurrencyKeyOf(r),
    scheduleId: sn(r.schedule_id),
    flowId: sn(r.flow_id),
    flowKey: sn(r.flow_key),
    terminatedBy: sn(r.terminated_by),
    traceparent: sn(r.traceparent),
    // Stored as '' when the job has none, and then absent, as before groups.
    ...(r.group_key ? { group: s(r.group_key) } : {}),
    batchId: sn(r.batch_id),
    // Only when there are some: a job without labels is the same object as before they existed.
    ...(r.required_labels == null ? {} : { requiredLabels: safeParse<string[]>(r.required_labels as string, []) }),
    tags: toTags(r.tags),
  };
}

/** Rows in id order as the databases sort them (bytes: SQLite's BINARY, PostgreSQL's "C"). */
export function byWorkerId(a: { id: string }, b: { id: string }): number {
  return Buffer.compare(Buffer.from(a.id), Buffer.from(b.id));
}

/** A drain deadline as stored: a time (ms since the epoch), or null for none. */
export function drainDeadline(deadline: number | null | undefined): number | null {
  if (deadline === undefined || deadline === null) return null;
  if (!Number.isSafeInteger(deadline)) throw new ValidationError("a drain deadline must be an integer (ms since the epoch)");
  return deadline;
}

/** The most workers changed, and jobs released, by one batch of the worker sweep. */
export const MAX_SWEEP_BATCH = 1000;

/** A worker sweep batch size, checked: 1 to MAX_SWEEP_BATCH. */
export function sweepBatch(limit: number): number {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SWEEP_BATCH) throw new ValidationError(`the worker sweep's batch must be an integer from 1 to ${MAX_SWEEP_BATCH}`);
  return limit;
}

/** What a job taken from its worker records, by reason: its history entry type and audit action. */
export const RELEASE_RECORDS: Record<WorkerReleaseReason, { history: string; audit: "job.stale_release" | "job.drain_handover" }> = {
  worker_stale: { history: "stale_released", audit: "job.stale_release" },
  drain_deadline: { history: "drain_handover", audit: "job.drain_handover" },
};

/** The history entry (job_events) of a job the worker sweep took back. */
export function releaseHistory(job: Job, reason: WorkerReleaseReason): { type: string; data: Json } {
  return { type: RELEASE_RECORDS[reason].history, data: { workerId: job.workerId, attempts: job.attempts, outcome: job.state === "dead" ? "dead" : "retry" } };
}

/** The reason a job is taken from a worker in this state (stale, or left at its drain deadline). */
export function releaseReason(workerState: string): WorkerReleaseReason {
  if (workerState === "stale") return "worker_stale";
  if (workerState === "left") return "drain_deadline";
  throw new Error(`a running job is taken only from a stale or left worker, not a ${workerState} one`);
}

/** countWorkers counts stale and left workers up to this many each (they pile up until retention). */
export const GONE_WORKERS_COUNTED = 10_000;

/** The most labelled waiting jobs listUnroutableJobs examines per call (whatever the page size). */
export const UNROUTABLE_SCAN = 1000;

/** The most workers findWorkers examines for a label filter per call (whatever the page size). */
export const WORKER_LABEL_SCAN = 1000;

/**
 * A page of findWorkers with a label filter: `items` (up to `limit` + 1, by id) found among
 * `examined` candidates (by id, at most WORKER_LABEL_SCAN). It goes on after its last item when
 * there are more, otherwise after the last candidate when the scan stopped at its bound (a page
 * can then be short, even empty, and still have a next one), and is done otherwise.
 */
export function labelScanPage(items: WorkerRecord[], limit: number, examined: string[]): Page<WorkerRecord> {
  if (items.length > limit) return { items: items.slice(0, limit), nextCursor: items[limit - 1]!.id };
  return { items, nextCursor: examined.length === WORKER_LABEL_SCAN ? examined[examined.length - 1]! : null };
}

/** A cursor after every id (U+10FFFF sorts after any text in byte order): "from the newest". */
export const AFTER_EVERY_ID = "\u{10FFFF}";

/**
 * A page of listUnroutableJobs: `items` (at most `limit`) found among `examined` candidates
 * (newest first, at most UNROUTABLE_SCAN). It goes on after its last item when full, otherwise
 * after the last candidate when the scan stopped at its bound, and is done otherwise.
 */
export function unroutablePage(items: Job[], limit: number, examined: string[]): { items: Job[]; nextCursor: string | null } {
  const page = items.slice(0, limit);
  if (page.length === limit) return { items: page, nextCursor: page[page.length - 1]!.id };
  return { items: page, nextCursor: examined.length === UNROUTABLE_SCAN ? examined[examined.length - 1]! : null };
}

export function toWorker(r: Row): WorkerRecord {
  return {
    tenantId: tenantOf(r),
    id: s(r.id),
    labels: safeParse<string[]>(r.labels as string, []),
    queues: safeParse<string[]>(r.queues as string, []),
    state: s(r.state) as WorkerStatus,
    registeredAt: n(r.registered_at),
    lastHeartbeatAt: n(r.last_heartbeat_at),
    stateChangedAt: n(r.state_changed_at),
    drainDeadline: nn(r.drain_deadline),
    name: sn(r.name),
    version: sn(r.version),
    host: sn(r.host),
    concurrency: nn(r.concurrency),
  };
}

/** jobs.tags: a JSON array of strings ('[]' for a job without tags). */
function toTags(v: unknown): string[] {
  const tags = safeParse<unknown>(v as string | null | undefined, []);
  return Array.isArray(tags) ? tags.map(String) : [];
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
    breaker: toBreakerSettings(r),
    // Absent from rows of statements that don't select it: none.
    hours: r.hours === null || r.hours === undefined ? null : storedQueueHours(s(r.hours)),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
    // Present only when set (0 = none), like a job's group.
    ...(n(r.group_concurrency) > 0 ? { groupConcurrency: n(r.group_concurrency) } : {}),
    ...(n(r.group_rate_limit_max) > 0 ? { groupRateLimitMax: n(r.group_rate_limit_max) } : {}),
    ...(n(r.group_rate_limit_interval_ms) > 0 ? { groupRateLimitIntervalMs: n(r.group_rate_limit_interval_ms) } : {}),
    ...(n(r.aging_ms) > 0 ? { agingMs: n(r.aging_ms) } : {}),
  };
}

/**
 * The tokens in a token bucket at `now`: full if it was never used (tokens null), else refilled
 * for the time since refilled_at (never negative, so a clock behind it adds nothing) at max per
 * interval, capped at max. The same arithmetic as the queue buckets' SQL (BUCKET_TOKENS in each
 * store); used for the groups' buckets (docs/fairness.md).
 */
export function bucketTokens(max: number, intervalMs: number, tokens: number | null, refilledAt: number | null, now: number): number {
  if (tokens === null || refilledAt === null) return max;
  return Math.min(max, tokens + (Math.max(0, now - refilledAt) * max) / intervalMs);
}

/** A queue's per-group limits, if it has any (undefined: none, and its claims are as without them). */
export interface GroupLimits {
  concurrency: number;
  rateMax: number;
  rateIntervalMs: number;
}

export function groupLimitsOf(q: Pick<QueueSettings, (typeof GROUP_LIMITS)[number]>): GroupLimits | undefined {
  const concurrency = q.groupConcurrency ?? 0;
  const rateMax = q.groupRateLimitIntervalMs ? (q.groupRateLimitMax ?? 0) : 0;
  if (concurrency === 0 && rateMax === 0) return undefined;
  return { concurrency, rateMax, rateIntervalMs: q.groupRateLimitIntervalMs ?? 0 };
}

/** A row of a grouped queue's groups in turn order (groupHeadsLimited), with what the limits need. */
export interface GroupHeadRow {
  id: string;
  group: string;
  priority: number;
  runAt: number;
  active: number;
  tokens: number | null;
  refilledAt: number | null;
}

/** Names in the databases' order: bytes of UTF-8 (SQLite's BINARY, PostgreSQL's "C"), not UTF-16 code units. */
export function byteOrder(a: string, b: string): number {
  return Buffer.compare(Buffer.from(a, "utf8"), Buffer.from(b, "utf8"));
}

/**
 * listGroups's page, from what it read: the groups to show (at most `limit`, in byte order; one
 * more means there is a next page), their counts of waiting and active jobs, their job_groups
 * rows, and the queue's group limits.
 */
export function groupPage(
  keys: Iterable<string>,
  limit: number,
  counts: Row[],
  rows: Row[],
  limits: GroupLimits | undefined,
  now: number,
): Page<GroupStatus> {
  const sorted = [...new Set(keys)].sort(byteOrder);
  const shown = sorted.slice(0, limit);
  const items = shown.map((group): GroupStatus => {
    const count = (state: string) => n(counts.find((c) => s(c.group_key) === group && s(c.state) === state)?.n ?? 0);
    const row = rows.find((r) => s(r.group_key) === group);
    const running = count("active");
    const tokens = limits && limits.rateMax > 0 ? bucketTokens(limits.rateMax, limits.rateIntervalMs, nn(row?.tokens), nn(row?.refilled_at), now) : undefined;
    return {
      group,
      waiting: count("waiting"),
      running,
      atConcurrencyLimit: limits !== undefined && limits.concurrency > 0 && running >= limits.concurrency,
      atRateLimit: tokens !== undefined && tokens < 1,
      lastServedAt: nn(row?.served_at),
    };
  });
  return { items, nextCursor: sorted.length > limit ? shown[shown.length - 1]! : null };
}

export function toGroupHead(r: Row): GroupHeadRow {
  return { id: s(r.id), group: s(r.group_key), priority: n(r.priority), runAt: n(r.run_at), active: n(r.active), tokens: nn(r.tokens), refilledAt: nn(r.refilled_at) };
}

/**
 * The first group in turn order that is not at a limit at `now`, and the tokens it has (for a
 * group rate limit, to take one). Jobs without a group ('') are held to the queue's limits only.
 * The limits of the groups it passes over are added to `skipped` (for the claim metrics).
 */
export function firstOpenGroup(rows: GroupHeadRow[], limits: GroupLimits, now: number, skipped?: ClaimSeen["skipped"]): { head: GroupHeadRow; tokens?: number } | undefined {
  for (const head of rows) {
    if (head.group === "") return { head };
    if (limits.concurrency > 0 && head.active >= limits.concurrency) {
      skipped?.add("concurrency");
      continue;
    }
    if (limits.rateMax === 0) return { head };
    const tokens = bucketTokens(limits.rateMax, limits.rateIntervalMs, head.tokens, head.refilledAt, now);
    if (tokens >= 1) return { head, tokens };
    skipped?.add("rate");
  }
  return undefined;
}

/**
 * What one claim ran into, for the claim metrics (ClaimStats): a queue of it out of rate-limit
 * tokens with jobs due, and the per-group limits of groups it passed over.
 */
export interface ClaimSeen {
  throttled: boolean;
  skipped: Set<"concurrency" | "rate">;
}

export const newClaimSeen = (): ClaimSeen => ({ throttled: false, skipped: new Set() });

/** Count a finished claim of `tenant` in `stats` (in memory): throttled only if it got no job. */
export function countClaim(stats: ClaimStats, tenant: TenantId, seen: ClaimSeen, leased: boolean): void {
  const throttled = seen.throttled && !leased;
  if (!throttled && seen.skipped.size === 0) return; // nothing to count: a plain claim touches nothing
  let c = stats.get(tenant);
  if (!c) stats.set(tenant, (c = { throttled: 0, groupSkipped: { concurrency: 0, rate: 0 } }));
  if (throttled) c.throttled++;
  for (const reason of seen.skipped) c.groupSkipped[reason]++;
}

export const newClaimStats = (): ClaimStats => new Map();

export function toGroupLimit(r: Row): GroupLimit {
  return {
    tenantId: tenantOf(r),
    queue: s(r.queue),
    concurrencyKey: s(r.concurrency_key),
    limit: n(r.max_active), // the column keeps its first name: renaming it would need a migration
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
  };
}

/** A queue's breaker settings from its row (BREAKER_COLUMNS); null when they are NULL (no breaker: the stores write them together). */
export function toBreakerSettings(r: Row): BreakerSettings | null {
  if (r.breaker_failure_rate === null || r.breaker_failure_rate === undefined) return null;
  return {
    failureRate: n(r.breaker_failure_rate),
    minCalls: n(r.breaker_min_calls),
    windowMs: n(r.breaker_window_ms),
    cooldownMs: n(r.breaker_cooldown_ms),
    maxCooldownMs: n(r.breaker_max_cooldown_ms),
    probes: n(r.breaker_probes),
  };
}

export function toBreakerState(r: Row): BreakerState {
  return {
    queue: s(r.queue),
    state: s(r.state) as StoredBreakerState,
    since: n(r.since),
    openUntil: nn(r.open_until),
    cooldownMs: nn(r.cooldown_ms),
    windowStart: n(r.window_start),
    calls: n(r.calls),
    failures: n(r.failures),
    prevCalls: n(r.prev_calls),
    prevFailures: n(r.prev_failures),
    probeSuccesses: n(r.probe_successes),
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
  concurrencyKey: "concurrency_key",
  tags: "tags",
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
    concurrencyKey: sn(r.concurrency_key),
    nextRunAt: n(r.next_run_at),
    lastRunAt: nn(r.last_run_at),
    lastJobId: sn(r.last_job_id),
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
    tags: toTags(r.tags),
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
    tags: toTags(r.tags),
    tagMatch: r.tag_match === "any" ? "any" : "all",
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
  return {
    id: s(r.id) as TenantId,
    name: s(r.name),
    status: s(r.status) as TenantStatus,
    createdAt: n(r.created_at),
    updatedAt: n(r.updated_at),
    quotas: toQuotas(r),
    jobLogCaps: toTenantJobLogCaps(r),
  };
}

/** Each job log cap's column in tenants. */
export const JOB_LOG_CAP_COLUMNS: Record<JobLogCapName, string> = {
  lineBytes: "job_log_max_line_bytes",
  attemptBytes: "job_log_max_attempt_bytes",
  jobBytes: "job_log_max_job_bytes",
  tenantBytes: "job_log_max_tenant_bytes",
};

/** The job log cap columns, for an INSERT or SELECT list. */
export const JOB_LOG_CAP_SELECT = JOB_LOG_CAP_NAMES.map((c) => JOB_LOG_CAP_COLUMNS[c]).join(", ");

export function toTenantJobLogCaps(r: Row): TenantJobLogCaps {
  return Object.fromEntries(JOB_LOG_CAP_NAMES.map((c) => [c, nn(r[JOB_LOG_CAP_COLUMNS[c]])])) as unknown as TenantJobLogCaps;
}

export function toJobLogUsage(r: Row | undefined): JobLogUsage {
  if (!r) return { lines: 0, bytes: 0, droppedTotal: 0, prunedTotal: 0, cappedJobs: 0 };
  return { lines: n(r.lines), bytes: n(r.bytes), droppedTotal: n(r.dropped_total), prunedTotal: n(r.pruned_total), cappedJobs: n(r.capped_jobs) };
}

/** Each quota's column in tenants. */
export const QUOTA_COLUMNS: Record<QuotaName, string> = {
  maxUnfinishedJobs: "max_unfinished_jobs",
  maxSchedules: "max_schedules",
  maxWebhooks: "max_webhooks",
  maxTokens: "max_tokens",
  maxEnqueuePerMinute: "max_enqueue_per_minute",
  maxOpenBatches: "max_open_batches",
  maxJobsPerBatch: "max_jobs_per_batch",
  maxWorkers: "max_workers",
  maxLabelsPerJob: "max_labels_per_job",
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
    if (v !== null && !(Number.isSafeInteger(v) && (v as number) >= 0)) {
      throw new ValidationError(`${k} must be a whole number from 0, or null (${DEFAULTED_QUOTAS.includes(k as DefaultedQuota) ? "the default" : "unlimited"})`);
    }
    if (k === "maxLabelsPerJob" && v !== null && (v as number) > MAX_LABELS) throw new ValidationError(`maxLabelsPerJob must be at most ${MAX_LABELS} (or null: the deployment's default)`);
  }
}

/**
 * The limit a defaulted quota (DEFAULTED_QUOTAS) is at for a tenant: its own, or the deployment's.
 * Null: unlimited. maxLabelsPerJob is never above MAX_LABELS (what a job can hold at all).
 */
export function effectiveQuota(q: TenantQuotas, name: "maxWorkers" | "maxLabelsPerJob", defaults: Partial<QuotaDefaults> = {}): number | null {
  if (name === "maxWorkers") return q.maxWorkers ?? defaults.maxWorkers ?? null;
  return Math.min(q.maxLabelsPerJob ?? defaults.maxLabelsPerJob ?? MAX_LABELS, MAX_LABELS);
}

/** QuotaExceededError if a job requires more labels than the tenant's maxLabelsPerJob. */
export function checkLabelQuota(jobs: Pick<Job, "requiredLabels">[], q: TenantQuotas, defaults: Partial<QuotaDefaults> | undefined): void {
  const limit = effectiveQuota(q, "maxLabelsPerJob", defaults)!;
  for (const j of jobs) if ((j.requiredLabels?.length ?? 0) > limit) throw new QuotaExceededError("maxLabelsPerJob", limit);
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
    ...(r.changes ? { changes: safeParse<AuditChanges>(r.changes as string, {}) } : {}),
    details: r.details === null || r.details === undefined ? null : safeParse<Json>(s(r.details), null),
  };
}

/**
 * What an updateQueue changed, for its queue.update audit entry: each patched setting whose value
 * changed, with its old value (the defaults for a queue that had no settings yet) and its new one;
 * null for a per-group limit or aging that is unset. Undefined if nothing changed.
 */
export function queueChanges(before: QueueSettings | undefined, after: QueueSettings, patch: QueuePatch): AuditChanges | undefined {
  const from = before ?? defaultQueue(after.name, after.createdAt);
  const changes: AuditChanges = {};
  for (const key of patchedKeys(patch)) {
    // Hours are a document, not a number: the audit records that they changed (as queue.update), not how.
    if (key === "hours") continue;
    // An unset default deadline is 0 (none), as the setting is stored, though queue bodies omit it.
    const unset = key === "defaultExpireAfterMs" ? 0 : null;
    const was = from[key] ?? unset;
    const is = after[key] ?? unset;
    if (was !== is) changes[key] = { from: was, to: is };
  }
  return Object.keys(changes).length > 0 ? changes : undefined;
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

// ---------------------------------------------------------------------------------------------
// Job logs (docs/job-logs.md)

/** A line as every backend stores it: message without NUL (PostgreSQL can't store it), fields as JSON or NULL. */
export interface StoredJobLogInput {
  level: JobLogLevel;
  message: string;
  fields: string | null;
  at: number;
}

/**
 * Check an append before any SQL runs (ValidationError: nothing is stored), and give its lines in
 * the form every backend stores. Sizes are not looked at: the store's statement counts them.
 */
export function checkJobLogAppend(lines: JobLogInput[], caps: JobLogCaps, droppedBefore = 0): StoredJobLogInput[] {
  checkJobLogCaps(caps);
  if (!Number.isSafeInteger(droppedBefore) || droppedBefore < 0 || droppedBefore > JOB_LOG_MAX_DROPPED_BEFORE) {
    throw new ValidationError(`droppedBefore must be a whole number from 0 to ${JOB_LOG_MAX_DROPPED_BEFORE}, got ${String(droppedBefore)}`);
  }
  if (!Array.isArray(lines)) throw new ValidationError("log lines must be an array");
  if (lines.length > JOB_LOG_MAX_BATCH) throw new ValidationError(`at most ${JOB_LOG_MAX_BATCH} log lines at a time, got ${lines.length}`);
  return lines.map((line) => {
    checkJobLogLine(line);
    const fields = line.fields && Object.keys(line.fields).length > 0 ? JSON.stringify(line.fields) : null;
    return { level: line.level, message: withoutNul(line.message), fields, at: line.at };
  });
}

/**
 * What identifies an attempt's lease in job_log_attempts: a hash of its token (the token itself is
 * a credential of the running attempt, and stays out of the log).
 */
export function leaseKey(leaseToken: string): string {
  return createHash("sha256").update(leaseToken).digest("hex");
}

/** A listJobLogs query, checked, with its defaults. */
export function jobLogQuery(q: JobLogQuery = {}): { after: number; limit: number; attempt: number | null; levels: JobLogLevel[] | null; maxBytes: number } {
  const after = q.after ?? 0;
  if (!Number.isSafeInteger(after) || after < 0) throw new ValidationError(`after must be a non-negative integer, got ${String(q.after)}`);
  const limit = q.limit ?? DEFAULT_JOB_LOG_PAGE;
  if (!Number.isSafeInteger(limit) || limit < 1) throw new ValidationError(`limit must be a positive integer, got ${String(q.limit)}`);
  if (q.attempt !== undefined && (!Number.isSafeInteger(q.attempt) || q.attempt < 1)) throw new ValidationError(`attempt must be a positive integer, got ${String(q.attempt)}`);
  if (q.minLevel !== undefined && !isJobLogLevel(q.minLevel)) throw new ValidationError(`invalid log level ${JSON.stringify(q.minLevel)}`);
  const maxBytes = q.maxBytes ?? DEFAULT_JOB_LOG_PAGE_BYTES;
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) throw new ValidationError(`maxBytes must be a positive integer, got ${String(q.maxBytes)}`);
  return { after, limit: Math.min(limit, MAX_PAGE), attempt: q.attempt ?? null, levels: q.minLevel && q.minLevel !== "debug" ? levelsFrom(q.minLevel) : null, maxBytes };
}

/**
 * A page of lines from the rows a listJobLogs statement read: the lines that fit the page's byte
 * budget (always the first: a line larger than the budget is read alone, so paging never gets
 * stuck), at most `limit + 1` of them in seq order, each with `page_rows`, how many lines matched
 * from the cursor on (at most `limit + 1`) before the budget was applied. The page is the first
 * `limit` of them; there is more (a cursor) if more lines matched than it kept.
 *
 * The line limit is applied here and not by the statement: PostgreSQL 16.15 ignores a
 * `row_number() <= n` condition on a subquery that also has a running sum (it drops the condition
 * from the plan and returns every row; a bare generate_series query shows it too). The contract
 * caught it on a real server; PGlite and SQLite get it right. The statement reads at most one line
 * more than the page for it.
 */
export function jobLogPageOf(rows: Row[], limit: number): JobLogPage {
  const items = rows.slice(0, limit).map(toJobLogLine);
  const found = rows.length === 0 ? 0 : n(rows[0]!.page_rows);
  return { items, nextCursor: found > items.length ? items[items.length - 1]!.seq : null };
}

export function toJobLogLine(r: Row): JobLogLine {
  return {
    jobId: s(r.job_id),
    seq: n(r.seq),
    attempt: n(r.attempt),
    level: s(r.level) as JobLogLevel,
    message: s(r.message),
    fields: safeParse<JobLogFields | null>(r.fields as string | null, null),
    at: n(r.at),
    bytes: n(r.bytes),
  };
}

export function toJobLogAttempt(r: Row): JobLogAttempt {
  return {
    jobId: s(r.job_id),
    attempt: n(r.attempt),
    jobAttempt: n(r.job_attempt),
    startedAt: nn(r.started_at),
    lines: n(r.lines),
    bytes: n(r.bytes),
    dropped: n(r.dropped),
    levels: { debug: n(r.debug_lines), info: n(r.info_lines), warn: n(r.warn_lines), error: n(r.error_lines) },
    prunedAt: nn(r.pruned_at),
  };
}

/** Throws a ValidationError unless the pruning batch's limits are positive whole numbers. */
export function checkJobLogPruneLimits(limits: JobLogPruneLimits): void {
  for (const key of ["jobs", "lines"] as const) {
    if (!Number.isSafeInteger(limits?.[key]) || limits[key] < 1) throw new ValidationError(`${key} must be a positive integer, got ${String(limits?.[key])}`);
  }
}

/** A candidate of a pruning batch, as read (in finish order). */
export interface PruneCandidate {
  id: string;
  finishedAt: number;
  /** Lines of its attempts not pruned yet (0: nothing to prune). */
  lines: number;
  due: boolean;
}

/**
 * Which of the candidates (finished jobs, in finish order) a pruning batch takes, and how far it
 * has looked: jobs with lines to prune, in order, while their lines fit `maxLines` (the first one
 * always, however many it has); a job without any is only looked at. It stops before the first
 * job that doesn't fit: the watermark (`through`) is the last candidate looked at before it.
 */
export function pruneBatch(candidates: PruneCandidate[], maxLines: number): { take: string[]; through: PruneCandidate | undefined; stopped: boolean } {
  const take: string[] = [];
  let lines = 0;
  let through: PruneCandidate | undefined;
  for (const c of candidates) {
    if (c.due) {
      if (take.length > 0 && lines + c.lines > maxLines) return { take, through, stopped: true };
      take.push(c.id);
      lines += c.lines;
    }
    through = c;
  }
  return { take, through, stopped: false };
}
