// Logic every Store backend shares: the decisions a store makes inside its transactions, the
// texts of the errors it stores or throws, and the mapping of database rows to Conveyor's types.
// Nothing here touches a database, so two backends can't drift apart on what they decide; they
// differ only in how they read, lock and write.
import { ConflictError, LimitExceededError, QuotaExceededError, ValidationError } from "../core/errors.js";
import type {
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
} from "../core/types.js";
import { BULK_SKIP_REASONS, JOB_STATES, MAX_TAG_CHANGES_PER_JOB, MAX_BULK_BATCH, MAX_PREVIEW_SAMPLE, PREVIEW_COUNT_CAP, MAX_TAGS, TAG_MATCHES, UNFINISHED_STATES, type AuditInput, type BulkAction, type BulkFilter, type BulkSkips, type JobFilter, type TagMatch } from "../core/types.js";
import type { DomainEvent, JobDomainEvent } from "../core/events.js";
import type { BackoffStrategy } from "../util/backoff.js";
import { safeParse, type Json } from "../util/json.js";
import { storedErrorText, withoutNul } from "../util/text.js";
import { QUOTA_NAMES, type QuotaName, type Tenant, type TenantId, type TenantQuotas, type TenantStatus } from "../core/tenant.js";
import { filterTags, jobTags, MAX_CLAIM_QUEUES, NAME_PATTERN } from "../util/validate.js";
import type { ClaimParams, Credential, EventConsumer, JobTransition, MetricIncrements, NewFlow, QueuePatch, SchedulePatch, StoredEvent } from "./store.js";
import { bulkSamples } from "../metrics/fold.js";

/** Largest page listJobs and listDependentJobs return. */
export const MAX_PAGE = 500;

/** The states a dependency can end in other than completed. */
export const FAILED_STATES: JobState[] = ["dead", "cancelled"];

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
  return `dependency ${failed.id} was cancelled`;
}

// ---------------------------------------------------------------------------------------------
// What every backend refuses to store, or stores changed

/**
 * Throws a ValidationError for a job no backend can store. Conveyor refuses these requests
 * first; this keeps every store consistent for callers that use one directly.
 */
export function checkStorable(job: Pick<Job, "id" | "uniqueKey" | "tags">): void {
  if (job.uniqueKey?.includes("\0")) throw new ValidationError(`job ${job.id}: uniqueKey must not contain NUL characters`);
  // Only tags as Conveyor leaves them (valid, no repeats): what the tag indexes rely on.
  checkTagList(job.tags, `job ${job.id}`);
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
  return !f.queue && !f.state && !f.name && !f.scheduleId && (f.tags ?? []).length === 0 && f.createdFrom === undefined && f.createdBefore === undefined;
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
  for (const key of ["queue", "state", "name", "scheduleId"] as const) if (f[key]) out[key] = f[key]!;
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
    readonly reason: "unique_key" | "dependency",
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
  cancelledId: string | null;
  notCompleted: number;
}

export type FlowVerdict = Pick<FlowOutcome, "event" | "reason" | "jobId">;

/**
 * flow.failed as soon as a job is dead (reason "dead") or cancelled (reason "cancelled"),
 * flow.completed once every job has completed; otherwise no verdict yet.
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
  | { kind: "reconcile"; jobs: JobTransition[]; flowOutcomes: FlowOutcome[]; at: number }
  | { kind: "schedule-fire"; scheduleId: string; job: Job; at: number }
  /** Tags added to or removed from a job (addJobTags, removeJobTags); its state is unchanged. */
  | { kind: "tags"; job: Job; added: string[]; removed: string[]; at: number }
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
 * job.completed. Its tags come last, and only if it has any: a job without tags is recorded
 * exactly as before tags existed (docs/tags.md, "Events, webhooks and the event stream").
 */
export function jobSnapshot(job: Job, withResult: boolean): Json {
  const { payload: _payload, leaseToken: _token, result, backoff, tags, ...rest } = job;
  return { ...rest, backoff: backoff as Json, ...(withResult ? { result } : {}), ...(tags && tags.length > 0 ? { tags } : {}) } as Json;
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
        // The job's tags (the schedule's), if it has any: what a tag filter matches the event on.
        data: JSON.stringify({ scheduleId: e.scheduleId, jobId: e.job.id, ...(e.job.tags.length > 0 ? { tags: e.job.tags } : {}) }),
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
    case "job.tags_changed":
      return { added: e.added, removed: e.removed };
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
    tags: toTags(r.tags),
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
    details: safeParse<Json | null>(r.details as string | null | undefined, null),
  };
}

/** audit_log.details as stored: JSON text, or NULL. */
export function storedDetails(a: Pick<AuditInput, "details">): string | null {
  return a.details === undefined ? null : JSON.stringify(a.details);
}

/** An audit cursor (an entry's id) as a number; ValidationError if it isn't one. */
export function auditCursor(cursor: string | undefined): number | undefined {
  if (cursor === undefined) return undefined;
  if (!/^\d{1,15}$/.test(cursor)) throw new ValidationError("invalid cursor");
  return Number(cursor);
}
