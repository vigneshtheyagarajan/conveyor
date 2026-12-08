// Which events a reader of the event log wants: webhooks (their event types, queues and tags) and
// the event stream (GET /v1/events: its `types`, `queue`, `tags` and `tagMatch` parameters) both go
// through eventMatches, so a filter means the same thing in both places.
import type { Job, TagMatch } from "../core/types.js";
import { tagsMatch } from "../storage/shared.js";
import type { StoredEvent, TenantStore } from "../storage/store.js";

export interface EventFilter {
  /** Event types: "*" for all, an exact type ("job.completed"), or a prefix ending in "*" ("job.*"). */
  events: string[];
  /** Queues; empty: every queue. A flow verdict matches if any of the flow's jobs is in one; a batch's finish never does. */
  queues: string[];
  /** Only this batch's events and its jobs' (the event stream's `batch`); absent: any. */
  batchId?: string;
  /**
   * Workers (the event stream's `worker`); empty or left out: every event. An event matches if it
   * is about one of them: a worker event of it, or a job event whose worker it is (eventWorkerId).
   */
  workers?: string[];
  /**
   * Job ids (the event stream's `jobId`; webhooks have none): only events about these jobs (their
   * event's jobId; a flow verdict's is the job it names). Absent or empty: every job.
   */
  jobIds?: string[];
  /**
   * Tags (checked: filterTags); empty: any tags, or none. Matched as the job list matches them
   * (tagsMatch), against the tags the event recorded: see eventTags. A flow verdict matches if
   * any of the flow's jobs does.
   */
  tags: string[];
  /** "all" (the default): every one of `tags`; "any": at least one. */
  tagMatch: TagMatch;
}

/**
 * The worker an event is about: a worker event's own id, the worker of job.claimed or
 * job.released (workerId), or the worker the job's snapshot names (the one running it, or that
 * last ran it). Null for events about no worker (queue, schedule and flow events, a job never
 * claimed).
 */
export function eventWorkerId(e: StoredEvent): string | null {
  const d = e.data as { workerId?: unknown; job?: { workerId?: unknown } } | null;
  if (typeof d?.workerId === "string") return d.workerId;
  if (typeof d?.job?.workerId === "string") return d.job.workerId;
  return null;
}

/** Thrown by eventMatches for a flow event whose jobs weren't loaded (see loadFlows). */
export class MissingFlow extends Error {
  constructor(flowId: string) {
    super(`the jobs of flow ${flowId} weren't loaded`);
    this.name = "MissingFlow";
  }
}

export const isFlowEvent = (type: string) => type === "flow.completed" || type === "flow.failed";

/**
 * A batch's finish or whole-batch retry. It has no queue (a batch's jobs may be in any number of queues, and reading
 * them would scan the batch): a filter with queues doesn't match it.
 */
export const isBatchEvent = (type: string) => type === "batch.completed" || type === "batch.failed" || type === "batch.cancelled" || type === "batch.retried";

/**
 * The batch an event is about: a batch event's own, or (a job event) its job's batch; null for
 * anything else. (A batch's callback job is not one of its jobs: its events have none.)
 */
export function eventBatchId(e: StoredEvent): string | null {
  const data = e.data as { batchId?: unknown; job?: { batchId?: unknown } } | null;
  if (isBatchEvent(e.type)) return typeof data?.batchId === "string" ? data.batchId : null;
  const fromJob = data?.job?.batchId;
  return typeof fromJob === "string" ? fromJob : null;
}

/** Whether `type` is one of `patterns` ("*", exact, or a prefix ending in "*"). */
export function typeMatches(patterns: string[], type: string): boolean {
  return patterns.some((p) => p === "*" || p === type || (p.endsWith("*") && type.startsWith(p.slice(0, -1))));
}

/**
 * The tags an event recorded, for the events that carry a job: a job event's copy of the job, and
 * schedule.fired's job (its tags are in the event). Recorded when the event was written, so a
 * later change of the job's tags doesn't change which filters the event matches. [] for a job
 * without tags (nothing recorded), and for events without a job (queue events); undefined for a
 * flow verdict, whose jobs decide (eventMatches).
 */
export function eventTags(e: StoredEvent): string[] | undefined {
  if (isFlowEvent(e.type)) return undefined;
  const data = e.data as { job?: { tags?: unknown }; tags?: unknown } | null;
  const tags = e.type === "schedule.fired" ? data?.tags : data?.job?.tags;
  return Array.isArray(tags) ? tags.filter((t): t is string => typeof t === "string") : [];
}

/**
 * Whether `filter` wants `e`: its type, then its queue, then its tags. A flow verdict has no queue
 * or tags of its own: it matches if any one of the flow's jobs is in one of the queues and has the
 * tags (as they are when the verdict is read), so `flows` must hold its jobs (loadFlows);
 * otherwise MissingFlow is thrown. An event without a job (a queue paused or resumed) never
 * matches a tag filter.
 */
export function eventMatches(filter: EventFilter, e: StoredEvent, flows: Map<string, Job[]>): boolean {
  if (!typeMatches(filter.events, e.type)) return false;
  if (filter.batchId !== undefined && eventBatchId(e) !== filter.batchId) return false;
  if (filter.workers && filter.workers.length > 0) {
    const worker = eventWorkerId(e);
    if (worker === null || !filter.workers.includes(worker)) return false;
  }
  if (filter.jobIds?.length && (e.jobId === null || !filter.jobIds.includes(e.jobId))) return false;
  const tags = filter.tags ?? [];
  if (filter.queues.length === 0 && tags.length === 0) return true;
  if (isFlowEvent(e.type)) {
    const jobs = flows.get(e.flowId!);
    if (!jobs) throw new MissingFlow(e.flowId!);
    return jobs.some((j) => (filter.queues.length === 0 || filter.queues.includes(j.queue)) && tagsMatch(j.tags, tags, filter.tagMatch));
  }
  if (filter.queues.length > 0 && (e.queue === null || !filter.queues.includes(e.queue))) return false;
  return tagsMatch(eventTags(e)!, tags, filter.tagMatch);
}

/** The jobs of the flows of the flow events among `events` (read outside any transaction). */
export async function loadFlows(store: Pick<TenantStore, "listFlowJobs">, events: StoredEvent[], into = new Map<string, Job[]>()): Promise<Map<string, Job[]>> {
  for (const e of events) if (e.flowId && isFlowEvent(e.type) && !into.has(e.flowId)) into.set(e.flowId, await store.listFlowJobs(e.flowId));
  return into;
}
