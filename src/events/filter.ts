// Which events a reader of the event log wants: webhooks (their event types and queues) and the
// event stream (GET /v1/events: its `types` and `queue` parameters) both go through eventMatches,
// so a filter means the same thing in both places.
import type { Job } from "../core/types.js";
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
 * Whether `filter` wants `e`: its type, then its queue. A flow verdict has no queue of its own: it
 * matches a queue filter if any of the flow's jobs is in one of the queues, so `flows` must hold
 * its jobs (loadFlows); otherwise MissingFlow is thrown.
 */
export function eventMatches(filter: EventFilter, e: StoredEvent, flows: Map<string, Job[]>): boolean {
  if (!typeMatches(filter.events, e.type)) return false;
  if (filter.batchId !== undefined && eventBatchId(e) !== filter.batchId) return false;
  if (filter.workers && filter.workers.length > 0) {
    const worker = eventWorkerId(e);
    if (worker === null || !filter.workers.includes(worker)) return false;
  }
  if (filter.jobIds?.length && (e.jobId === null || !filter.jobIds.includes(e.jobId))) return false;
  if (filter.queues.length === 0) return true;
  if (isFlowEvent(e.type)) {
    const jobs = flows.get(e.flowId!);
    if (!jobs) throw new MissingFlow(e.flowId!);
    return jobs.some((j) => filter.queues.includes(j.queue));
  }
  return e.queue !== null && filter.queues.includes(e.queue);
}

/** The jobs of the flows of the flow events among `events` (read outside any transaction). */
export async function loadFlows(store: Pick<TenantStore, "listFlowJobs">, events: StoredEvent[], into = new Map<string, Job[]>()): Promise<Map<string, Job[]>> {
  for (const e of events) if (e.flowId && isFlowEvent(e.type) && !into.has(e.flowId)) into.set(e.flowId, await store.listFlowJobs(e.flowId));
  return into;
}
