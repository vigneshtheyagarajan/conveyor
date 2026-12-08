// Which events a reader of the event log wants: webhooks (their event types, queues and tags) and
// the event stream (GET /v1/events: its `types`, `queue`, `tags` and `tagMatch` parameters) both go
// through eventMatches, so a filter means the same thing in both places.
import type { Job, TagMatch } from "../core/types.js";
import { tagsMatch } from "../storage/shared.js";
import type { StoredEvent, TenantStore } from "../storage/store.js";

export interface EventFilter {
  /** Event types: "*" for all, an exact type ("job.completed"), or a prefix ending in "*" ("job.*"). */
  events: string[];
  /** Queues; empty: every queue. A flow verdict matches if any of the flow's jobs is in one. */
  queues: string[];
  /**
   * Tags (checked: filterTags); empty: any tags, or none. Matched as the job list matches them
   * (tagsMatch), against the tags the event recorded: see eventTags. A flow verdict matches if
   * any of the flow's jobs does.
   */
  tags: string[];
  /** "all" (the default): every one of `tags`; "any": at least one. */
  tagMatch: TagMatch;
}

/** Thrown by eventMatches for a flow event whose jobs weren't loaded (see loadFlows). */
export class MissingFlow extends Error {
  constructor(flowId: string) {
    super(`the jobs of flow ${flowId} weren't loaded`);
    this.name = "MissingFlow";
  }
}

export const isFlowEvent = (type: string) => type === "flow.completed" || type === "flow.failed";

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
