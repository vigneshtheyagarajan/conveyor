// The metrics folded from the event log: what they are, how an event changes them, and how they
// are rendered. One place, so every process computes them the same way from the same events.
//
// The "metrics" consumer of the event log (MetricsFolder) turns each event into increments
// (foldEvents) and adds them to metric_samples in the transaction that moves its cursor: each
// event is counted once, whichever process folds it, and every process renders the same values
// from the table (renderSamples). Webhook delivery latency isn't an event: the dispatcher records
// it the same way (observe) when it records a delivery's success.
//
// Label cardinality is bounded: at most metricsMaxQueues distinct queue labels; a queue seen after
// that is counted under queue="other" (capQueues). Every other label takes its values from a fixed
// list (event types, bulk actions, their outcomes and skip reasons): never a tag, a filter, a job
// id or anything else a caller chooses (docs/tags.md, "Metrics of bulk actions").
//
// Bulk actions aren't events either: each call's apply step adds its samples (bulkSamples) in its
// own transaction, so a batch is counted once, exactly when it commits.
import type { TenantId } from "../core/tenant.js";
import { BULK_ACTIONS, BULK_SKIP_REASONS, type BulkAction } from "../core/types.js";
import type { BulkApplyResult, StoredEvent } from "../storage/store.js";

export interface FoldedMetric {
  name: string;
  help: string;
  /** A gauge here is a running total the stores keep up to date in each change's transaction. */
  type: "counter" | "histogram" | "gauge";
  /** Upper bounds of a histogram's buckets, in seconds (+Inf is implied). */
  buckets?: readonly number[];
}

/** Seconds: from milliseconds to an hour (queue wait, run time). */
const JOB_SECONDS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600] as const;

export const METRICS = {
  enqueued: { name: "conveyor_jobs_enqueued_total", help: "Jobs enqueued (and brought back by a retry), by queue", type: "counter" },
  completed: { name: "conveyor_jobs_completed_total", help: "Jobs completed successfully, by queue", type: "counter" },
  failed: { name: "conveyor_jobs_failed_total", help: "Job attempts that failed (reaped ones included), by queue", type: "counter" },
  dead: { name: "conveyor_jobs_dead_total", help: "Jobs moved to the dead state, by queue", type: "counter" },
  reaped: { name: "conveyor_jobs_reaped_total", help: "Jobs whose lease expired, by queue", type: "counter" },
  expired: { name: "conveyor_jobs_expired_total", help: "Jobs whose deadline passed before they started (expired without running), by queue", type: "counter" },
  cancelledByDependency: {
    name: "conveyor_jobs_cancelled_by_dependency_total",
    help: "Jobs cancelled without running because a dependency failed or was cancelled, by queue",
    type: "counter",
  },
  flows: { name: "conveyor_flows_finished_total", help: "Flow verdicts recorded, by event", type: "counter" },
  claimsThrottled: {
    name: "conveyor_claims_throttled_total",
    help: "Claims that got no job because a queue they named was out of rate-limit tokens (with jobs due); counted by each process, added every few seconds",
    type: "counter",
  },
  claimsGroupSkipped: {
    name: "conveyor_claims_group_skipped_total",
    help: "Claims that passed over a group at its per-group limit, by reason (concurrency, rate); counted by each process, added every few seconds",
    type: "counter",
  },
  agedClaims: {
    name: "conveyor_jobs_claimed_aged_total",
    help: "Jobs claimed because they had aged (priority aging: ready for at least their queue's agingMs), ahead of higher priorities",
    type: "counter",
  },
  batches: { name: "conveyor_batches_finished_total", help: "Batch finishes (a batch retried and finished again counts again), by outcome", type: "counter" },
  batchDuration: {
    name: "conveyor_batch_duration_seconds",
    help: "Batch duration: from a batch's creation to its finish (each finish of a retried batch counts)",
    type: "histogram",
    buckets: [1, 10, 60, 300, 900, 3600, 14400, 86400, 604800],
  },
  workerReleased: {
    name: "conveyor_worker_jobs_released_total",
    help: "Running jobs the worker sweep took from their workers, by queue and reason (worker_stale, drain_deadline), waiting again or (out of attempts) dead",
    type: "counter",
  },
  wait: {
    name: "conveyor_job_wait_seconds",
    help: "Queue wait: from when a job was due (its enqueue, or the run time it was given) to when a worker started it, by queue",
    type: "histogram",
    buckets: JOB_SECONDS,
  },
  duration: { name: "conveyor_job_duration_seconds", help: "Run duration: from a job's start to its completion, by queue", type: "histogram", buckets: JOB_SECONDS },
  blocked: {
    name: "conveyor_job_blocked_seconds",
    help: "Time a job spent blocked on its dependencies before it was released, by queue",
    type: "histogram",
    buckets: [0.1, 1, 10, 60, 300, 900, 3600, 14400, 86400],
  },
  breakerOpened: {
    name: "conveyor_breaker_opened_total",
    help: "Times a queue's circuit breaker opened, by queue and reason (threshold, probe_failed, forced)",
    type: "counter",
  },
  // Not folded from events (a probe that succeeds without closing the breaker records none): the
  // stores add it in the transaction that counts the probe's outcome (see probeSample).
  breakerProbes: {
    name: "conveyor_breaker_probes_total",
    help: "Outcomes of circuit breaker probes (jobs claimed while half-open), by queue and outcome (succeeded, failed)",
    type: "counter",
  },
  webhookLatency: {
    name: "conveyor_webhook_delivery_seconds",
    help: "Webhook delivery latency: from an event to its successful delivery, by the event's queue (none for flow verdicts)",
    type: "histogram",
    buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800],
  },
  // Retention (docs/retention.md). Not folded from events: the stores add them in the transaction
  // of the change itself (a pass, a replay batch, a purge batch, a restore, an import), so they are
  // the same in every process and a dry run (rolled back) counts nothing. Labels: the job's state,
  // or the outcome; never the queue or the tenant (each tenant's /metrics shows its own).
  deleted: { name: "conveyor_jobs_deleted_total", help: "Finished jobs retention deleted without archiving them, by state", type: "counter" },
  archived: { name: "conveyor_jobs_archived_total", help: "Finished jobs retention archived (and deleted), by state", type: "counter" },
  replayed: { name: "conveyor_jobs_replayed_total", help: "Dead jobs a replay examined, by outcome (replayed, or skipped: left dead)", type: "counter" },
  purged: { name: "conveyor_jobs_purged_total", help: "Dead jobs deleted for good by a purge, by state", type: "counter" },
  archivePurged: { name: "conveyor_archive_purged_total", help: "Archived jobs deleted for good by an archive purge, by state", type: "counter" },
  restored: { name: "conveyor_jobs_restored_total", help: "Archived jobs restored, by state", type: "counter" },
  archiveSize: { name: "conveyor_archive_jobs", help: "Jobs in the archive, by state", type: "gauge" },
  bulkCalls: {
    name: "conveyor_bulk_calls_total",
    help: "Bulk action calls (their apply step), by action and outcome: done (nothing more matched), more (more to do), quota (stopped by the job quota), failed (rolled back)",
    type: "counter",
  },
  bulkChanged: { name: "conveyor_bulk_jobs_changed_total", help: "Jobs bulk actions changed (matched jobs; their dependents not included), by action", type: "counter" },
  bulkDependents: {
    name: "conveyor_bulk_dependents_changed_total",
    help: "Dependents bulk actions changed along with the jobs they matched (cancelled, revived or released), by action",
    type: "counter",
  },
  bulkSkipped: { name: "conveyor_bulk_jobs_skipped_total", help: "Jobs bulk actions matched and left alone, by action and reason", type: "counter" },
  bulkApply: {
    name: "conveyor_bulk_apply_seconds",
    help: "How long a bulk action call's apply step took (its transaction, lock waits included), by action",
    type: "histogram",
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
  },
} as const satisfies Record<string, FoldedMetric>;

/** Increments of a retention metric for one tenant: `counts` by the value of label `label` (no queue label). */
export function labelledSamples(m: FoldedMetric, tenantId: TenantId, label: "state" | "outcome", counts: Record<string, number>): MetricSample[] {
  return Object.entries(counts)
    .filter(([, v]) => v !== 0)
    .map(([value, n]) => ({ tenantId, name: m.name, queue: "", labels: `${label}="${value}"`, le: "", value: n }));
}

/** What a bulk action call came to (the `outcome` label of conveyor_bulk_calls_total). */
export const BULK_OUTCOMES = ["done", "more", "quota", "failed"] as const;
export type BulkOutcome = (typeof BULK_OUTCOMES)[number];

/** An increment of one stored sample (metric_samples row). */
export interface MetricSample {
  /** The tenant whose events it counts: every sample belongs to one tenant. */
  tenantId: TenantId;
  name: string;
  /** The queue label; "" for a metric without one. */
  queue: string;
  /** Other labels, rendered: e.g. `event="flow.completed"`; "" for none. */
  labels: string;
  /** "" for a counter; a bucket's bound, "+Inf", "sum" or "count" for a histogram. */
  le: string;
  value: number;
}

/** The default of metricsMaxQueues: distinct queue labels a tenant's folded metrics keep. */
export const DEFAULT_MAX_QUEUE_LABELS = 100;

/** The queue label past the cap. */
export const OTHER_QUEUE = "other";

const counter = (m: FoldedMetric, tenantId: TenantId, queue: string, labels = "", value = 1): MetricSample => ({ tenantId, name: m.name, queue, labels, le: "", value });

/** One observation of a histogram: its bucket (the smallest bound it fits under, or +Inf), sum and count. */
export function observe(m: FoldedMetric, tenantId: TenantId, queue: string, seconds: number, labels = ""): MetricSample[] {
  const value = Math.max(0, seconds);
  const bound = m.buckets!.find((b) => value <= b);
  return [
    { tenantId, name: m.name, queue, labels, le: bound === undefined ? "+Inf" : String(bound), value: 1 },
    { tenantId, name: m.name, queue, labels, le: "sum", value },
    { tenantId, name: m.name, queue, labels, le: "count", value: 1 },
  ];
}

/**
 * The samples of one bulk action call's apply step (TenantStore.applyBulk): the call, by its
 * outcome; the jobs it changed, the dependents with them, and the jobs it skipped, by reason; and
 * how long it took. `res` undefined: it failed (rolled back; counted as such, and its time). No
 * queue label, and the other labels only from fixed lists, so a tenant has at most 3 x 4 call
 * series, 3 changed, 3 dependents, 3 x 5 skipped and 3 histograms, whatever its filters and tags.
 * Counts of zero add nothing.
 */
export function bulkSamples(tenantId: TenantId, action: BulkAction, res: Pick<BulkApplyResult, "changed" | "dependents" | "skipped" | "stoppedBy" | "more"> | undefined, seconds: number): MetricSample[] {
  if (!BULK_ACTIONS.includes(action)) throw new Error(`not a bulk action: ${String(action)}`);
  const outcome: BulkOutcome = res === undefined ? "failed" : res.stoppedBy === "quota" ? "quota" : res.more ? "more" : "done";
  const a = `action="${action}"`;
  const out = [counter(METRICS.bulkCalls, tenantId, "", `${a},outcome="${outcome}"`), ...observe(METRICS.bulkApply, tenantId, "", seconds, a)];
  if (!res) return out;
  if (res.changed > 0) out.push(counter(METRICS.bulkChanged, tenantId, "", a, res.changed));
  if (res.dependents > 0) out.push(counter(METRICS.bulkDependents, tenantId, "", a, res.dependents));
  for (const reason of BULK_SKIP_REASONS) if (res.skipped[reason] > 0) out.push(counter(METRICS.bulkSkipped, tenantId, "", `${a},reason="${reason}"`, res.skipped[reason]));
  return out;
}

interface JobData {
  job: { queue: string; runAt: number; startedAt: number | null; finishedAt: number | null; terminatedBy: string | null };
  blockedMs?: number;
  /** job.claimed: taken because it had aged. */
  aged?: boolean;
  /** A job the worker sweep took (job.released, job.dead): why. Only these two values become a label. */
  reason?: string;
}

/** The release reasons that become a label value: a fixed set, whatever the data holds. */
const RELEASE_REASONS = new Set(["worker_stale", "drain_deadline"]);
/** A probe's outcome, as the stores add it to conveyor_breaker_probes_total. */
export function probeSample(tenantId: TenantId, queue: string, outcome: "success" | "failure"): MetricSample {
  return counter(METRICS.breakerProbes, tenantId, queue, `outcome="${outcome === "success" ? "succeeded" : "failed"}"`);
}

/** What one event changes. */
export function foldEvent(e: StoredEvent): MetricSample[] {
  if (e.type === "flow.completed" || e.type === "flow.failed") return [counter(METRICS.flows, e.tenantId, "", `event="${e.type}"`)];
  if (e.type === "batch.completed" || e.type === "batch.failed" || e.type === "batch.cancelled") {
    // Bounded labels: the outcome (three values), never the batch's id or name.
    const f = e.data as unknown as { outcome: string; createdAt?: number; at: number };
    const outcome = ["completed", "failed", "cancelled"].includes(f.outcome) ? f.outcome : "other";
    return [counter(METRICS.batches, e.tenantId, "", `outcome="${outcome}"`), ...(typeof f.createdAt === "number" ? observe(METRICS.batchDuration, e.tenantId, "", (f.at - f.createdAt) / 1000) : [])];
  }
  if (e.type === "queue.breaker_opened") {
    const { queue, reason } = e.data as { queue: string; reason: string };
    return [counter(METRICS.breakerOpened, e.tenantId, queue, `reason="${reason}"`)];
  }
  if (!e.type.startsWith("job.")) return [];
  const { job, blockedMs, aged, reason } = e.data as unknown as JobData;
  const q = job.queue;
  const t = e.tenantId;
  // Taken from its worker by the sweep (a job.released, or a job.dead out of attempts).
  const released = reason !== undefined && RELEASE_REASONS.has(reason) ? [counter(METRICS.workerReleased, t, q, `reason="${reason}"`)] : [];
  switch (e.type) {
    case "job.enqueued":
      return [counter(METRICS.enqueued, t, q)];
    case "job.claimed":
      // Aged claims carry no queue label: a count for the whole tenant.
      return [...(job.startedAt === null ? [] : observe(METRICS.wait, t, q, (job.startedAt - job.runAt) / 1000)), ...(aged ? [counter(METRICS.agedClaims, t, "")] : [])];
    case "job.completed":
      return [counter(METRICS.completed, t, q), ...(job.startedAt !== null && job.finishedAt !== null ? observe(METRICS.duration, t, q, (job.finishedAt - job.startedAt) / 1000) : [])];
    case "job.failed":
      return [counter(METRICS.failed, t, q)];
    case "job.dead":
      return [counter(METRICS.dead, t, q), ...released];
    case "job.released":
      return released;
    case "job.reaped":
      return [counter(METRICS.reaped, t, q)];
    case "job.expired":
      return [counter(METRICS.expired, t, q)];
    case "job.unblocked":
      return observe(METRICS.blocked, t, q, (blockedMs ?? 0) / 1000);
    case "job.cancelled":
      return job.terminatedBy !== null ? [counter(METRICS.cancelledByDependency, t, q)] : [];
    default:
      return [];
  }
}

/** The increments of a batch of events, added up. */
export function foldEvents(events: StoredEvent[]): MetricSample[] {
  return mergeSamples(events.flatMap(foldEvent));
}

const sampleKey = (s: MetricSample) => `${s.tenantId}\u0000${s.name}\u0000${s.queue}\u0000${s.labels}\u0000${s.le}`;

/** Samples with the same key added up. */
export function mergeSamples(samples: MetricSample[]): MetricSample[] {
  const out = new Map<string, MetricSample>();
  for (const s of samples) {
    const k = sampleKey(s);
    const prev = out.get(k);
    out.set(k, prev ? { ...prev, value: prev.value + s.value } : { ...s });
  }
  return [...out.values()];
}

/**
 * Bound the queue labels of ONE tenant's samples: `known` are the queues that tenant already has
 * in the table. A new queue gets its own label while fewer than `cap` queues have one; after that
 * it is counted as "other". Used by the stores with the queues they read in the same transaction.
 * (The cap is per tenant: one tenant's queue names can't push another's into "other".)
 */
export function capQueues(samples: MetricSample[], known: Iterable<string>, cap: number): MetricSample[] {
  const queues = new Set([...known].filter((q) => q !== "" && q !== OTHER_QUEUE));
  return mergeSamples(
    samples.map((s) => {
      if (s.queue === "" || s.queue === OTHER_QUEUE || queues.has(s.queue)) return s;
      if (queues.size < cap) {
        queues.add(s.queue);
        return s;
      }
      return { ...s, queue: OTHER_QUEUE };
    }),
  );
}

const esc = (v: string) => v.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(/"/g, '\\"');

/** The label set of a sample, rendered (sorted by name, like the registry's), then `extra` (le). */
function labelText(s: Pick<MetricSample, "queue" | "labels">, extra?: string): string {
  const parts = [...(s.labels ? s.labels.split(",") : []), ...(s.queue !== "" ? [`queue="${esc(s.queue)}"`] : [])].sort();
  if (extra) parts.push(extra);
  return parts.length > 0 ? `{${parts.join(",")}}` : "";
}

/**
 * The folded metrics in Prometheus text format, from the stored samples: counters as they are;
 * histograms with cumulative buckets (_bucket{le=...}, then +Inf), _sum and _count.
 */
export function renderSamples(rows: MetricSample[]): string[] {
  const lines: string[] = [];
  for (const m of Object.values(METRICS) as FoldedMetric[]) {
    lines.push(`# HELP ${m.name} ${m.help}`, `# TYPE ${m.name} ${m.type}`);
    const mine = rows.filter((r) => r.name === m.name);
    const series = new Map<string, MetricSample[]>();
    for (const r of mine) series.set(`${r.queue}\u0000${r.labels}`, [...(series.get(`${r.queue}\u0000${r.labels}`) ?? []), r]);
    for (const rs of [...series.values()].sort((a, b) => labelText(a[0]!).localeCompare(labelText(b[0]!)))) {
      const s = rs[0]!;
      if (m.type === "counter" || m.type === "gauge") {
        lines.push(`${m.name}${labelText(s)} ${rs.reduce((n, r) => n + r.value, 0)}`);
        continue;
      }
      const count = (le: string) => rs.filter((r) => r.le === le).reduce((n, r) => n + r.value, 0);
      let cumulative = 0;
      for (const b of m.buckets!) {
        cumulative += count(String(b));
        lines.push(`${m.name}_bucket${labelText(s, `le="${b}"`)} ${cumulative}`);
      }
      lines.push(`${m.name}_bucket${labelText(s, 'le="+Inf"')} ${count("count")}`);
      lines.push(`${m.name}_sum${labelText(s)} ${count("sum")}`);
      lines.push(`${m.name}_count${labelText(s)} ${count("count")}`);
    }
  }
  return lines;
}
