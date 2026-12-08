import { describe, expect, it } from "vitest";
import type { Conveyor } from "../../src/core/conveyor.js";
import type { BatchState, GroupGauges, Job, QueueCounts, QueueSettings } from "../../src/core/types.js";
import { conveyorMetrics, DEPRECATED_GROUP_LIMIT_METRIC, GROUP_WAITING_CAP } from "../../src/metrics/conveyor-metrics.js";
import { foldEvents, type MetricSample } from "../../src/metrics/fold.js";
import type { MetricsFolder } from "../../src/metrics/folder.js";
import { emptyCounts, type EventLogStats, type StoredEvent } from "../../src/storage/store.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";

const noEvents: EventLogStats = { rows: 0, unsequenced: 0, oldestUnsequencedAt: null, lastPosition: 0, oldestPosition: null, consumers: [] };

/**
 * A conveyor whose store answers the scrape's reads. The folded metrics come from `samples` (what
 * the stores keep in metric_samples); the folder is a stub that counts its calls.
 */
function fakeConveyor(
  queues: Record<string, Partial<QueueCounts>>,
  log: EventLogStats = noEvents,
  eventMaxRows = 1_000_000,
  samples: MetricSample[] = [],
  batches: Partial<Record<BatchState, number>> = {},
  overdue: Record<string, number> = {},
  groups: GroupGauges = { groups: [], truncated: false },
  metricsMaxGroups = 50,
) {
  const gaugeCalls: { limit: number; countCap: number }[] = [];
  const store = {
    groupGauges: async (opts: { limit: number; countCap: number }) => (gaugeCalls.push(opts), groups),
    countBatches: async () => ({ open: 0, running: 0, completed: 0, failed: 0, cancelled: 0, ...batches }),
    countOverdue: async () => overdue,
    listQueues: async () => Object.keys(queues).map((name) => ({ name }) as QueueSettings),
    countJobs: async (q: string) => ({ ...emptyCounts(), ...queues[q] }),
    eventLogStats: async () => log,
    countDeliveries: async () => ({}),
    listMetricSamples: async () => samples,
    countWorkers: async () => ({ active: 0, draining: 0, stale: 0, left: 0 }),
    countUnroutableJobs: async () => 0,
    jobLogUsage: async () => logUsage,
    getTenant: async () => ({ jobLogCaps: { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: ownTenantCap } }),
  };
  const clock = { now: () => 100_000 };
  const folds = { n: 0 };
  const folder = { fold: async () => (folds.n++, 0) } as unknown as MetricsFolder;
  return { conveyor: { store, system: store, tenant: DEFAULT_TENANT, clock, config: { eventMaxRows, metricsMaxGroups, jobLogMaxTenantBytes: 1_073_741_824 } } as unknown as Conveyor, queues, folder, folds, gaugeCalls };
}

/** What the fake store's jobLogUsage answers, and the tenant's own tenant cap (null: the server's). */
let logUsage = { lines: 0, bytes: 0, droppedTotal: 0, prunedTotal: 0, cappedJobs: 0 };
let ownTenantCap: number | null = null;

let id = 0;
const job = (over: Partial<Job>) => ({ tenantId: DEFAULT_TENANT, queue: "q", runAt: 0, startedAt: null, finishedAt: null, terminatedBy: null, ...over }) as Job;
const ev = (type: string, j: Partial<Job> = {}, extra: Record<string, unknown> = {}): StoredEvent => ({
  id: ++id,
  tenantId: j.tenantId ?? DEFAULT_TENANT,
  position: id,
  uid: `e${id}`,
  type,
  jobId: "j",
  queue: j.queue ?? "q",
  flowId: null,
  orderKey: "j",
  data: { job: job(j), from: null, cause: null, ...extra } as never,
  traceparent: null,
  at: 0,
});
const line = (text: string, prefix: string) => text.split("\n").find((l) => l.startsWith(prefix));

/** /metrics as it renders the samples folded from `events`. */
async function scrape(events: StoredEvent[]): Promise<string> {
  const { conveyor, folder } = fakeConveyor({}, noEvents, 1_000_000, foldEvents(events));
  return conveyorMetrics(conveyor, { folder }).render();
}

describe("conveyorMetrics", () => {
  it("folds before it reads the samples at each scrape", async () => {
    const { conveyor, folder, folds } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor, { folder });
    await reg.render();
    await reg.render();
    expect(folds.n).toBe(2);
  });

  it("a tenant's registry (global: false) has only its own consumers and none of the log-wide or process-wide gauges", async () => {
    const other = tenantId("acme");
    const log: EventLogStats = {
      rows: 12,
      unsequenced: 2,
      oldestUnsequencedAt: null,
      lastPosition: 40,
      oldestPosition: 30,
      consumers: [
        { tenantId: DEFAULT_TENANT, name: "webhook:mine", position: 35, updatedAt: 0, backlog: 7, oldestUnprocessedAt: null },
        { tenantId: other, name: "webhook:theirs", position: 35, updatedAt: 0, backlog: 9, oldestUnprocessedAt: null },
        { tenantId: "" as never, name: "metrics", position: 40, updatedAt: 0, backlog: 2, oldestUnprocessedAt: null },
      ],
    };
    const f = fakeConveyor({}, log);
    const text = await conveyorMetrics(f.conveyor, { folder: f.folder, global: false }).render();
    expect(line(text, "conveyor_event_consumer_backlog{")).toBe('conveyor_event_consumer_backlog{consumer="webhook:mine"} 7');
    expect(text).not.toContain("webhook:theirs");
    expect(text).not.toContain('consumer="metrics"');
    expect(text).not.toMatch(/^conveyor_event_log_rows /m); // log-wide: declared, but no series for a tenant
  });

  it("counts lifecycle events per queue", async () => {
    const text = await scrape([ev("job.enqueued"), ev("job.enqueued", { queue: "other" }), ev("job.failed"), ev("job.dead"), ev("job.reaped")]);
    expect(line(text, 'conveyor_jobs_enqueued_total{queue="q"}')).toBe('conveyor_jobs_enqueued_total{queue="q"} 1');
    expect(line(text, 'conveyor_jobs_enqueued_total{queue="other"}')).toBe('conveyor_jobs_enqueued_total{queue="other"} 1');
    expect(line(text, "conveyor_jobs_failed_total{")).toBe('conveyor_jobs_failed_total{queue="q"} 1');
    expect(line(text, "conveyor_jobs_dead_total{")).toBe('conveyor_jobs_dead_total{queue="q"} 1');
    expect(line(text, "conveyor_jobs_reaped_total{")).toBe('conveyor_jobs_reaped_total{queue="q"} 1');
  });

  it("observes wait time (run_at to start) and duration (start to completion) in seconds", async () => {
    const text = await scrape([
      ev("job.claimed", { runAt: 1000, startedAt: 3500 }),
      ev("job.claimed", { runAt: 5000, startedAt: 4000 }), // clock skew: clamped to 0
      ev("job.claimed", { startedAt: null }), // ignored
      ev("job.completed", { startedAt: 1000, finishedAt: 1250 }),
      ev("job.completed", { startedAt: null, finishedAt: 1250 }),
    ]);
    expect(line(text, "conveyor_job_wait_seconds_sum")).toBe('conveyor_job_wait_seconds_sum{queue="q"} 2.5');
    expect(line(text, "conveyor_job_wait_seconds_count")).toBe('conveyor_job_wait_seconds_count{queue="q"} 2');
    expect(line(text, 'conveyor_job_wait_seconds_bucket{queue="q",le="0.005"}')).toBe('conveyor_job_wait_seconds_bucket{queue="q",le="0.005"} 1');
    expect(line(text, 'conveyor_job_wait_seconds_bucket{queue="q",le="2.5"}')).toBe('conveyor_job_wait_seconds_bucket{queue="q",le="2.5"} 2');
    expect(line(text, "conveyor_job_duration_seconds_sum")).toBe('conveyor_job_duration_seconds_sum{queue="q"} 0.25');
    expect(line(text, "conveyor_job_duration_seconds_count")).toBe('conveyor_job_duration_seconds_count{queue="q"} 1');
    expect(line(text, "conveyor_jobs_completed_total{")).toBe('conveyor_jobs_completed_total{queue="q"} 2');
  });

  it("observes time spent blocked, in seconds, when a job is released", async () => {
    const text = await scrape([
      ev("job.unblocked", {}, { blockedMs: 2500 }),
      ev("job.unblocked", {}, { blockedMs: 0 }), // released at insert: its dependencies had finished
      ev("job.unblocked", { queue: "other" }, { blockedMs: 7_200_000 }),
    ]);
    expect(line(text, 'conveyor_job_blocked_seconds_sum{queue="q"}')).toBe('conveyor_job_blocked_seconds_sum{queue="q"} 2.5');
    expect(line(text, 'conveyor_job_blocked_seconds_count{queue="q"}')).toBe('conveyor_job_blocked_seconds_count{queue="q"} 2');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="q",le="1"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="q",le="1"} 1');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="other",le="3600"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="other",le="3600"} 0');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="other",le="14400"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="other",le="14400"} 1');
  });

  it("counts jobs cancelled by a dependency, but not jobs cancelled directly", async () => {
    const text = await scrape([ev("job.cancelled", { terminatedBy: "parent" }), ev("job.cancelled", { terminatedBy: "parent" }), ev("job.cancelled")]);
    expect(line(text, "conveyor_jobs_cancelled_by_dependency_total{")).toBe('conveyor_jobs_cancelled_by_dependency_total{queue="q"} 2');
  });

  it("counts flow verdicts by event", async () => {
    const text = await scrape([ev("flow.completed"), ev("flow.failed"), ev("flow.failed")]);
    expect(line(text, 'conveyor_flows_finished_total{event="flow.completed"}')).toBe('conveyor_flows_finished_total{event="flow.completed"} 1');
    expect(line(text, 'conveyor_flows_finished_total{event="flow.failed"}')).toBe('conveyor_flows_finished_total{event="flow.failed"} 2');
  });

  it("reports batches by state from the store at scrape time (conveyor_batches), every state, labelled by state only", async () => {
    const f = fakeConveyor({}, noEvents, 1_000_000, [], { open: 2, running: 5, failed: 1 });
    const text = await conveyorMetrics(f.conveyor, { folder: f.folder }).render();
    expect(text.split("\n").filter((l) => l.startsWith("conveyor_batches{")).sort()).toEqual([
      'conveyor_batches{state="cancelled"} 0',
      'conveyor_batches{state="completed"} 0',
      'conveyor_batches{state="failed"} 1',
      'conveyor_batches{state="open"} 2',
      'conveyor_batches{state="running"} 5',
    ]);
  });

  it("counts finished batches by outcome, and observes their duration (creation to finish): no batch id or name among the labels", async () => {
    const finish = (outcome: string, createdAt: number, at: number): StoredEvent => ({
      ...ev("job.enqueued"),
      type: `batch.${outcome}`,
      jobId: null,
      queue: null,
      orderKey: "batch:b",
      data: { batchId: `secret-batch-id-${outcome}`, name: "secret name", outcome, counts: {}, total: 1, createdAt, callbackJobId: null, at } as never,
      at,
    });
    const text = await scrape([finish("completed", 0, 30_000), finish("completed", 0, 5_000), finish("failed", 0, 7_200_000), finish("cancelled", 1000, 1500)]);
    expect(line(text, 'conveyor_batches_finished_total{outcome="completed"}')).toBe('conveyor_batches_finished_total{outcome="completed"} 2');
    expect(line(text, 'conveyor_batches_finished_total{outcome="failed"}')).toBe('conveyor_batches_finished_total{outcome="failed"} 1');
    expect(line(text, 'conveyor_batches_finished_total{outcome="cancelled"}')).toBe('conveyor_batches_finished_total{outcome="cancelled"} 1');
    // 30 s and 5 s under 60, 0.5 s under 1, two hours under 14400.
    expect(line(text, 'conveyor_batch_duration_seconds_bucket{le="1"}')).toBe('conveyor_batch_duration_seconds_bucket{le="1"} 1');
    expect(line(text, 'conveyor_batch_duration_seconds_bucket{le="60"}')).toBe('conveyor_batch_duration_seconds_bucket{le="60"} 3');
    expect(line(text, 'conveyor_batch_duration_seconds_bucket{le="14400"}')).toBe('conveyor_batch_duration_seconds_bucket{le="14400"} 4');
    expect(line(text, "conveyor_batch_duration_seconds_count")).toBe("conveyor_batch_duration_seconds_count 4");
    expect(line(text, "conveyor_batch_duration_seconds_sum")).toBe("conveyor_batch_duration_seconds_sum 7235.5");
    expect(text).not.toContain("secret");
    // A batch's retry is not a finish.
    expect(await scrape([{ ...finish("completed", 0, 1), type: "batch.retried" }])).not.toMatch(/^conveyor_batches_finished_total\{/m);
  });

  it("counts expired jobs per queue (job.expired), and reports overdue jobs per queue at scrape time", async () => {
    const samples = foldEvents([ev("job.expired", { queue: "late" }), ev("job.expired", { queue: "late" }), ev("job.expired", { queue: "other" })]);
    const { conveyor, folder } = fakeConveyor({}, noEvents, 1_000_000, samples, {}, { late: 3 });
    const text = await conveyorMetrics(conveyor, { folder }).render();
    expect(line(text, 'conveyor_jobs_expired_total{queue="late"}')).toBe('conveyor_jobs_expired_total{queue="late"} 2');
    expect(line(text, 'conveyor_jobs_expired_total{queue="other"}')).toBe('conveyor_jobs_expired_total{queue="other"} 1');
    expect(line(text, "conveyor_jobs_overdue{")).toBe('conveyor_jobs_overdue{queue="late"} 3');
    // Nothing overdue: no series at all.
    expect(await conveyorMetrics(fakeConveyor({}).conveyor, { folder }).render()).not.toContain("conveyor_jobs_overdue{");
  });

  it("declares each metric once", async () => {
    const text = await scrape([ev("job.enqueued")]);
    const types = text.split("\n").filter((l) => l.startsWith("# TYPE "));
    expect(new Set(types).size).toBe(types.length);
    expect(new Set(types.map((l) => l.split(" ")[2])).size).toBe(types.length);
  });

  it("reports each group with a limit the store returns: its running and waiting jobs and its limit, and whether more were left out", async () => {
    const groups: GroupGauges = {
      groups: [
        { queue: "emails", concurrencyKey: "customer:1", limit: 2, active: 2, waiting: 7 },
        { queue: "emails", concurrencyKey: 'odd "key" \\ here\n', limit: 5, active: 1, waiting: 0 },
      ],
      truncated: true,
    };
    const { conveyor, gaugeCalls } = fakeConveyor({}, noEvents, 1_000_000, [], {}, {}, groups, 20);
    const text = await conveyorMetrics(conveyor, { folder: fakeConveyor({}).folder }).render();
    const lines = text.split("\n").filter((l) => l.startsWith("conveyor_group_"));
    expect(lines).toEqual([
      'conveyor_group_jobs{key="customer:1",queue="emails",state="active"} 2',
      'conveyor_group_jobs{key="customer:1",queue="emails",state="waiting"} 7',
      'conveyor_group_jobs{key="odd \\"key\\" \\\\ here\\n",queue="emails",state="active"} 1',
      'conveyor_group_jobs{key="odd \\"key\\" \\\\ here\\n",queue="emails",state="waiting"} 0',
      'conveyor_group_limit{key="customer:1",queue="emails"} 2',
      'conveyor_group_limit{key="odd \\"key\\" \\\\ here\\n",queue="emails"} 5',
      // The limit's deprecated metric, kept for one release: the same values.
      'conveyor_group_max_active{key="customer:1",queue="emails"} 2',
      'conveyor_group_max_active{key="odd \\"key\\" \\\\ here\\n",queue="emails"} 5',
      "conveyor_group_metrics_truncated 1",
    ]);
    expect(text).toContain(`# HELP ${DEPRECATED_GROUP_LIMIT_METRIC} Deprecated: use conveyor_group_limit (the same values); removed in the next release`);
    // The store is asked for at most CONVEYOR_METRICS_MAX_GROUPS groups, their waiting jobs counted up to the cap.
    expect(gaugeCalls).toEqual([{ limit: 20, countCap: GROUP_WAITING_CAP }]);
  });

  it("has no group series, and asks the store nothing, with CONVEYOR_METRICS_MAX_GROUPS=0", async () => {
    const { conveyor, gaugeCalls } = fakeConveyor({}, noEvents, 1_000_000, [], {}, {}, { groups: [{ queue: "q", concurrencyKey: "k", limit: 1, active: 1, waiting: 1 }], truncated: false }, 0);
    const text = await conveyorMetrics(conveyor, { folder: fakeConveyor({}).folder }).render();
    expect(text.split("\n").filter((l) => l.startsWith("conveyor_group_"))).toEqual([]);
    expect(gaugeCalls).toEqual([]);
  });

  it("reports blocked jobs per queue in conveyor_queue_jobs", async () => {
    const { conveyor } = fakeConveyor({ q: { blocked: 4 }, r: {} });
    const text = await conveyorMetrics(conveyor, { folder: fakeConveyor({}).folder }).render();
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="blocked"}')).toBe('conveyor_queue_jobs{queue="q",state="blocked"} 4');
    expect(line(text, 'conveyor_queue_jobs{queue="r",state="blocked"}')).toBe('conveyor_queue_jobs{queue="r",state="blocked"} 0');
  });

  it("reports queue depth by state from the store at scrape time", async () => {
    const { conveyor, queues, folder } = fakeConveyor({ q: { waiting: 3, active: 1 } });
    const reg = conveyorMetrics(conveyor, { folder });
    let text = await reg.render();
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="waiting"}')).toBe('conveyor_queue_jobs{queue="q",state="waiting"} 3');
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="dead"}')).toBe('conveyor_queue_jobs{queue="q",state="dead"} 0');
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="expired"}')).toBe('conveyor_queue_jobs{queue="q",state="expired"} 0');
    expect(text.match(/^conveyor_queue_jobs\{/gm)).toHaveLength(8);

    delete queues.q;
    queues.r = { completed: 2 };
    text = await reg.render();
    expect(text).not.toContain('queue="q",state=');
    expect(line(text, 'conveyor_queue_jobs{queue="r",state="completed"}')).toBe('conveyor_queue_jobs{queue="r",state="completed"} 2');
  });

  it("reports the event log from the database at scrape time: rows, unsequenced, rows over the cap, each consumer's backlog and its age", async () => {
    const log: EventLogStats = {
      rows: 12,
      unsequenced: 2,
      oldestUnsequencedAt: 99_000,
      lastPosition: 40,
      oldestPosition: 30,
      consumers: [
        { tenantId: "" as never, name: "webhooks", position: 35, updatedAt: 0, backlog: 7, oldestUnprocessedAt: 70_000 },
        { tenantId: "" as never, name: "metrics", position: 40, updatedAt: 0, backlog: 2, oldestUnprocessedAt: null },
      ],
    };
    const f = fakeConveyor({}, log, 10);
    const text = await conveyorMetrics(f.conveyor, { folder: f.folder }).render();
    expect(line(text, "conveyor_event_log_rows ")).toBe("conveyor_event_log_rows 12");
    expect(line(text, "conveyor_event_log_unsequenced ")).toBe("conveyor_event_log_unsequenced 2");
    expect(line(text, "conveyor_event_log_last_position ")).toBe("conveyor_event_log_last_position 40");
    expect(line(text, "conveyor_event_log_over_cap ")).toBe("conveyor_event_log_over_cap 2");
    expect(line(text, 'conveyor_event_consumer_backlog{consumer="webhooks"}')).toBe('conveyor_event_consumer_backlog{consumer="webhooks"} 7');
    expect(line(text, 'conveyor_event_consumer_backlog_seconds{consumer="webhooks"}')).toBe('conveyor_event_consumer_backlog_seconds{consumer="webhooks"} 30');
    expect(line(text, 'conveyor_event_consumer_backlog_seconds{consumer="metrics"}')).toBe('conveyor_event_consumer_backlog_seconds{consumer="metrics"} 0');
    // No cap: nothing is over it.
    const g = fakeConveyor({}, log, 0);
    expect(line(await conveyorMetrics(g.conveyor, { folder: g.folder }).render(), "conveyor_event_log_over_cap ")).toBe("conveyor_event_log_over_cap 0");
  });
});

describe("job log metrics", () => {
  it("six series for the tenant, from its counters row, with no label: lines and bytes kept, its tenant cap, and lifetime dropped, pruned and capped", async () => {
    logUsage = { lines: 120, bytes: 9000, droppedTotal: 7, prunedTotal: 300, cappedJobs: 2 };
    ownTenantCap = null;
    const f = fakeConveyor({});
    const text = await conveyorMetrics(f.conveyor, { folder: f.folder, global: false }).render();
    const series = text.split("\n").filter((l) => l.startsWith("conveyor_job_log_"));
    expect(series).toEqual([
      "conveyor_job_log_lines 120",
      "conveyor_job_log_bytes 9000",
      "conveyor_job_log_tenant_cap_bytes 1073741824",
      "conveyor_job_log_dropped_lines_total 7",
      "conveyor_job_log_pruned_lines_total 300",
      "conveyor_job_log_capped_jobs_total 2",
    ]);
    expect(text).toContain("# TYPE conveyor_job_log_dropped_lines_total counter");
    expect(text).toContain("# TYPE conveyor_job_log_lines gauge");
    // A tenant cap of its own is shown instead of the server's.
    ownTenantCap = 5_000_000;
    const own = await conveyorMetrics(f.conveyor, { folder: f.folder, global: false }).render();
    expect(line(own, "conveyor_job_log_tenant_cap_bytes ")).toBe("conveyor_job_log_tenant_cap_bytes 5000000");
    logUsage = { lines: 0, bytes: 0, droppedTotal: 0, prunedTotal: 0, cappedJobs: 0 };
    ownTenantCap = null;
  });
});
