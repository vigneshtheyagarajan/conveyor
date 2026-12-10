import type { Conveyor } from "../core/conveyor.js";
import type { WebhookDispatcher } from "../webhooks/dispatcher.js";
import type { EventStreams } from "../api/event-stream.js";
import { BATCH_STATES, JOB_STATES, WORKER_STATES, type BreakerStatus } from "../core/types.js";
import { GONE_WORKERS_COUNTED, UNROUTABLE_SCAN } from "../storage/shared.js";
import { hoursAt } from "../core/hours.js";
import { MetricsRegistry } from "./registry.js";
import { renderSamples, type MetricSample } from "./fold.js";
import { MetricsFolder } from "./folder.js";
import { flushClaimStats } from "./claim-stats.js";

/** How far the group metrics count a group's waiting jobs (a value at this cap means at least that many). */
export const GROUP_WAITING_CAP = 1000;

/**
 * The group limit's metric under its first name, kept for one release next to conveyor_group_limit
 * (the same values): dashboards and alerts have that long to move. Remove it in the next release.
 */
export const DEPRECATED_GROUP_LIMIT_METRIC = "conveyor_group_max_active";

/** The values of conveyor_breaker_state. */
export const BREAKER_STATE_VALUES: Record<BreakerStatus, number> = { closed: 0, half_open: 1, open: 2, forced_open: 3 };

/**
 * The metrics of /metrics for one tenant (the Conveyor's): the counters and histograms folded from
 * the event log (the same in every process: src/metrics/fold.ts; only this tenant's samples),
 * folded up to date at each scrape; gauges read from the database at scrape time (this tenant's
 * queues, deliveries and event consumers); and, unless `global` is false, the process-wide and
 * log-wide ones (webhook attempts, event streams, the log's size and position), which cover every
 * tenant: the server gives them to its own tenant's registry only.
 */
export function conveyorMetrics(
  conveyor: Conveyor,
  opts: { webhooks?: WebhookDispatcher; streams?: EventStreams; folder?: MetricsFolder; global?: boolean } = {},
): MetricsRegistry {
  const reg = new MetricsRegistry();
  const global = opts.global ?? true;
  const folder = opts.folder ?? new MetricsFolder(conveyor);
  const depth = reg.gauge("conveyor_queue_jobs", "Jobs by queue and state (including blocked: waiting for dependencies)");
  const batches = reg.gauge("conveyor_batches", "Batches by state (open, running, completed, failed, cancelled)");
  const overdue = reg.gauge("conveyor_jobs_overdue", "Waiting and delayed jobs past their deadline that the expiry sweep hasn't marked expired yet (the claim refuses them), by queue");
  const logRows = reg.gauge("conveyor_event_log_rows", "Events in the event log");
  const logUnsequenced = reg.gauge("conveyor_event_log_unsequenced", "Events waiting for their position (PostgreSQL)");
  const logLastPosition = reg.gauge("conveyor_event_log_last_position", "The last position given in the event log");
  const logOverCap = reg.gauge("conveyor_event_log_over_cap", "Events in the log above its row cap (CONVEYOR_EVENT_MAX_ROWS): unprocessed ones, which are kept");
  const backlog = reg.gauge("conveyor_event_consumer_backlog", "Events an event consumer has not processed yet, by consumer");
  const deliveries = reg.gauge("conveyor_webhook_deliveries", "Webhook deliveries by status (pending, succeeded, failed: out of attempts)");
  const attempts = reg.counter("conveyor_webhook_attempts_total", "Webhook delivery attempts made by this process, by outcome");
  const streamsOpen = reg.gauge("conveyor_event_streams", "Event streams (GET /v1/events) open in this process");
  const streamBytes = reg.counter("conveyor_event_stream_bytes_total", "Bytes this process wrote to event streams");
  const streamsSlow = reg.counter("conveyor_event_streams_closed_slow_total", "Event streams this process closed because their client didn't keep up");
  const breakerState = reg.gauge(
    "conveyor_breaker_state",
    "A queue's circuit breaker, for each queue that has one: 0 closed, 1 half-open (its cool-down has passed), 2 open, 3 forced open",
  );
  const hoursOpen = reg.gauge(
    "conveyor_queue_hours_open",
    "Whether a queue's hours have it open now (1) or closed (0), worked out from the clock at scrape time; only queues with hours (pausing is separate)",
  );
  const backlogAge = reg.gauge("conveyor_event_consumer_backlog_seconds", "Age of an event consumer's oldest unprocessed event (0 if none), by consumer");
  // The worker registry. Labels are fixed sets (a worker's state); never a worker's id, name or
  // labels, which are unbounded.
  const workers = reg.gauge(
    "conveyor_workers",
    `Registered workers by state (active, draining, stale, left; stale and left, kept until retention removes them, counted up to ${GONE_WORKERS_COUNTED} each)`,
  );
  const unroutable = reg.gauge(
    "conveyor_unroutable_jobs",
    `Waiting jobs whose required labels no active worker has, among the ${UNROUTABLE_SCAN} newest waiting jobs that require labels (so at most ${UNROUTABLE_SCAN})`,
  );
  const groupJobs = reg.gauge(
    "conveyor_group_jobs",
    `Jobs of a concurrency group with a limit, by queue, key and state (active, or waiting: counted up to ${GROUP_WAITING_CAP}); at most CONVEYOR_METRICS_MAX_GROUPS groups, full ones first`,
  );
  const groupLimit = reg.gauge("conveyor_group_limit", "A concurrency group's limit, by queue and key; the same groups as conveyor_group_jobs");
  const deprecatedGroupLimit = reg.gauge(DEPRECATED_GROUP_LIMIT_METRIC, "Deprecated: use conveyor_group_limit (the same values); removed in the next release");
  const groupsTruncated = reg.gauge("conveyor_group_metrics_truncated", "1 if the tenant has more group limits than CONVEYOR_METRICS_MAX_GROUPS (some groups have no series), else 0");

  // Job logs (docs/job-logs.md, "Metrics"): this tenant's, from its one counters row. No label at
  // all (no job, attempt, queue or level), so six series per tenant whatever it runs; and a scrape
  // reads one row, never a line.
  const logLines = reg.gauge("conveyor_job_log_lines", "Job log lines kept (stored and not pruned) of this tenant's jobs");
  const logBytes = reg.gauge("conveyor_job_log_bytes", "Bytes of the job log lines kept: what the tenant's job log cap counts");
  const logCap = reg.gauge("conveyor_job_log_tenant_cap_bytes", "The tenant's job log cap: its own, or the server's setting");
  const logDropped = reg.counter("conveyor_job_log_dropped_lines_total", "Job log lines not stored (past a cap, or dropped by a worker's writer), over the tenant's life");
  const logPruned = reg.counter("conveyor_job_log_pruned_lines_total", "Job log lines removed by retention, over the tenant's life");
  const logCapped = reg.counter("conveyor_job_log_capped_jobs_total", "Jobs that had a log line refused for a cap, each counted once, over the tenant's life");

  let folded: MetricSample[] = [];
  reg.collect(async () => {
    await folder.fold();
    // This process's claim counts (docs/fairness.md): written now, so a scrape shows its own
    // claims at once; other processes write theirs every few seconds (ClaimStatsFlusher).
    await flushClaimStats(conveyor.system).catch(() => undefined);
    folded = await conveyor.store.listMetricSamples();
  });
  reg.section(() => renderSamples(folded));

  // From the database at scrape time, so right whichever process wrote the events.
  reg.collect(async () => {
    deliveries.reset();
    const byStatus = await conveyor.store.countDeliveries();
    deliveries.set({ status: "pending" }, byStatus.pending ?? 0);
    deliveries.set({ status: "succeeded" }, byStatus.succeeded ?? 0);
    // Out of attempts: "dead" (and "failed", as versions before the event log recorded it).
    deliveries.set({ status: "failed" }, (byStatus.dead ?? 0) + (byStatus.failed ?? 0));
    if (global && opts.streams) {
      const st = opts.streams.stats;
      streamsOpen.set({}, st.open);
      streamBytes.setTotal({}, st.bytesSent);
      streamsSlow.setTotal({}, st.closedSlow);
    }
    if (global && opts.webhooks) {
      const s = opts.webhooks.stats;
      attempts.setTotal({ outcome: "succeeded" }, s.succeeded);
      attempts.setTotal({ outcome: "failed" }, s.failed);
    }
    const stats = await conveyor.system.eventLogStats();
    const now = conveyor.clock.now();
    const cap = conveyor.config.eventMaxRows;
    if (global) {
      logRows.set({}, stats.rows);
      logUnsequenced.set({}, stats.unsequenced);
      logLastPosition.set({}, stats.lastPosition);
      logOverCap.set({}, cap > 0 ? Math.max(0, stats.rows - cap) : 0);
    }
    backlog.reset();
    backlogAge.reset();
    // A tenant sees its own consumers (its webhooks'); the system's (metrics, sequencing) are the log-wide ones.
    for (const c of stats.consumers.filter((c) => (global ? true : c.tenantId === conveyor.tenant))) {
      backlog.set({ consumer: c.name }, c.backlog);
      backlogAge.set({ consumer: c.name }, c.oldestUnprocessedAt === null ? 0 : Math.max(0, now - c.oldestUnprocessedAt) / 1000);
    }
  });

  // Concurrency groups with a limit, read at scrape time through the groups' indexes only (the
  // running jobs with a key, at most about 2 × the cap of limits, and the chosen groups' waiting jobs
  // up to GROUP_WAITING_CAP each): never every waiting job of a queue. At most metricsMaxGroups
  // groups, so at most 4 series per group (3 once the deprecated name is gone) and one more.
  reg.collect(async () => {
    groupJobs.reset();
    groupLimit.reset();
    deprecatedGroupLimit.reset();
    groupsTruncated.reset();
    const max = conveyor.config.metricsMaxGroups;
    if (max === 0) return;
    const { groups, truncated } = await conveyor.store.groupGauges({ limit: max, countCap: GROUP_WAITING_CAP });
    for (const g of groups) {
      const labels = { queue: g.queue, key: g.concurrencyKey };
      groupJobs.set({ ...labels, state: "active" }, g.active);
      groupJobs.set({ ...labels, state: "waiting" }, g.waiting);
      groupLimit.set(labels, g.limit);
      deprecatedGroupLimit.set(labels, g.limit);
    }
    groupsTruncated.set({}, truncated ? 1 : 0);
  });

  reg.collect(async () => {
    batches.reset();
    const batchStates = await conveyor.store.countBatches();
    for (const state of BATCH_STATES) batches.set({ state }, batchStates[state]);
    const workerStates = await conveyor.store.countWorkers();
    for (const state of WORKER_STATES) workers.set({ state }, workerStates[state]);
    unroutable.set({}, await conveyor.store.countUnroutableJobs(UNROUTABLE_SCAN));
    // Through the partial expiry index: only jobs with a deadline, and of those only the overdue ones.
    overdue.reset();
    for (const [queue, n] of Object.entries(await conveyor.store.countOverdue(conveyor.clock.now()))) overdue.set({ queue }, n);
  });

  reg.collect(async () => {
    const u = await conveyor.store.jobLogUsage();
    logLines.set({}, u.lines);
    logBytes.set({}, u.bytes);
    logDropped.setTotal({}, u.droppedTotal);
    logPruned.setTotal({}, u.prunedTotal);
    logCapped.setTotal({}, u.cappedJobs);
    const own = (await conveyor.system.getTenant(conveyor.tenant))?.jobLogCaps.tenantBytes ?? null;
    logCap.set({}, own ?? conveyor.config.jobLogMaxTenantBytes);
  });

  reg.collect(async () => {
    depth.reset();
    breakerState.reset();
    hoursOpen.reset();
    const now = conveyor.clock.now();
    for (const q of await conveyor.store.listQueues()) {
      const counts = await conveyor.store.countJobs(q.name);
      for (const state of JOB_STATES) depth.set({ queue: q.name, state }, counts[state]);
      // Only a queue with a breaker: as Conveyor.breaker shows it (the API's and the CLI's view),
      // half-open worked out from the same clock.
      if (q.breaker) {
        const view = await conveyor.breaker(q.name, q.breaker);
        if (view) breakerState.set({ queue: q.name }, BREAKER_STATE_VALUES[view.state]);
      }
      // (`?? null`: a Store written before hours returns settings without them: no hours.)
      const hours = q.hours ?? null;
      if (hours !== null) hoursOpen.set({ queue: q.name }, hoursAt(hours, now).open ? 1 : 0);
    }
  });
  return reg;
}
