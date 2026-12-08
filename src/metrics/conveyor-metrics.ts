import type { Conveyor } from "../core/conveyor.js";
import type { WebhookDispatcher } from "../webhooks/dispatcher.js";
import type { EventStreams } from "../api/event-stream.js";
import { JOB_STATES } from "../core/types.js";
import { MetricsRegistry } from "./registry.js";
import { renderSamples, type MetricSample } from "./fold.js";
import { MetricsFolder } from "./folder.js";

/**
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
  const backlogAge = reg.gauge("conveyor_event_consumer_backlog_seconds", "Age of an event consumer's oldest unprocessed event (0 if none), by consumer");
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
    for (const q of await conveyor.store.listQueues()) {
      const counts = await conveyor.store.countJobs(q.name);
      for (const state of JOB_STATES) depth.set({ queue: q.name, state }, counts[state]);
    }
  });
  return reg;
}
