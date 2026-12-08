import type { Conveyor } from "../core/conveyor.js";
import type { Logger } from "../core/logger.js";
import type { Job } from "../core/types.js";
import type { EventLogStats } from "../storage/store.js";
import { backoffDelay, DEFAULT_BACKOFF } from "../util/backoff.js";

export interface MaintenanceOptions {
  reaperIntervalMs?: number;
  promoteIntervalMs?: number;
  janitorIntervalMs?: number;
  /** How often the dependency safety net runs. */
  reconcileIntervalMs?: number;
  /** How often jobs whose deadline passed before they started are marked expired. Default 1000. */
  expireIntervalMs?: number;
  /** How often the event log is pruned and checked (backlog, row cap). Default 60000. */
  eventLogIntervalMs?: number;
  batchSize?: number;
  /** Audit entries deleted per statement (default 500). */
  auditBatchSize?: number;
  /** Jitter source for retry backoff (tests pass a fixed one). */
  random?: () => number;
}

// reaper: expired leases -> delayed (retry with backoff) or dead, promoter: delayed -> waiting,
// expirer: waiting or delayed jobs past their deadline -> expired (the claim refuses them anyway),
// janitor: retention for completed, cancelled and expired jobs (dead jobs are kept),
// reconciler: safety net for blocked jobs whose dependencies have settled,
// event log: retention of processed events, and warnings about backlogs and the row cap
// (every tenant's: the log is one, with one order)

/** Batches of audit entries deleted per run, at most. */
const AUDIT_BATCHES = 20;

/** What one pass over the event log did and found (Maintenance.eventLog). */
export interface EventLogCheck {
  expired: number;
  trimmed: number;
  stats: EventLogStats;
  /** The warnings logged, by kind. */
  warnings: ("over-cap" | "consumer-behind" | "unsequenced")[];
}

export class Maintenance {
  private timers: NodeJS.Timeout[] = [];
  private running = false;
  /** Tasks in progress, so that stop() can wait for them. */
  private inflight = new Set<Promise<unknown>>();
  private logger: Logger;

  constructor(
    private conveyor: Conveyor,
    private opts: MaintenanceOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "maintenance" });
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    const cfg = this.conveyor.config;
    this.every(this.opts.reaperIntervalMs ?? cfg.reaperIntervalMs, () => this.reap());
    this.every(this.opts.promoteIntervalMs ?? 500, () => this.promote());
    this.every(this.opts.reconcileIntervalMs ?? 5_000, () => this.reconcile());
    this.every(this.opts.expireIntervalMs ?? 1_000, () => this.expireOverdue());
    if (cfg.retentionMs > 0) {
      this.every(this.opts.janitorIntervalMs ?? 60_000, () => this.cleanup());
    }
    if (cfg.auditRetentionMs > 0) {
      this.every(this.opts.janitorIntervalMs ?? 60_000, () => this.cleanupAudit());
    }
    this.every(this.opts.eventLogIntervalMs ?? 60_000, () => this.eventLog());
  }

  /**
   * Stop the timers, and resolve once the tasks already running have finished, so that the store
   * can then be closed without a task still using it.
   */
  async stop(): Promise<void> {
    this.running = false;
    this.timers.forEach(clearInterval);
    this.timers = [];
    await Promise.allSettled([...this.inflight]);
  }

  private every(ms: number, fn: () => Promise<unknown>): void {
    const t = setInterval(() => {
      const p = fn().catch((err) => this.logger.error("maintenance task failed", { err }));
      this.inflight.add(p);
      void p.finally(() => this.inflight.delete(p));
    }, ms);
    t.unref();
    this.timers.push(t);
  }

  /**
   * End expired leases. An expired lease counts as a failed attempt: the job is retried after
   * its normal backoff, or goes to dead once it has used all its attempts.
   *
   * Any number of reapers (one per worker process, plus `serve`) can run at once. Each one only
   * ends a lease that is still exactly as it read it, so a heartbeat or completion that lands
   * after the read wins, and a lease another reaper already ended is left alone. Returns the
   * number of leases this call ended; only those are logged and announced.
   */
  async reap(): Promise<number> {
    const { system, clock } = this.conveyor;
    const now = clock.now();
    const expired = await system.findExpiredLeases(now, this.opts.batchSize ?? 100);
    let ended = 0;
    for (const job of expired) if (await this.expire(job, now)) ended++;
    return ended;
  }

  /** End one expired lease, as the job's own tenant (the sweep found it across tenants). */
  private async expire(job: Job, now: number): Promise<boolean> {
    const owner = this.conveyor.sibling(job.tenantId);
    const { store } = owner;
    const dead = job.attempts >= job.maxAttempts;
    let error: string;
    let retryAt: number | null = null;
    let delay = 0;
    if (dead) {
      const earlier = (await store.listJobEvents(job.id)).filter((e) => e.type === "lease_expired").length;
      const times = earlier + 1;
      error = `lease expired ${times === 1 ? "once" : `${times} times`}; worker may be crashing`;
    } else {
      delay = backoffDelay(job.backoff ?? DEFAULT_BACKOFF, job.attempts, this.opts.random);
      retryAt = now + delay;
      error = `lease expired; worker ${job.workerId} may have crashed or stalled`;
    }
    // A dead job goes through the store's dead transition, so its dependents are settled.
    const res = await store.expireLease({
      id: job.id,
      leaseToken: job.leaseToken,
      leaseExpiresAt: job.leaseExpiresAt!,
      now,
      error,
      retryAt,
      event: { workerId: job.workerId, attempts: job.attempts, ...(dead ? { outcome: "dead" } : { outcome: "retry", delayMs: delay }) },
    });
    if (!res) return false;

    if (dead) this.logger.error("lease expired, job is dead", { jobId: job.id, workerId: job.workerId, attempts: job.attempts });
    else this.logger.warn("lease expired, retry scheduled", { jobId: job.id, workerId: job.workerId, retryInMs: delay });
    // job.reaped, job.failed, job.dead or job.retrying, then its dependents and flow verdicts.
    owner.publish(res.events);
    return true;
  }

  /** Make delayed jobs whose time has come waiting. Returns how many. */
  async promote(): Promise<number> {
    const { system, clock } = this.conveyor;
    const { jobs, events } = await system.promoteDelayed(clock.now(), this.opts.batchSize ?? 500);
    this.conveyor.publish(events);
    return jobs.length;
  }

  /**
   * Mark expired the waiting and delayed jobs whose deadline has passed (one bounded batch, fair
   * between tenants; see Store.expireOverdue), and publish a job.expired for each, then what that
   * did to their dependents. A claim never takes such a job even before this runs: this is what
   * makes them visible as expired, releases their unique keys and settles their dependents.
   * Returns how many jobs expired.
   */
  async expireOverdue(): Promise<number> {
    const { system, clock } = this.conveyor;
    const { jobs, events } = await system.expireOverdue(clock.now(), this.opts.batchSize ?? 500);
    if (jobs.length) this.logger.info("jobs expired before they started", { count: jobs.length });
    this.conveyor.publish(events);
    return jobs.length;
  }

  /**
   * Settle blocked jobs whose dependencies no longer keep them blocked. Every transition
   * already does this in its own transaction, so anything found here means some path missed
   * it: it is logged as a warning. Returns the number of jobs changed.
   */
  async reconcile(): Promise<number> {
    const { system, clock } = this.conveyor;
    const { jobs, events } = await system.reconcileBlocked(clock.now(), this.opts.batchSize ?? 500);
    if (jobs.length) this.logger.warn("settled blocked jobs that were missed", { jobIds: jobs.map((t) => t.job.id) });
    this.conveyor.publish(events);
    return jobs.length;
  }

  /**
   * Retention for the event log, then its checks. Deletes processed events older than
   * eventRetentionMs (in batches, up to 20 per pass), and processed events beyond eventMaxRows;
   * an unprocessed event is never deleted (Store.pruneEvents). Then warns when the log is over its
   * cap with unprocessed events, when a consumer's oldest unprocessed event is older than
   * eventBacklogWarnMs (with only workers running, nothing consumes and events pile up), and when
   * events have waited that long for a position (PostgreSQL: no sequencer running).
   */
  async eventLog(): Promise<EventLogCheck> {
    const { system: store, clock, config } = this.conveyor;
    const now = clock.now();
    const batch = this.opts.batchSize ?? 1000;
    // eventRetentionMs 0: no window (nothing is old enough); the row cap still applies.
    const before = config.eventRetentionMs > 0 ? now - config.eventRetentionMs : Number.MIN_SAFE_INTEGER;
    let expired = 0;
    let trimmed = 0;
    for (let pass = 0; pass < 20; pass++) {
      const res = await store.pruneEvents(before, batch, config.eventMaxRows);
      expired += res.expired;
      trimmed += res.trimmed;
      if (res.expired + res.trimmed < batch) break;
    }
    if (expired + trimmed > 0) this.logger.info("pruned the event log", { expired, trimmed });
    const stats = await store.eventLogStats();
    const warnings: EventLogCheck["warnings"] = [];
    if (config.eventMaxRows > 0 && stats.rows > config.eventMaxRows) {
      warnings.push("over-cap");
      this.logger.warn("the event log is over its row cap: the rest are unprocessed events, which are kept until processed", {
        rows: stats.rows,
        maxRows: config.eventMaxRows,
      });
    }
    const warnMs = config.eventBacklogWarnMs;
    if (warnMs > 0) {
      for (const c of stats.consumers) {
        if (c.oldestUnprocessedAt !== null && now - c.oldestUnprocessedAt > warnMs) {
          warnings.push("consumer-behind");
          this.logger.warn("an event consumer is behind: its events are kept until it processes them (is serve running?)", {
            consumer: c.name,
            tenant: c.tenantId || undefined,
            backlog: c.backlog,
            oldestMs: now - c.oldestUnprocessedAt,
          });
        }
      }
      if (stats.oldestUnsequencedAt !== null && now - stats.oldestUnsequencedAt > warnMs) {
        warnings.push("unsequenced");
        this.logger.warn("events are waiting for their positions: no sequencer is keeping up (serve and conveyor worker run one)", {
          unsequenced: stats.unsequenced,
          oldestMs: now - stats.oldestUnsequencedAt,
        });
      }
    }
    return { expired, trimmed, stats, warnings };
  }

  async cleanup(): Promise<number> {
    const { system, clock, config } = this.conveyor;
    const cutoff = clock.now() - config.retentionMs;
    const deleted = await system.deleteFinishedBefore(cutoff, this.opts.batchSize ?? 1000);
    if (deleted) this.logger.info("deleted finished jobs", { deleted });
    return deleted;
  }

  /**
   * Audit log retention: entries older than auditRetentionMs go, in small batches (each its own
   * statement, so no long lock on the table), at most AUDIT_BATCHES batches a run; the rest wait
   * for the next run.
   */
  async cleanupAudit(): Promise<number> {
    const { system, clock, config } = this.conveyor;
    const cutoff = clock.now() - config.auditRetentionMs;
    const batch = this.opts.auditBatchSize ?? 500;
    let deleted = 0;
    for (let i = 0; i < AUDIT_BATCHES; i++) {
      const n = await system.deleteAuditBefore(cutoff, batch);
      deleted += n;
      if (n < batch) break;
    }
    if (deleted) this.logger.info("deleted old audit entries", { deleted });
    return deleted;
  }
}
