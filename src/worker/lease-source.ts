// Where a Worker gets its jobs and sends their outcome: a Broker in this process (brokerSource),
// or a Conveyor server over HTTP (HttpLeaseSource, src/worker/http-lease-source.ts). The worker's
// loop, heartbeats, timeouts, shutdown and handler context (ctx.log included, with the same
// JobLogWriter) are the same for both.
import type { Broker, ClaimOptions, Lease } from "../broker/broker.js";
import type { DependencyResult } from "../core/dependencies.js";
import type { JobLogAppendResult, JobLogCaps, JobLogInput } from "../core/job-logs.js";
import type { Logger } from "../core/logger.js";
import type { TenantId } from "../core/tenant.js";
import type { Job } from "../core/types.js";
import type { Json } from "../util/json.js";

/** What the worker does when work may have arrived (see LeaseSource.watch). */
export interface WorkWakeups {
  queues: string[];
  /** Work may be claimable now (an event of this process): wake the idle loops. */
  onWork(): void;
  /** Work may be claimable now, says the store (another process's): a loop that was claiming looks again. */
  onStoreWork(): void;
  logger: Logger;
}

export interface LeaseSource {
  /** The tenant whose jobs are leased. */
  readonly tenantId: TenantId;
  readonly logger: Logger;
  /** How often a running job's lease is extended, unless the worker's options say otherwise. */
  readonly heartbeatMs: number;
  /**
   * The most bytes (as log lines are counted) one log append may carry, if less than what the
   * writer holds (an HTTP request's body is limited); undefined: no limit but the batch's lines.
   */
  readonly logBatchBytes?: number;
  /** `opts.onClosed`: heard when nothing was handed out because every queue is closed by its hours (Broker.claim). A source that can't tell ignores it. */
  claim(queues: string[], workerId: string, opts?: ClaimOptions): Promise<Lease | undefined>;
  /** Extend the lease; returns the new expiry. LeaseLostError if the lease is gone. */
  heartbeat(jobId: string, token: string): Promise<number>;
  progress(jobId: string, token: string, value: number): Promise<void>;
  complete(jobId: string, token: string, result: Json | null): Promise<unknown>;
  /** Record a failure; an UnrecoverableError skips the retries. */
  fail(jobId: string, token: string, error: unknown): Promise<unknown>;
  /** Hand the job back without using an attempt. */
  release(jobId: string, token: string): Promise<void>;
  /** Store log lines of the lease (LeaseLostError or NotFoundError if it isn't held). */
  appendLogs(jobId: string, token: string, lines: JobLogInput[], droppedBefore: number): Promise<JobLogAppendResult>;
  /** The caps the lease's log lines are held to (the writer cuts long messages to the line cap). */
  jobLogCaps(lease: Lease): Promise<JobLogCaps>;
  /** The job's dependencies with their results (ctx.dependencies()). */
  dependencyResults(job: Job): Promise<DependencyResult[]>;
  /** The time log lines are stamped with (ms). */
  now(): number;
  /** Wake-ups when work may have arrived, if the source has any; returns what stops them. Polling goes on regardless. */
  watch?(wakeups: WorkWakeups): () => Promise<void>;
}

/** A Broker in this process as a worker's source: its tenant, settings, clock and wake-ups. */
export function brokerSource(broker: Broker): LeaseSource {
  const { conveyor } = broker;
  return {
    tenantId: conveyor.tenant,
    logger: conveyor.logger,
    heartbeatMs: conveyor.config.heartbeatMs,
    claim: (queues, workerId, opts) => broker.claim(queues, workerId, opts),
    heartbeat: (jobId, token) => broker.heartbeat(jobId, token),
    progress: (jobId, token, value) => broker.progress(jobId, token, value),
    complete: (jobId, token, result) => broker.complete(jobId, token, result),
    fail: (jobId, token, error) => broker.fail(jobId, token, error),
    release: (jobId, token) => broker.release(jobId, token),
    appendLogs: (jobId, token, lines, droppedBefore) => broker.appendLogs(jobId, token, lines, droppedBefore),
    // The tenant's own caps where it set them (cached by the broker; the server's if unknown).
    jobLogCaps: () => broker.jobLogCaps(),
    dependencyResults: (job) => conveyor.dependencyResults(job),
    now: () => conveyor.clock.now(),
    watch({ queues, onWork, onStoreWork, logger }) {
      // Wake every idle loop when there may be new work: a job enqueued into, unblocked in, or a
      // resume of, one of our queues. (These are in-process events: work appearing through
      // another process is found by the store's hints below, or by polling.) Only this tenant's
      // events: another tenant's queue of the same name is not ours.
      const events = conveyor.events.forTenant(conveyor.tenant);
      const wakeFor = (queue: string) => {
        if (queues.includes(queue)) onWork();
      };
      // A held job of a concurrency group may now run: a job with a key left its slot (completed,
      // retrying, dead, cancelled, released; the reaper's too, which ends in retrying or dead), or a
      // group's limit was raised or removed. Each loop tries to claim; those that find nothing go
      // back to sleep. Nothing is read to decide: a wake-up is a hint.
      const slotFreed = (job: Job) => {
        if (job.concurrencyKey !== null) wakeFor(job.queue);
      };
      const unsubscribe = [
        events.on("job.enqueued", (job) => wakeFor(job.queue)),
        events.on("job.unblocked", (job) => wakeFor(job.queue)),
        events.on("queue.resumed", (queue) => wakeFor(queue)),
        // The circuit breaker closed on a queue (its probes succeeded, or it was reset).
        events.on("queue.breaker_closed", (queue) => wakeFor(queue)),
        events.on("job.completed", (job) => slotFreed(job)),
        events.on("job.retrying", (job) => slotFreed(job)),
        events.on("job.dead", (job) => slotFreed(job)),
        events.on("job.cancelled", (job) => slotFreed(job)),
        events.on("job.released", (job) => slotFreed(job)),
        events.on("group.limit_set", (limit, previous) => {
          if (previous !== null && limit.limit > previous) wakeFor(limit.queue);
        }),
        events.on("group.limit_removed", (limit) => wakeFor(limit.queue)),
      ];
      // From other processes, where the store can tell (PostgreSQL's LISTEN/NOTIFY): a hint to
      // look, for one of our queues, or for all of them after the store's connection came back
      // (hints sent meanwhile were lost).
      const tenant = conveyor.tenant;
      const storeWake = (queue?: string) => {
        if (queue !== undefined && !queues.includes(queue)) return;
        onStoreWork();
      };
      const watch = conveyor.system
        // Only our tenant's queues: another tenant's queue of the same name is not ours.
        .watchQueues?.({ onWake: (queue, tenantId) => tenantId === tenant && storeWake(queue), onReconnect: () => storeWake() })
        .then((w) => {
          if (w) logger.info("worker woken by the database when work arrives (LISTEN)");
          return w;
        })
        .catch((err) => {
          logger.warn("no wake-ups from the database; finding work by polling", { err });
          return undefined;
        });
      return async () => {
        for (const off of unsubscribe) off();
        await (await watch)?.close();
      };
    },
  };
}
