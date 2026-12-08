// "Why hasn't my job started?" for one job (GET /v1/jobs/:id/explain, `conveyor explain <id>`).
//
// Conveyor.explainJob reads a handful of facts about the job, each bounded (see WaitFacts), and
// explainWait turns them into reasons here, a pure function: the same answer on every backend, and
// checked without a database. The reasons follow the checks a claim makes, in its order (the job's
// state; its run time; its queue: paused, at its concurrency limit; its group: at its limit; the
// jobs a claim takes first), so each one names something that really stops or delays the job.
// What Conveyor can't see from the database is said as a note, never guessed: rate limits are
// token buckets kept in each process's memory, and no registry says which workers claim which
// queues.
import type { Dependency, GroupLimit, Job, JobState, QueueSettings } from "./types.js";

/** What explainWait works from: one job and what stands around it, read at `now`. */
export interface WaitFacts {
  job: Job;
  now: number;
  /** The queue's stored settings (undefined: none stored, so the defaults: not paused, no limits). */
  queue: QueueSettings | undefined;
  /** Jobs of the queue running now. */
  queueActive: number;
  /** The job's group (if it has a key): its limit, if any, and its jobs running now. */
  group: { limit: GroupLimit | undefined; active: number } | null;
  /** For a blocked job: its dependencies that haven't finished, with their states (a job has at most MAX_DEPENDENCIES, 1000). */
  unfinishedDependencies: (Dependency & { state: JobState })[];
  /** For a waiting, due job: the waiting, due jobs a claim takes before it (see TenantStore.waitingAhead). */
  ahead: { ahead: number; capped: boolean } | null;
}

/** One reason, or note, about a job's start. `code` is stable (for programs); `message` is for people. */
export interface WaitReason {
  code:
    | "finished"
    | "running"
    | "lease_expired"
    | "blocked"
    | "delayed"
    | "retry_backoff"
    | "promotion_due"
    | "queue_paused"
    | "queue_full"
    | "group_full"
    | "jobs_ahead"
    | "ready"
    | "rate_limit"
    | "workers";
  message: string;
  /** Whether this alone keeps the job from being claimed now (false for notes and for "ready"). */
  blocking: boolean;
  /** The numbers and ids behind the message. */
  details?: Record<string, unknown>;
}

export interface WaitExplanation {
  jobId: string;
  state: JobState;
  queue: string;
  concurrencyKey: string | null;
  /**
   * True if nothing the database knows keeps the job from being claimed now: it is waiting, due, its
   * queue isn't paused or full, and its group isn't full. Claims then take it (after the jobs ahead).
   */
  claimable: boolean;
  /** The reasons, most decisive first; then notes (blocking: false). */
  reasons: WaitReason[];
  /** When the facts were read (ms); they can change right after. */
  checkedAt: number;
}

const iso = (ms: number) => new Date(ms).toISOString();

export function explainWait(f: WaitFacts): WaitExplanation {
  const { job, now } = f;
  const reasons: WaitReason[] = [];
  const add = (code: WaitReason["code"], message: string, blocking: boolean, details?: Record<string, unknown>) =>
    reasons.push({ code, message, blocking, ...(details ? { details } : {}) });

  switch (job.state) {
    case "completed":
    case "dead":
    case "cancelled": {
      const why =
        job.state === "completed"
          ? "it ran and completed"
          : job.state === "dead"
            ? `it failed ${job.attempts} time${job.attempts === 1 ? "" : "s"} and won't run again${job.lastError ? `: ${job.lastError}` : ""}`
            : job.terminatedBy
              ? `it was cancelled because its dependency ${job.terminatedBy} didn't complete`
              : "it was cancelled";
      add("finished", `The job has finished: ${why}. Retry it to run it again (dead or cancelled jobs only).`, true, {
        finishedAt: job.finishedAt === null ? null : iso(job.finishedAt),
        lastError: job.lastError,
      });
      break;
    }
    case "active": {
      const started = job.startedAt === null ? "" : ` since ${iso(job.startedAt)}`;
      add("running", `The job has started: it is running on worker ${job.workerId ?? "?"}${started} (attempt ${job.attempts}).`, true, {
        workerId: job.workerId,
        startedAt: job.startedAt === null ? null : iso(job.startedAt),
        leaseExpiresAt: job.leaseExpiresAt === null ? null : iso(job.leaseExpiresAt),
      });
      if (job.leaseExpiresAt !== null && job.leaseExpiresAt < now) {
        add(
          "lease_expired",
          `Its lease expired at ${iso(job.leaseExpiresAt)}: its worker has stopped heartbeating (it may have crashed). A reaper will end the lease and the job will be retried.`,
          true,
          { leaseExpiresAt: iso(job.leaseExpiresAt) },
        );
      }
      break;
    }
    case "blocked": {
      const deps = f.unfinishedDependencies;
      const list = deps.slice(0, 10).map((d) => `${d.jobId} (${d.state})`).join(", ");
      add(
        "blocked",
        `The job is waiting for its dependencies to finish: ${deps.length === 0 ? "none is unfinished any more; the reconcile sweep will settle it (release it, or cancel it if a dependency with the fail policy didn't complete)" : `${deps.length} ${deps.length === 1 ? "is" : "are"} unfinished: ${list}${deps.length > 10 ? ", ..." : ""}`}.`,
        true,
        { unfinished: deps.map((d) => ({ jobId: d.jobId, state: d.state, onFailure: d.onFailure })) },
      );
      break;
    }
    case "delayed": {
      if (job.runAt > now) {
        const retry = job.attempts > 0 && job.lastError !== null;
        add(
          retry ? "retry_backoff" : "delayed",
          retry
            ? `The job failed (attempt ${job.attempts} of ${job.maxAttempts}: ${job.lastError}) and will be retried at ${iso(job.runAt)}.`
            : `The job is scheduled for ${iso(job.runAt)}.`,
          true,
          { runAt: iso(job.runAt) },
        );
      } else {
        add("promotion_due", `The job is due (since ${iso(job.runAt)}) and will be made waiting by the next promotion pass (every few seconds, in any serve or worker process).`, true, {
          runAt: iso(job.runAt),
        });
      }
      break;
    }
    case "waiting":
      explainWaiting(f, reasons, add);
      break;
  }
  const claimable = job.state === "waiting" && !reasons.some((r) => r.blocking);
  return { jobId: job.id, state: job.state, queue: job.queue, concurrencyKey: job.concurrencyKey, claimable, reasons, checkedAt: now };
}

/** A waiting job: the claim's checks, in its order, then the jobs ahead, then what can't be seen. */
function explainWaiting(
  f: WaitFacts,
  reasons: WaitReason[],
  add: (code: WaitReason["code"], message: string, blocking: boolean, details?: Record<string, unknown>) => void,
): void {
  const { job, now, queue } = f;
  if (job.runAt > now) add("delayed", `The job can't be claimed before its run time, ${iso(job.runAt)}.`, true, { runAt: iso(job.runAt) });
  if (queue?.paused) add("queue_paused", `Its queue ${job.queue} is paused: nothing is claimed from it until it is resumed.`, true);
  if (queue && queue.concurrency > 0 && f.queueActive >= queue.concurrency) {
    add("queue_full", `Its queue ${job.queue} is at its concurrency limit: ${f.queueActive} of ${queue.concurrency} jobs running. It takes a job again when one of them finishes.`, true, {
      active: f.queueActive,
      concurrency: queue.concurrency,
    });
  }
  const limit = f.group?.limit;
  if (f.group && limit && f.group.active >= limit.limit) {
    add(
      "group_full",
      `Its concurrency group (queue ${job.queue}, key ${JSON.stringify(job.concurrencyKey)}) is full: ${f.group.active} of ${limit.limit} running. Claims pass over the group's jobs until one of them finishes (or the limit is raised).`,
      true,
      { concurrencyKey: job.concurrencyKey, active: f.group.active, limit: limit.limit },
    );
  }
  const held = f.ahead;
  if (held && held.ahead > 0) {
    add(
      "jobs_ahead",
      `${held.capped ? "At least " : ""}${held.ahead} waiting job${held.ahead === 1 ? " is" : "s are"} ahead of it in its queue (higher priority, or due earlier): claims take ${held.ahead === 1 ? "it" : "them"} first (some may be held back by their own groups, and are passed over).`,
      false,
      { ahead: held.ahead, capped: held.capped },
    );
  }
  const blocked = reasons.some((r) => r.blocking);
  if (!blocked && !(held && held.ahead > 0)) add("ready", `Nothing holds the job back: the next claim of queue ${job.queue} takes it.`, false);
  if (queue && queue.rateLimitMax > 0) {
    add(
      "rate_limit",
      `Its queue has a rate limit of ${queue.rateLimitMax} claims per ${queue.rateLimitIntervalMs} ms, kept in each process's memory: Conveyor can't tell from here whether a worker is waiting for a token.`,
      false,
      { rateLimitMax: queue.rateLimitMax, rateLimitIntervalMs: queue.rateLimitIntervalMs },
    );
  }
  if (!blocked) add("workers", `Conveyor doesn't record which workers claim which queues: if the job stays waiting, check that a worker (in-process or over HTTP) names queue ${job.queue} and is running.`, false);
}
