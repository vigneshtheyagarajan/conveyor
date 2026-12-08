import { randomBytes } from "node:crypto";
import { hostname } from "node:os";
import type { Broker, Lease } from "../broker/broker.js";
import { dependencyOutput, isVisibleToDependent, type DependencyResult } from "../core/dependencies.js";
import { ConflictError, LeaseLostError, NotFoundError, UnrecoverableError } from "../core/errors.js";
import type { Logger } from "../core/logger.js";
import type { Json } from "../util/json.js";
import { MAX_TIMER_MS } from "../util/limits.js";
import { claimQueues } from "../util/validate.js";
import type { QueueWatch } from "../storage/store.js";
import { workerRegistration } from "../storage/shared.js";
import type { TenantId } from "../core/tenant.js";
import type { Job } from "../core/types.js";
import type { HandlerRegistry, JobContext } from "./handlers.js";
import { ClaimStatsFlusher } from "../metrics/claim-stats.js";

export interface WorkerOptions {
  queues: string[];
  handlers: HandlerRegistry;
  concurrency?: number;
  /** Poll interval when queues are empty. Grows to maxPollMs while idle. */
  pollMs?: number;
  maxPollMs?: number;
  heartbeatMs?: number;
  /**
   * Grace period of stop(): how long it waits for running jobs to finish before aborting them
   * and handing them back.
   */
  shutdownTimeoutMs?: number;
  id?: string;
  /**
   * The worker registry. With a `name` or `labels`, the worker registers under its id when it
   * starts (with these, its queues, concurrency, `version` and host), sends the registry a
   * heartbeat every `registryHeartbeatMs` (default: heartbeatMs), and claims jobs that require
   * its labels. When an operator drains it, it takes no new job, finishes those it runs and stops
   * (`done` resolves). If it finds it was marked stale, or gone, it registers again. Without a
   * name or labels it doesn't register, and claims as it always did.
   */
  name?: string;
  labels?: string[];
  version?: string;
  registryHeartbeatMs?: number;
}

/** draining: told to by an operator, it takes no new job and stops once those it runs are done. */
export type WorkerState = "idle" | "running" | "draining" | "stopping" | "stopped";

export class JobTimeoutError extends Error {
  constructor(ms: number) {
    super(`job timed out after ${ms}ms`);
    this.name = "JobTimeoutError";
  }
}

/** The abort reason handlers see when stop() gives up waiting for them. */
export class WorkerShutdownError extends Error {
  constructor() {
    super("worker shutting down");
    this.name = "WorkerShutdownError";
  }
}

interface Running {
  lease: Lease;
  controller: AbortController;
  done: Promise<void>;
  /** Called by stop() when its grace period is over: stop waiting for this run. */
  giveUp: () => void;
}

// In-process worker
export class Worker {
  readonly id: string;
  /** The tenant this worker belongs to (its broker's): it only claims, and only wakes for, that tenant's jobs. */
  readonly tenantId: TenantId;
  private state: WorkerState = "idle";
  private loops: Promise<void>[] = [];
  /** The store's wake-ups from other processes (PostgreSQL LISTEN), if it has them. */
  private watch?: Promise<QueueWatch | undefined>;
  /** How many wake-ups came from the store: a loop that got one while claiming looks again at once. */
  private storeWakes = 0;
  /**
   * Runs in progress, by lease token. Not by job id: a job can be running twice in this worker
   * (its lease expired, the job was requeued and another loop claimed it), and each run must be
   * tracked, and aborted on shutdown, on its own.
   */
  private running = new Map<string, Running>();
  private stopController = new AbortController();
  private stopping?: Promise<void>;
  /** Wake-ups of the loops that are idle right now. */
  private idleLoops = new Set<() => void>();
  private logger: Logger;
  private unsubscribe: (() => void)[] = [];
  private readonly opts: Required<Omit<WorkerOptions, "id" | "name" | "labels" | "version" | "registryHeartbeatMs">>;
  private processedCount = 0;
  /** Writes what this process's claims ran into (throttled, groups passed over) every few seconds. */
  private claimStats?: ClaimStatsFlusher;
  private failedCount = 0;
  /** What it registers with, if it uses the registry. */
  private readonly registry?: { name: string | null; labels: string[]; version: string | null; heartbeatMs: number };
  private registryTimer?: NodeJS.Timeout;
  /** The first registration (loops wait for it before they claim). */
  private registered?: Promise<void>;
  /** The last registration failed: the next registry heartbeat tries again. */
  private unregistered = false;
  /** A registry heartbeat is under way (they don't overlap). */
  private ticking = false;
  private finished!: () => void;
  /** Resolves once the worker has stopped: stop() has finished, or it drained (told to by an operator). */
  readonly done: Promise<void> = new Promise((resolve) => (this.finished = resolve));

  constructor(
    private broker: Broker,
    options: WorkerOptions,
  ) {
    if (options.queues.length === 0) throw new Error("worker needs at least one queue");
    // The same check every claim makes, up front, so a bad list fails here and not at each poll.
    claimQueues(options.queues);
    const cfg = broker.conveyor.config;
    this.opts = {
      queues: options.queues,
      handlers: options.handlers,
      concurrency: options.concurrency ?? 1,
      pollMs: options.pollMs ?? 250,
      maxPollMs: options.maxPollMs ?? 5000,
      heartbeatMs: options.heartbeatMs ?? cfg.heartbeatMs,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? 30_000,
    };
    this.id = options.id ?? `${hostname()}:${process.pid}:${randomBytes(3).toString("hex")}`;
    if (options.name !== undefined || options.labels !== undefined) {
      const heartbeatMs = options.registryHeartbeatMs ?? cfg.heartbeatMs;
      if (!Number.isSafeInteger(heartbeatMs) || heartbeatMs < 1 || heartbeatMs > MAX_TIMER_MS) throw new Error(`registryHeartbeatMs must be an integer from 1 to ${MAX_TIMER_MS}`);
      // What the registry would refuse (a bad label, a name too long...) is refused now, not
      // logged at every heartbeat by a worker that then claims as if unregistered.
      const checked = workerRegistration({ id: this.id, labels: options.labels ?? [], queues: options.queues, name: options.name ?? null, version: options.version ?? null });
      this.registry = { name: checked.name, labels: JSON.parse(checked.labels) as string[], version: checked.version, heartbeatMs };
    }
    this.tenantId = broker.conveyor.tenant;
    this.logger = broker.conveyor.logger.child({ component: "worker", workerId: this.id, tenant: this.tenantId });
  }

  get status() {
    return {
      id: this.id,
      tenantId: this.tenantId,
      state: this.state,
      queues: this.opts.queues,
      concurrency: this.opts.concurrency,
      running: [...this.running.values()].map((r) => r.lease.job.id),
      processed: this.processedCount,
      failed: this.failedCount,
      registered: this.registry !== undefined,
    };
  }

  start(): void {
    if (this.state !== "idle") throw new Error(`worker is ${this.state}`);
    this.state = "running";
    // Wake every idle loop when there may be new work: a job enqueued into, unblocked in, or a
    // resume of, one of our queues; or a held job of a concurrency group that may now run: a job
    // with a key left its slot (completed, retrying, dead, cancelled, released; the reaper's too,
    // which ends in retrying or dead), or a group's limit was raised or removed. Each loop tries to
    // claim; those that find nothing go back to sleep. Nothing is read to decide: a wake-up is a
    // hint. (These are in-process events: work appearing through another process is found by
    // polling, or on PostgreSQL through the store's wake-ups below.)
    // Only this worker's tenant's events: another tenant's queue of the same name is not ours.
    const events = this.broker.conveyor.events.forTenant(this.broker.conveyor.tenant);
    const wakeFor = (queue: string) => {
      if (this.opts.queues.includes(queue)) for (const wake of [...this.idleLoops]) wake();
    };
    const slotFreed = (job: Job) => {
      if (job.concurrencyKey !== null) wakeFor(job.queue);
    };
    this.unsubscribe = [
      events.on("job.enqueued", (job) => wakeFor(job.queue)),
      events.on("job.unblocked", (job) => wakeFor(job.queue)),
      events.on("queue.resumed", (queue) => wakeFor(queue)),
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
    // (hints sent meanwhile were lost). Polling goes on regardless: if the hints stop, work is
    // still found.
    const tenant = this.broker.conveyor.tenant;
    const storeWake = (queue?: string) => {
      if (queue !== undefined && !this.opts.queues.includes(queue)) return;
      this.storeWakes++;
      for (const wake of [...this.idleLoops]) wake();
    };
    this.watch = this.broker.conveyor.system
      // Only our tenant's queues: another tenant's queue of the same name is not ours.
      .watchQueues?.({ onWake: (queue, tenantId) => tenantId === tenant && storeWake(queue), onReconnect: () => storeWake() })
      .then((w) => {
        if (w) this.logger.info("worker woken by the database when work arrives (LISTEN)");
        return w;
      })
      .catch((err) => {
        this.logger.warn("no wake-ups from the database; finding work by polling", { err });
        return undefined;
      });
    if (this.registry) {
      this.registered = this.register();
      this.registryTimer = setInterval(() => void this.registryTick(), this.registry.heartbeatMs);
      this.registryTimer.unref();
    }
    for (let i = 0; i < this.opts.concurrency; i++) {
      this.loops.push(this.loop(i));
    }
    // The claim counts into the database every few seconds (no write per claim): every serve's
    // /metrics then shows this process's claims too (docs/fairness.md).
    this.claimStats = new ClaimStatsFlusher(this.broker.conveyor.system, this.logger);
    this.claimStats.start();
    this.logger.info("worker started", { queues: this.opts.queues, concurrency: this.opts.concurrency, registered: this.registry !== undefined });
  }

  /** Register (again) in the registry. A failure is logged, and retried at the next heartbeat. */
  private async register(): Promise<void> {
    const r = this.registry!;
    try {
      await this.broker.conveyor.registerWorker({
        id: this.id,
        labels: r.labels,
        queues: this.opts.queues,
        name: r.name,
        version: r.version,
        host: hostname().slice(0, 255) || null,
        concurrency: this.opts.concurrency,
      });
      this.unregistered = false;
      this.logger.info("registered", { labels: r.labels, name: r.name });
    } catch (err) {
      this.unregistered = true;
      this.logger.error("could not register; trying again at the next heartbeat", { err });
    }
  }

  /**
   * One registry heartbeat: learn whether to drain, and register again if the registry no longer
   * has this worker active (it was found stale, or is gone). While draining, a worker that has
   * left is done: it registers no more.
   */
  private async registryTick(): Promise<void> {
    if (this.ticking || (this.state !== "running" && this.state !== "draining")) return;
    this.ticking = true;
    try {
      if (this.unregistered) {
        if (this.state === "running") await this.register();
        return;
      }
      const w = await this.broker.conveyor.heartbeatWorker(this.id);
      if (w.state === "draining") this.beginDrain();
    } catch (err) {
      if (!(err instanceof NotFoundError || err instanceof ConflictError)) {
        this.logger.error("registry heartbeat failed", { err });
      } else if (this.state === "running") {
        this.logger.warn("the registry no longer has this worker active (stale, or gone): registering again", { reason: (err as Error).message });
        await this.register();
      }
    } finally {
      this.ticking = false;
    }
  }

  /**
   * Drain, as an operator asked: take no new job, finish those running (however long they take:
   * the registry hands them over at the drain deadline), then stop. `done` resolves then.
   */
  private beginDrain(): void {
    if (this.state !== "running") return;
    this.state = "draining";
    this.logger.info("draining: taking no new job, finishing those running", { running: this.running.size });
    for (const wake of [...this.idleLoops]) wake();
    void Promise.all(this.loops).then(async () => {
      if (this.state !== "draining") return; // stop() was called meanwhile: it finishes
      await this.finish();
      this.logger.info("worker drained and stopped", { processed: this.processedCount });
    });
  }

  /** The end of a run, however it ended: timers, subscriptions and the store's wake-ups go. */
  private async finish(): Promise<void> {
    clearInterval(this.registryTimer);
    for (const off of this.unsubscribe) off();
    this.unsubscribe = [];
    await this.closeWatch();
    await this.claimStats?.stop();
    this.state = "stopped";
    this.finished();
  }

  /** Stop the store's wake-ups (once, however many ways the run ends). */
  private async closeWatch(): Promise<void> {
    const watch = this.watch;
    this.watch = undefined;
    await (await watch)?.close();
  }

  /**
   * Stop taking jobs and shut down. Running jobs get `shutdownTimeoutMs` to finish; after that
   * their signals are aborted and they are handed back (released, without using an attempt;
   * a job that had already timed out is failed instead). Jobs claimed while stopping are handed
   * back unrun. Every call returns the same promise, which resolves once all of that is done.
   *
   * A handler that ignores its abort signal keeps running after stop() resolves, while its job
   * is already back in the queue: exit the process after stop() (`conveyor worker` does).
   */
  stop(): Promise<void> {
    this.stopping ??= this.shutdown();
    return this.stopping;
  }

  private async shutdown(): Promise<void> {
    if (this.state === "stopped") return; // drained and stopped already
    this.state = "stopping";
    this.stopController.abort(); // wakes every idle loop
    for (const off of this.unsubscribe) off();
    this.unsubscribe = [];
    await this.closeWatch();

    const inFlight = [...this.running.values()].map((r) => r.done);
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), this.opts.shutdownTimeoutMs);
    });
    const result = await Promise.race([Promise.all(inFlight).then(() => "done" as const), timeout]);
    // Don't leave the timer armed: it would keep the process alive after stop().
    clearTimeout(timer);
    if (result === "timeout") {
      this.logger.warn("shutdown timeout reached, aborting running jobs", { running: this.running.size });
      for (const r of this.running.values()) {
        r.controller.abort(new WorkerShutdownError());
        r.giveUp();
      }
    }
    await Promise.all(this.loops);
    await this.finish();
    this.logger.info("worker stopped", { processed: this.processedCount });
  }

  private async loop(index: number): Promise<void> {
    let idleMs = this.opts.pollMs;
    // A registered worker claims as itself once it is registered (until then, its claims would
    // be an unregistered worker's: no labels).
    await this.registered;
    while (this.state === "running") {
      let lease: Lease | undefined;
      const storeWakes = this.storeWakes;
      try {
        lease = await this.broker.claim(this.opts.queues, this.id);
      } catch (err) {
        this.logger.error("claim failed", { err, loop: index });
      }
      if (!lease) {
        // Woken by the store while claiming: the claim may have looked before that work was
        // committed. Look again now rather than sleep through it.
        if (this.storeWakes !== storeWakes) continue;
        await this.idle(idleMs);
        idleMs = Math.min(idleMs * 2, this.opts.maxPollMs);
        continue;
      }
      if (this.state !== "running") {
        // stop() was called while this claim was in progress: hand the job back unrun.
        await this.broker.release(lease.job.id, lease.token).catch((err) => {
          this.logger.error("could not release job claimed during shutdown", { err, jobId: lease!.job.id });
        });
        break;
      }
      idleMs = this.opts.pollMs;
      await this.execute(lease);
    }
  }

  private idle(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const stop = this.stopController.signal;
      // stop() may already have fired while this loop was claiming; its abort event is gone.
      if (stop.aborted) return resolve();
      const t = setTimeout(done, ms);
      const idleLoops = this.idleLoops;
      function done() {
        clearTimeout(t);
        stop.removeEventListener("abort", done);
        idleLoops.delete(done);
        resolve();
      }
      idleLoops.add(done);
      stop.addEventListener("abort", done, { once: true });
    });
  }

  private async execute(lease: Lease): Promise<void> {
    const { job, token } = lease;
    // The job's trace context (given when it was enqueued) on every log line of its run.
    const log = this.logger.child({ jobId: job.id, queue: job.queue, name: job.name, attempt: job.attempts, ...(job.traceparent ? { traceparent: job.traceparent } : {}) });
    const controller = new AbortController();
    let finish!: () => void;
    const done = new Promise<void>((r) => (finish = r));
    let giveUp!: () => void;
    const givenUp = new Promise<void>((r) => (giveUp = r));
    this.running.set(token, { lease, controller, done, giveUp });

    const heartbeat = setInterval(() => {
      this.broker.heartbeat(job.id, token).catch((err) => {
        if (err instanceof LeaseLostError) {
          // The lease is gone for good (reaped, cancelled, claimed by another worker).
          clearInterval(heartbeat);
          if (!controller.signal.aborted) log.warn("lease lost during execution");
          else log.warn("lease lost while waiting for the handler to stop");
          controller.abort(err);
        } else {
          log.error("heartbeat failed", { err });
        }
      });
    }, this.opts.heartbeatMs);
    heartbeat.unref();

    let timeout: NodeJS.Timeout | undefined;
    let handlerStopped: Promise<void> | undefined;
    const started = Date.now();
    try {
      const handler = this.opts.handlers.get(job.name);
      if (!handler) throw new UnrecoverableError(`no handler registered for "${job.name}"`);

      // Loaded on first use and shared by dependencies() and dependency(). A failed load is
      // not cached, so a later call tries again.
      let loaded: Promise<DependencyResult[]> | undefined;
      const allDependencies = () => {
        loaded ??= this.broker.conveyor.dependencyResults(job).catch((err: unknown) => {
          loaded = undefined;
          throw err;
        });
        return loaded;
      };
      const ctx: JobContext = {
        job,
        signal: controller.signal,
        logger: log,
        progress: (value) => this.broker.progress(job.id, token, value),
        heartbeat: async () => {
          await this.broker.heartbeat(job.id, token);
        },
        dependencies: async () => (await allDependencies()).filter(isVisibleToDependent),
        dependency: async <R>(key: string) => dependencyOutput(job.id, await allDependencies(), key) as R,
      };

      const run = Promise.resolve().then(() => handler(ctx));
      handlerStopped = run.then(
        () => undefined,
        () => undefined,
      );
      // Stop waiting for the result as soon as the job is aborted (timeout, lost lease, forced
      // shutdown), even if the handler ignores its signal. Its eventual result is discarded.
      const aborted = new Promise<never>((_, reject) => {
        controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
      });
      if (job.timeoutMs > 0) {
        // A job stored before timeouts were limited (was KB-29) can have a longer one than a
        // timer can wait, which would fire at once; it waits the longest a timer can instead.
        timeout = setTimeout(() => controller.abort(new JobTimeoutError(job.timeoutMs)), Math.min(job.timeoutMs, MAX_TIMER_MS));
      }
      const result: Json | void = await Promise.race([run, aborted]);

      await this.broker.complete(job.id, token, result ?? null);
      this.processedCount++;
      log.info("job completed", { durationMs: Date.now() - started });
    } catch (err) {
      if (controller.signal.reason instanceof WorkerShutdownError) {
        // Shutting down is not the job's fault: hand it back without using up an attempt.
        try {
          await this.broker.release(job.id, token);
          log.info("job released on shutdown");
        } catch (releaseErr) {
          log.error("could not release job on shutdown", { err: releaseErr });
        }
        return;
      }
      if (controller.signal.reason instanceof JobTimeoutError && handlerStopped) {
        // Timed out. Keep the lease (heartbeats go on) until the handler has actually stopped:
        // recording the failure now would let the retry start while this run is still going.
        // A handler that ignores its signal holds the job, and this loop, until it returns, or
        // until stop() gives up on it.
        log.warn("job timed out; waiting for its handler to stop before recording the failure", { timeoutMs: job.timeoutMs });
        const outcome = await Promise.race([handlerStopped.then(() => "stopped" as const), givenUp.then(() => "shutdown" as const)]);
        if (outcome === "stopped") log.info("timed-out handler stopped", { durationMs: Date.now() - started });
        else log.warn("timed-out handler still running at shutdown; recording the failure anyway");
      }
      this.failedCount++;
      if (err instanceof LeaseLostError) {
        log.warn("job finished after its lease was lost; result discarded");
      } else {
        try {
          await this.broker.fail(job.id, token, err);
          log.warn("job failed", { err, durationMs: Date.now() - started });
        } catch (failErr) {
          if (failErr instanceof LeaseLostError) {
            // Reaped, cancelled or claimed by another worker meanwhile: the job is theirs now.
            log.warn("job failed after its lease was lost; failure not recorded", { err });
          } else {
            log.error("could not record job failure", { err: failErr });
          }
        }
      }
    } finally {
      clearInterval(heartbeat);
      if (timeout) clearTimeout(timeout);
      this.running.delete(token);
      finish();
    }
  }
}
