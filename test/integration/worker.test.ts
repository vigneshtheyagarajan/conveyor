// The worker uses global timers (polling, heartbeats, timeouts, shutdown), so these tests run
// with vitest's fake timers; the broker's times come from a ManualClock advanced in step.
// No real sleeps.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { LeaseLostError, UnrecoverableError } from "../../src/core/errors.js";
import type { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry, type JobContext, type JobHandler } from "../../src/worker/handlers.js";
import { JobTimeoutError, Worker, WorkerShutdownError, type WorkerOptions } from "../../src/worker/worker.js";
import { manualClock, memoryLogger, setup } from "../helpers.js";

function deferred<T = void>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** A handler that only finishes when its signal aborts, rejecting with the abort reason. */
const untilAborted = ({ signal }: JobContext): Promise<never> =>
  new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }));

let clock: ManualClock;

/** Advance fake timers and the ManualClock together, in small steps. */
async function advance(ms: number, step = 5) {
  for (let t = 0; t < ms; t += step) {
    clock.advance(step);
    await vi.advanceTimersByTimeAsync(step);
  }
}

/** Advance time until the condition holds (fails after maxMs of fake time). */
async function until(cond: () => boolean | Promise<boolean>, maxMs = 10_000) {
  for (let t = 0; t <= maxMs; t += 5) {
    if (await cond()) return;
    await advance(5);
  }
  throw new Error(`condition not met within ${maxMs}ms of fake time`);
}

/** Stop the worker, advancing fake time while it shuts down. */
async function stopWorker(worker: Worker) {
  let done = false;
  const stopping = worker.stop().then(() => (done = true));
  await until(() => done, 60_000);
  await stopping;
}

async function start(handlers: Record<string, JobHandler>, opts: Partial<WorkerOptions> = {}, config = {}) {
  const { logger, records } = memoryLogger();
  const s = await setup({ clock, logger, config }); // leaseMs 1000, heartbeatMs 200
  const registry = new HandlerRegistry();
  for (const [name, fn] of Object.entries(handlers)) registry.register(name, fn);
  const worker = new Worker(s.broker, { queues: ["q"], handlers: registry, pollMs: 10, maxPollMs: 10, id: "w1", ...opts });
  worker.start();
  const job = (id: string) => s.conveyor.getJob(id);
  return { ...s, worker, records, job };
}

beforeEach(() => {
  vi.useFakeTimers();
  clock = manualClock();
});

afterEach(() => {
  vi.useRealTimers();
});

describe("running jobs", () => {
  it("runs a job and stores its result", async () => {
    const { conveyor, worker, job } = await start({ add: ({ job }) => ({ sum: (job.payload as { a: number; b: number }).a + (job.payload as { a: number; b: number }).b }) });
    const j = await conveyor.enqueue({ queue: "q", name: "add", payload: { a: 2, b: 3 } });
    await until(async () => (await job(j.id)).state === "completed");
    expect(await job(j.id)).toMatchObject({ result: { sum: 5 }, workerId: "w1", attempts: 1 });
    expect(worker.status).toMatchObject({ id: "w1", state: "running", processed: 1, failed: 0, running: [] });
    await stopWorker(worker);
  });

  it("gives the handler the job, a logger, progress and heartbeat", async () => {
    const seen = deferred<Record<string, unknown>>();
    const { conveyor, worker, job } = await start({
      x: async (ctx) => {
        await ctx.progress(0.5);
        await ctx.heartbeat();
        ctx.logger.info("from handler");
        seen.resolve({ payload: ctx.job.payload, aborted: ctx.signal.aborted, progress: (await conveyor.getJob(ctx.job.id)).progress });
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x", payload: { hi: 1 } });
    await until(async () => (await job(j.id)).state === "completed");
    expect(await seen.promise).toEqual({ payload: { hi: 1 }, aborted: false, progress: 0.5 });
    await stopWorker(worker);
  });

  it("retries a failing job with backoff and counts the failure", async () => {
    const { conveyor, worker, job } = await start({
      x: () => {
        throw new Error("flaky");
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x", backoff: { type: "fixed", delayMs: 60_000 } });
    await until(async () => (await job(j.id)).state === "delayed");
    expect(await job(j.id)).toMatchObject({ attempts: 1, lastError: "flaky" });
    expect(worker.status.failed).toBe(1);
    await stopWorker(worker);
  });

  it("records `throw undefined` as a failed attempt (was KB-3)", async () => {
    const { conveyor, worker, job } = await start({
      x: () => {
        throw undefined;
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x", backoff: { type: "fixed", delayMs: 60_000 } });
    await until(async () => (await job(j.id)).state === "delayed");
    expect(await job(j.id)).toMatchObject({ attempts: 1, lastError: "undefined" });
    await stopWorker(worker);
  });

  it("moves a job straight to dead for UnrecoverableError", async () => {
    const { conveyor, worker, job } = await start({
      x: () => {
        throw new UnrecoverableError("bad input");
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x", maxAttempts: 5 });
    await until(async () => (await job(j.id)).state === "dead");
    expect(await job(j.id)).toMatchObject({ attempts: 1, lastError: "bad input" });
    await stopWorker(worker);
  });

  it("moves a job with no registered handler to dead", async () => {
    const { conveyor, worker, job } = await start({});
    const j = await conveyor.enqueue({ queue: "q", name: "unknown", maxAttempts: 5 });
    await until(async () => (await job(j.id)).state === "dead");
    expect((await job(j.id)).lastError).toBe('no handler registered for "unknown"');
    await stopWorker(worker);
  });

  it("runs up to `concurrency` jobs at once", async () => {
    const gate = deferred();
    let running = 0;
    let peak = 0;
    const { conveyor, worker, job } = await start(
      {
        x: async () => {
          peak = Math.max(peak, ++running);
          await gate.promise;
          running--;
        },
      },
      { concurrency: 3 },
    );
    const jobs = await conveyor.enqueueBulk(Array.from({ length: 5 }, () => ({ queue: "q", name: "x" })));
    await until(() => running === 3);
    await advance(100);
    expect(peak).toBe(3);
    expect(worker.status.running).toHaveLength(3);
    gate.resolve();
    await until(async () => (await Promise.all(jobs.map((j) => job(j.id)))).every((x) => x.state === "completed"));
    expect(peak).toBe(3);
    await stopWorker(worker);
  });

  // Regression: when a worker starts with jobs already waiting, all its loops claim at the same
  // moment, and every one of them leased the same job: a worker with concurrency 4 ran the first
  // job 4 times.
  it("runs each job once when its loops claim at the same moment", async () => {
    const s = await setup({ clock });
    const jobs = await s.conveyor.enqueueBulk(Array.from({ length: 12 }, () => ({ queue: "q", name: "x" })));
    const runs: string[] = [];
    const handlers = new HandlerRegistry().register("x", ({ job }) => void runs.push(job.id));
    const worker = new Worker(s.broker, { queues: ["q"], handlers, concurrency: 4, pollMs: 10, maxPollMs: 10 });
    worker.start();
    const states = async () => Promise.all(jobs.map((j) => s.conveyor.getJob(j.id)));
    await until(async () => (await states()).every((x) => x.state === "completed"));
    expect(runs.toSorted()).toEqual(jobs.map((j) => j.id).toSorted());
    expect((await states()).map((j) => j.attempts)).toEqual(jobs.map(() => 1));
    await stopWorker(worker);
  });

  // Previously only the loop that went idle last was woken; the others waited out their poll
  // backoff (up to maxPollMs).
  it("wakes every idle loop when jobs are enqueued, not just one", async () => {
    const gate = deferred();
    let running = 0;
    const { conveyor, worker } = await start(
      {
        x: async () => {
          running++;
          await gate.promise;
        },
      },
      { concurrency: 4, pollMs: 10, maxPollMs: 60_000 },
    );
    await advance(200_000, 1000); // idle long enough for every loop to back off to the maximum
    await conveyor.enqueueBulk(Array.from({ length: 4 }, () => ({ queue: "q", name: "x" })));
    await advance(20);
    expect(running).toBe(4);
    gate.resolve();
    await stopWorker(worker);
  });

  // One enqueue wakes every idle loop; each tries to claim, and those that find nothing go back
  // to sleep. (Waking one loop per job would also start N jobs on N loops; this pins the rule.)
  it("wakes every idle loop for a single enqueue", async () => {
    const gate = deferred();
    // The handler blocks, so the loop that gets the job makes no further claims: every claim
    // counted below comes from a different loop.
    const { conveyor, broker, worker } = await start({ x: () => gate.promise }, { concurrency: 3, pollMs: 10, maxPollMs: 60_000 });
    await advance(200_000, 1000);
    const claims = vi.spyOn(broker, "claim");
    await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(20);
    expect(claims).toHaveBeenCalledTimes(3);
    gate.resolve();
    await stopWorker(worker);
  });

  it("wakes idle loops for jobs enqueued one at a time", async () => {
    const gate = deferred();
    let running = 0;
    const { conveyor, worker } = await start(
      {
        x: async () => {
          running++;
          await gate.promise;
        },
      },
      { concurrency: 3, pollMs: 10, maxPollMs: 60_000 },
    );
    await advance(200_000, 1000);
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(20);
    expect(running).toBe(3);
    gate.resolve();
    await stopWorker(worker);
  });

  // Resuming a paused queue used to wake nobody: its waiting jobs sat until the idle loops'
  // poll backoff ran out (up to maxPollMs).
  it("wakes idle loops when one of its queues is resumed", async () => {
    const { conveyor, worker, job } = await start({ x: () => "ok" }, { pollMs: 10, maxPollMs: 60_000 });
    await conveyor.pause("q");
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(200_000, 1000); // backed off to the maximum while the queue was paused
    expect((await job(j.id)).state).toBe("waiting");
    await conveyor.resume("q");
    await advance(20);
    expect((await job(j.id)).state).toBe("completed");
    await conveyor.resume("other"); // other queues don't matter (and don't break anything)
    await stopWorker(worker);
  });

  it("wakes up as soon as a job is enqueued instead of waiting out its poll backoff", async () => {
    const { conveyor, worker, job } = await start({ x: () => "done" }, { pollMs: 10, maxPollMs: 60_000 });
    await advance(200_000, 1000); // idle long enough to back off to the maximum poll interval
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(20);
    expect((await job(j.id)).state).toBe("completed");
    await stopWorker(worker);
  });

  it("wakes up as soon as a job it could run is unblocked", async () => {
    const { conveyor, broker, worker, job } = await start({ x: () => "done" }, { pollMs: 10, maxPollMs: 60_000 });
    const parent = await conveyor.enqueue({ queue: "elsewhere", name: "x" });
    const child = await conveyor.enqueue({ queue: "q", name: "x", dependsOn: [parent.id] });
    await advance(200_000, 1000); // idle long enough to back off to the maximum poll interval
    expect((await job(child.id)).state).toBe("blocked");
    const lease = await broker.claim(["elsewhere"], "other-worker");
    await broker.complete(parent.id, lease!.token);
    await advance(20);
    expect((await job(child.id)).state).toBe("completed");
    await stopWorker(worker);
  });

  it("ignores unblocked jobs in queues it doesn't work on", async () => {
    const { conveyor, broker, worker, job } = await start({ x: () => "done" }, { pollMs: 10, maxPollMs: 60_000 });
    const parent = await conveyor.enqueue({ queue: "elsewhere", name: "x" });
    const child = await conveyor.enqueue({ queue: "not-mine", name: "x", dependsOn: [parent.id] });
    await advance(200_000, 1000);
    const lease = await broker.claim(["elsewhere"], "other-worker");
    await broker.complete(parent.id, lease!.token);
    await advance(20);
    expect((await job(child.id)).state).toBe("waiting");
    await stopWorker(worker);
  });

  it("logs a failed claim and keeps polling", async () => {
    const { conveyor, broker, worker, records, job } = await start({ x: () => "ok" });
    vi.spyOn(broker, "claim").mockRejectedValueOnce(new Error("database is locked"));
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "completed");
    expect(records).toContainEqual(expect.objectContaining({ level: "error", msg: "claim failed", err: expect.objectContaining({ message: "database is locked" }) }));
    await stopWorker(worker);
  });

  it("keeps running when a heartbeat fails for a reason other than a lost lease", async () => {
    const gate = deferred();
    const { conveyor, broker, worker, records, job } = await start({ x: () => gate.promise.then(() => "ok") });
    vi.spyOn(broker, "heartbeat").mockRejectedValueOnce(new Error("database is locked"));
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "active");
    await advance(250);
    expect(records).toContainEqual(expect.objectContaining({ level: "error", msg: "heartbeat failed", err: expect.objectContaining({ message: "database is locked" }) }));
    gate.resolve();
    await until(async () => (await job(j.id)).state === "completed");
    await stopWorker(worker);
  });

  it("logs a failure that cannot be recorded", async () => {
    const { conveyor, broker, worker, records } = await start({
      x: () => {
        throw new Error("handler broke");
      },
    });
    const fail = vi.spyOn(broker, "fail").mockRejectedValue(new Error("database is locked"));
    await conveyor.enqueue({ queue: "q", name: "x" });
    await until(() => fail.mock.calls.length > 0);
    await advance(10);
    expect(records).toContainEqual(expect.objectContaining({ level: "error", msg: "could not record job failure" }));
    await stopWorker(worker);
  });

  it("refuses to start twice and needs at least one queue", async () => {
    const { broker, worker } = await start({});
    expect(() => worker.start()).toThrow("worker is running");
    expect(() => new Worker(broker, { queues: [], handlers: new HandlerRegistry() })).toThrow("worker needs at least one queue");
    await stopWorker(worker);
  });
});

describe("timeouts", () => {
  it("aborts the handler's signal with JobTimeoutError and fails the attempt", async () => {
    let reason: unknown;
    const { conveyor, worker, job } = await start({
      x: (ctx) => {
        ctx.signal.addEventListener("abort", () => (reason = ctx.signal.reason));
        return untilAborted(ctx);
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 500, backoff: { type: "fixed", delayMs: 60_000 } });
    await until(async () => (await job(j.id)).state === "active");
    await advance(480);
    expect((await job(j.id)).state).toBe("active");
    await until(async () => (await job(j.id)).state === "delayed", 100);
    expect(reason).toBeInstanceOf(JobTimeoutError);
    expect((await job(j.id)).lastError).toBe("job timed out after 500ms");
    await stopWorker(worker);
  });

  // A handler that ignores its timeout keeps running, so its job keeps its lease (and its loop)
  // until it stops: recording the failure earlier would let the retry run next to it. The other
  // loops carry on.
  it("keeps the slot and the lease of a handler that ignores its timeout; other loops carry on", async () => {
    const { conveyor, worker, job } = await start({ stuck: () => new Promise(() => {}), quick: () => "ok" }, { concurrency: 2 });
    const stuck = await conveyor.enqueue({ queue: "q", name: "stuck", timeoutMs: 200, maxAttempts: 1 });
    const quick = await conveyor.enqueue({ queue: "q", name: "quick" });
    await until(async () => (await job(quick.id)).state === "completed");
    await advance(5000, 50); // far past the timeout and the 1s lease
    expect(await job(stuck.id)).toMatchObject({ state: "active", attempts: 1, lastError: null });
    expect(await new Maintenance(conveyor).reap()).toBe(0); // heartbeats keep the lease alive
    expect(worker.status.running).toEqual([stuck.id]);
    await stopWorker(worker);
  });

  it("does not start the retry of a timed-out job while its handler is still running", async () => {
    const gate = deferred();
    let running = 0;
    let peak = 0;
    const { conveyor, worker, job } = await start(
      {
        x: async ({ job }) => {
          peak = Math.max(peak, ++running);
          try {
            if (job.attempts === 1) await gate.promise; // ignores its signal
            return `attempt ${job.attempts}`;
          } finally {
            running--;
          }
        },
      },
      { concurrency: 2 },
    );
    const m = new Maintenance(conveyor);
    const j = await conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 100, backoff: { type: "fixed", delayMs: 0 } });
    await until(async () => (await job(j.id)).state === "active");
    const first = await job(j.id);
    for (let t = 0; t < 3000; t += 100) {
      await advance(100);
      await m.promote(); // a retry would be due at once (no backoff)
      expect(await m.reap()).toBe(0);
    }
    // Still the first attempt, holding its original lease; no second run.
    expect(await job(j.id)).toMatchObject({ state: "active", attempts: 1, leaseToken: first.leaseToken });
    expect(peak).toBe(1);

    gate.resolve(); // the handler finally returns; its result is discarded
    await until(async () => (await job(j.id)).lastError === "job timed out after 100ms");
    await m.promote();
    await until(async () => (await job(j.id)).state === "completed");
    expect(await job(j.id)).toMatchObject({ attempts: 2, result: "attempt 2" });
    expect(peak).toBe(1);
    await stopWorker(worker);
  });

  // An operator can cancel a job whose handler is stuck after a timeout. The lease is then gone:
  // heartbeating stops after the first refusal instead of warning on every interval.
  it("stops heartbeating a timed-out job whose lease was lost", async () => {
    const { conveyor, worker, records, job } = await start({ x: () => new Promise(() => {}) }, { concurrency: 2 });
    const j = await conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 100 });
    await until(async () => (await job(j.id)).state === "active");
    await advance(300);
    await conveyor.cancel(j.id);
    await advance(2000, 50); // ten heartbeat intervals
    expect(records.filter((r) => String(r.msg).startsWith("lease lost")).map((r) => r.msg)).toEqual(["lease lost while waiting for the handler to stop"]);
    expect((await job(j.id)).state).toBe("cancelled");
    await stopWorker(worker);
  });

  it("records the timeout once the handler stops, if it honours its signal", async () => {
    const { conveyor, worker, job } = await start({ x: untilAborted });
    const j = await conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 100, backoff: { type: "fixed", delayMs: 60_000 } });
    await until(async () => (await job(j.id)).state === "active");
    await advance(120);
    expect(await job(j.id)).toMatchObject({ state: "delayed", lastError: "job timed out after 100ms", leaseToken: null });
    await stopWorker(worker);
  });

  it("on stop(), records the failure of a timed-out handler that is still running, within the grace period", async () => {
    const { conveyor, worker, job } = await start({ x: () => new Promise(() => {}) }, { shutdownTimeoutMs: 1000 });
    const j = await conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 100, maxAttempts: 1 });
    await until(async () => (await job(j.id)).state === "active");
    await advance(500); // timed out; the handler ignores it
    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    await advance(990);
    expect(stopped).toBe(false);
    await advance(20);
    expect(stopped).toBe(true);
    await stopping;
    // It did time out, so the attempt counts (unlike a plain shutdown, which hands the job back).
    expect(await job(j.id)).toMatchObject({ state: "dead", lastError: "job timed out after 100ms", leaseToken: null });
    expect(vi.getTimerCount()).toBe(0);
  });

  /**
   * Run a job with `timeoutMs` whose handler finishes when `gate` opens (or its signal aborts).
   * With `stored`, the job is written to the store directly, as a release from before timeouts
   * were limited could have left it; otherwise it is enqueued.
   */
  async function runGated(timeoutMs: number, stored = false) {
    const gate = deferred<string>();
    const { conveyor, worker, job } = await start({ x: (ctx) => Promise.race([gate.promise, untilAborted(ctx)]) });
    const request = { queue: "q", name: "x", backoff: { type: "fixed", delayMs: 60_000 } } as const;
    let j = await conveyor.enqueue(stored ? request : { ...request, timeoutMs });
    if (stored) {
      await conveyor.store.cancelJob(j.id, clock.now());
      j = { ...j, id: `${j.id}-old`, timeoutMs };
      await conveyor.store.insertJob(j);
    }
    await until(async () => (await job(j.id)).state === "active");
    await advance(1000, 50);
    const afterOneSecond = await job(j.id);
    gate.resolve("done");
    await until(async () => (await job(j.id)).state !== "active");
    const final = await job(j.id);
    await stopWorker(worker);
    return { afterOneSecond, final };
  }

  it("keeps running a job whose timeout is the longest a timer can wait (2^31 - 1 ms, 24.8 days)", async () => {
    const { afterOneSecond, final } = await runGated(2 ** 31 - 1);
    expect(afterOneSecond).toMatchObject({ state: "active", lastError: null });
    expect(final).toMatchObject({ state: "completed", result: "done" });
  });

  // Regression (was KB-29): Node's setTimeout waits at most 2^31 - 1 ms and replaces a longer
  // delay with 1 ms, so a job with a timeout of 24.9 days or more timed out at once, on every
  // attempt. Such timeouts are now refused, and a job stored with one before that (by an older
  // release) waits the longest a timer can instead of timing out at once.
  it("refuses a timeout longer than a timer can wait, and keeps running a job stored with one [KB-29]", async () => {
    const { conveyor } = await setup({ clock });
    await expect(conveyor.enqueue({ queue: "q", name: "x", timeoutMs: 2 ** 31 })).rejects.toThrow("timeoutMs must be at most 2147483647 (about 24.8 days)");
    const { afterOneSecond, final } = await runGated(2 ** 31, true);
    expect(afterOneSecond).toMatchObject({ state: "active", lastError: null, timeoutMs: 2 ** 31 });
    expect(final).toMatchObject({ state: "completed", result: "done" });
  });

  it("has no time limit when timeoutMs is 0", async () => {
    const gate = deferred();
    const { conveyor, worker, job } = await start({ x: () => gate.promise });
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(60_000, 100);
    expect((await job(j.id)).state).toBe("active");
    gate.resolve();
    await until(async () => (await job(j.id)).state === "completed");
    await stopWorker(worker);
  });
});

describe("leases while running", () => {
  it("heartbeats keep a long job's lease alive, so the reaper leaves it alone", async () => {
    const gate = deferred();
    const { conveyor, worker, job } = await start({ x: () => gate.promise }); // lease 1000ms, heartbeat 200ms
    const m = new Maintenance(conveyor);
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "active");
    for (let i = 0; i < 10; i++) {
      await advance(500);
      expect(await m.reap()).toBe(0);
      expect((await job(j.id)).leaseExpiresAt).toBeGreaterThan(clock.now());
    }
    gate.resolve();
    await until(async () => (await job(j.id)).state === "completed");
    await stopWorker(worker);
  });

  it("aborts a job that is cancelled while running and discards its result", async () => {
    let reason: unknown;
    const { conveyor, worker, records, job } = await start({
      x: async (ctx) => {
        ctx.signal.addEventListener("abort", () => (reason = ctx.signal.reason));
        await untilAborted(ctx).catch(() => {});
        return { late: true };
      },
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "active");
    await conveyor.cancel(j.id);
    await until(() => reason !== undefined, 500); // noticed at the next heartbeat
    expect(reason).toBeInstanceOf(LeaseLostError);
    await advance(50);
    expect(await job(j.id)).toMatchObject({ state: "cancelled", result: null });
    expect(records).toContainEqual(expect.objectContaining({ level: "warn", msg: "lease lost during execution", jobId: j.id }));
    await stopWorker(worker);
  });

  it("discards the result of a job whose lease expired and was reaped while it ran", async () => {
    const gate = deferred();
    const { conveyor, worker, records, job } = await start(
      { x: ({ job }) => (job.attempts === 1 ? gate.promise.then(() => "stale") : "fresh") },
      { heartbeatMs: 60_000 },
    );
    const j = await conveyor.enqueue({ queue: "q", name: "x", backoff: { type: "fixed", delayMs: 0 } });
    await until(async () => (await job(j.id)).state === "active");
    clock.advance(5000); // no heartbeat within the lease
    const m = new Maintenance(conveyor);
    await m.reap(); // a failed attempt; retried at once (no backoff)
    await m.promote();
    gate.resolve(); // the first run finishes late; the requeued job then runs again
    await until(async () => (await job(j.id)).state === "completed");
    expect(await job(j.id)).toMatchObject({ result: "fresh", attempts: 2 });
    expect(records).toContainEqual(expect.objectContaining({ msg: "job finished after its lease was lost; result discarded" }));
    await stopWorker(worker);
  });

  it("does not record the failure of a job whose lease was reaped and re-claimed while it ran", async () => {
    const gate = deferred();
    const { conveyor, worker, records, job } = await start(
      {
        x: ({ job }) => {
          if (job.attempts > 1) return new Promise(() => {}); // the second run is still going
          return gate.promise.then(() => {
            throw new Error("stale failure");
          });
        },
      },
      { heartbeatMs: 60_000, concurrency: 2 },
    );
    const j = await conveyor.enqueue({ queue: "q", name: "x", backoff: { type: "fixed", delayMs: 0 } });
    await until(async () => (await job(j.id)).state === "active");
    clock.advance(5000); // no heartbeat within the lease
    const m = new Maintenance(conveyor);
    await m.reap(); // a failed attempt; retried at once (no backoff)
    await m.promote();
    await until(async () => (await job(j.id)).attempts === 2); // claimed again by the other loop
    const second = await job(j.id);
    gate.resolve(); // the first run now fails, late
    await until(() => records.some((r) => r.msg === "job failed after its lease was lost; failure not recorded"));
    // lastError is the reaper's note about the lost lease, not the stale run's failure.
    expect(await job(j.id)).toMatchObject({ state: "active", leaseToken: second.leaseToken, lastError: "lease expired; worker w1 may have crashed or stalled" });
    expect(records).not.toContainEqual(expect.objectContaining({ msg: "could not record job failure" }));
    // The second run is still tracked (the first one's cleanup used to remove it, and stop()
    // then waited for it forever).
    expect(worker.status.running).toEqual([j.id]);
    await stopWorker(worker);
  });
});

describe("shutdown", () => {
  it("waits for jobs in flight to finish and takes no new ones", async () => {
    const gate = deferred();
    const { conveyor, worker, job } = await start({ x: () => gate.promise.then(() => "finished") }, { shutdownTimeoutMs: 30_000 });
    const inFlight = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(inFlight.id)).state === "active");

    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    expect(worker.status.state).toBe("stopping");
    const queued = await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(1000);
    expect(stopped).toBe(false);
    expect((await job(queued.id)).state).toBe("waiting");

    gate.resolve();
    await until(() => stopped);
    await stopping;
    expect(await job(inFlight.id)).toMatchObject({ state: "completed", result: "finished" });
    expect((await job(queued.id)).state).toBe("waiting");
    expect(worker.status.state).toBe("stopped");
  });

  it("leaves no timers behind once stopped", async () => {
    const { conveyor, worker, job } = await start({ x: () => "ok" }, { shutdownTimeoutMs: 30_000 });
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "completed");
    await stopWorker(worker);
    // Previously the 30s shutdown timer stayed armed, keeping a CLI worker's process alive.
    expect(vi.getTimerCount()).toBe(0);
  });

  it("after the shutdown timeout, aborts running jobs and hands them back without using an attempt", async () => {
    let reason: unknown;
    const { conveyor, worker, job } = await start(
      {
        x: (ctx) => {
          ctx.signal.addEventListener("abort", () => (reason = ctx.signal.reason));
          return untilAborted(ctx);
        },
      },
      { shutdownTimeoutMs: 1000 },
    );
    const j = await conveyor.enqueue({ queue: "q", name: "x", maxAttempts: 1 });
    await until(async () => (await job(j.id)).state === "active");

    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    await advance(990);
    expect(stopped).toBe(false);
    expect(reason).toBeUndefined();
    await advance(20);
    await stopping;

    expect(reason).toBeInstanceOf(WorkerShutdownError);
    // Previously the job was failed, and with maxAttempts 1 it went straight to dead.
    expect(await job(j.id)).toMatchObject({ state: "waiting", attempts: 0, lastError: null, leaseToken: null });
    expect((await conveyor.jobEvents(j.id)).at(-1)?.type).toBe("released");
    expect(worker.status.failed).toBe(0);
  });

  it("logs a job that cannot be released on shutdown", async () => {
    const { conveyor, broker, worker, records, job } = await start({ x: untilAborted }, { shutdownTimeoutMs: 100 });
    vi.spyOn(broker, "release").mockRejectedValueOnce(new Error("database is locked"));
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "active");
    await stopWorker(worker);
    expect(records).toContainEqual(expect.objectContaining({ level: "error", msg: "could not release job on shutdown" }));
  });

  // A second stop() used to return at once while the first was still waiting for running jobs,
  // so a caller that stopped twice (two shutdown hooks, a signal during shutdown) could exit
  // before the jobs were finished or released, leaving their leases to expire.
  it("a second stop() waits for the same shutdown as the first", async () => {
    const gate = deferred();
    const { conveyor, worker, job } = await start({ x: () => gate.promise.then(() => "done") }, { shutdownTimeoutMs: 1000 });
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await until(async () => (await job(j.id)).state === "active");
    let first = false;
    let second = false;
    const a = worker.stop().then(() => (first = true));
    const b = worker.stop().then(() => (second = true));
    await advance(100);
    expect({ first, second }).toEqual({ first: false, second: false });
    gate.resolve();
    await until(() => first && second);
    await Promise.all([a, b]);
    expect(await job(j.id)).toMatchObject({ state: "completed", result: "done" });
    await worker.stop(); // and once stopped, stop() returns at once
  });

  // Regression (was KB-20): stop() waited forever for a handler that ignored its signal.
  it("finishes within the grace period even if a handler ignores its signal, and hands the job back", async () => {
    const { conveyor, worker, job } = await start({ x: () => new Promise(() => {}) }, { shutdownTimeoutMs: 1000 });
    const j = await conveyor.enqueue({ queue: "q", name: "x", maxAttempts: 1 });
    await until(async () => (await job(j.id)).state === "active");
    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    await advance(990);
    expect(stopped).toBe(false);
    await advance(20);
    expect(stopped).toBe(true);
    await stopping;
    expect(await job(j.id)).toMatchObject({ state: "waiting", attempts: 0, leaseToken: null });
    expect((await conveyor.jobEvents(j.id)).at(-1)?.type).toBe("released");
    expect(vi.getTimerCount()).toBe(0);
  });

  // Regression (was KB-21): a claim already under way when stop() was called still ran its job,
  // and stop() waited for it with no time limit.
  it("hands back, without running, a job claimed after stop() was called", async () => {
    const ran = vi.fn();
    const { conveyor, broker, worker, job } = await start({ x: ran }, { shutdownTimeoutMs: 1000 });
    await advance(5); // the worker's first claim (made by start(), before the spy) finds nothing
    const gate = deferred();
    const claim = broker.claim.bind(broker);
    vi.spyOn(broker, "claim").mockImplementation(async (...args) => {
      await gate.promise;
      return claim(...args);
    });
    const j = await conveyor.enqueue({ queue: "q", name: "x" });
    await advance(50); // the loop is now waiting inside claim()
    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    gate.resolve();
    await until(() => stopped, 5000);
    await stopping;
    expect(ran).not.toHaveBeenCalled();
    expect(await job(j.id)).toMatchObject({ state: "waiting", attempts: 0 });
    expect((await conveyor.jobEvents(j.id)).map((e) => e.type)).toEqual(["enqueued", "claimed", "released"]);
  });

  // Regression (was KB-22): stop() during a claim waited out a whole poll interval, because
  // the idle wait's abort listener was added after the abort had fired.
  it("stops promptly even when stop() is called while the worker is polling", async () => {
    const { worker } = await start({}, { pollMs: 5000, maxPollMs: 5000 });
    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true)); // the loop is inside its first claim()
    await vi.advanceTimersByTimeAsync(0);
    expect(stopped).toBe(true);
    await stopping;
    expect(vi.getTimerCount()).toBe(0);
  });

  it("stops promptly while idle between polls", async () => {
    const { worker } = await start({}, { pollMs: 5000, maxPollMs: 5000 });
    await advance(100); // now waiting in the idle timer
    let stopped = false;
    const stopping = worker.stop().then(() => (stopped = true));
    await vi.advanceTimersByTimeAsync(0);
    expect(stopped).toBe(true);
    await stopping;
  });

  it("is safe to call stop() more than once", async () => {
    const { worker } = await start({});
    let done = false;
    const both = Promise.all([worker.stop(), worker.stop()]).then(() => (done = true));
    await until(() => done);
    await both;
    await stopWorker(worker);
    expect(worker.status.state).toBe("stopped");
  });
});
