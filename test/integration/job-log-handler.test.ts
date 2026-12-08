// Handlers writing job logs (ctx.log; docs/job-logs.md, "Writing from a handler"), through a real
// Worker, on SQLite and PGlite; and one test on a PostgreSQL server (CONVEYOR_TEST_DATABASE_URL):
// a handler logging many lines while its lease is lost. Real timers, with short poll, heartbeat
// and flush intervals.
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { ConveyorConfig } from "../../src/core/config.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Store } from "../../src/storage/store.js";
import { HandlerRegistry, type JobHandler } from "../../src/worker/handlers.js";
import { Worker, type WorkerOptions } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { connectPostgresStore } from "../../src/storage/postgres/postgres-store.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(cond: () => boolean | Promise<boolean>, what: string, maxMs = 10_000): Promise<void> {
  const end = Date.now() + maxMs;
  while (Date.now() < end) {
    if (await cond()) return;
    await sleep(10);
  }
  throw new Error(`${what}: not within ${maxMs} ms`);
}

/** Short intervals, so tests take milliseconds: poll 10 ms, heartbeat 50 ms, flush after 20 ms. */
const WORKER: Partial<WorkerOptions> = { pollMs: 10, maxPollMs: 20, heartbeatMs: 50, jobLogs: { flushMs: 20, closeTimeoutMs: 500 } };

function harnessFor(spec: StoreSpec) {
  const opened: { h: StoreHarness; workers: Worker[] }[] = [];

  async function open(config: Partial<ConveyorConfig> = {}, loggerLevel: "info" | "debug" = "info") {
    const h = await spec.create();
    const entry = { h, workers: [] as Worker[] };
    opened.push(entry);
    const { logger, records } = memoryLogger(loggerLevel);
    const conveyor = new Conveyor({ store: h.store, logger, config: { leaseMs: 1000, heartbeatMs: 100, ...config } });
    await conveyor.init();
    const broker = new Broker(conveyor);
    const start = (handlers: Record<string, JobHandler>, opts: Partial<WorkerOptions> = {}) => {
      const registry = new HandlerRegistry();
      for (const [name, fn] of Object.entries(handlers)) registry.register(name, fn);
      const worker = new Worker(broker, { queues: ["q"], handlers: registry, ...WORKER, ...opts, jobLogs: { ...WORKER.jobLogs, ...opts.jobLogs } });
      entry.workers.push(worker);
      worker.start();
      return worker;
    };
    const view = h.store.forTenant(DEFAULT_TENANT);
    const finished = (id: string) => until(async () => ["completed", "dead", "cancelled"].includes((await conveyor.getJob(id)).state), `job ${id} finished`);
    const lines = async (id: string) => (await view.listJobLogs(id, { limit: 500 }))!.items;
    return { store: h.store, conveyor, broker, start, view, finished, lines, records };
  }

  async function closeAll() {
    for (const { h, workers } of opened.splice(0)) {
      for (const w of workers) await w.stop();
      await h.cleanup();
    }
  }
  return { open, closeAll };
}

describe.each([sqliteFileSpec, pgliteSpec()])("handlers writing job logs: $name", (spec) => {
  const { open, closeAll } = harnessFor(spec);
  beforeAll(async () => {
    await spec.prepare?.();
  }, 120_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    await closeAll();
  });

  it("stores a handler's lines in order, with their levels and fields, all before its result is recorded", async () => {
    const t = await open();
    const atCompletion: number[] = [];
    const complete = t.broker.complete.bind(t.broker);
    vi.spyOn(t.broker, "complete").mockImplementation(async (id, token, result) => {
      atCompletion.push((await t.lines(id)).length);
      return complete(id, token, result);
    });
    t.start({
      work: async ({ log }) => {
        log.debug("starting", { step: 0 });
        log("plain");
        await sleep(30); // the first lines are written meanwhile
        log.warn("slow", { ms: 30, host: "db-1", retry: true, note: null });
        log.error("almost done");
        log.info("done"); // written only when the handler returns
        return "ok";
      },
    });
    const job = await t.conveyor.enqueue({ queue: "q", name: "work" });
    await t.finished(job.id);
    expect((await t.conveyor.getJob(job.id)).state).toBe("completed");
    expect((await t.lines(job.id)).map((l) => [l.seq, l.attempt, l.level, l.message, l.fields])).toEqual([
      [1, 1, "debug", "starting", { step: 0 }],
      [2, 1, "info", "plain", null],
      [3, 1, "warn", "slow", { ms: 30, host: "db-1", retry: true, note: null }],
      [4, 1, "error", "almost done", null],
      [5, 1, "info", "done", null],
    ]);
    expect(atCompletion).toEqual([5]);
  });

  it("a handler that throws: its lines, the last one too, are stored before the failure; the retry's lines are its own attempt", async () => {
    const t = await open();
    const atFailure: number[] = [];
    const fail = t.broker.fail.bind(t.broker);
    vi.spyOn(t.broker, "fail").mockImplementation(async (id, token, err, opts) => {
      atFailure.push((await t.lines(id)).length);
      return fail(id, token, err, opts);
    });
    t.start({
      flaky: async ({ job, log }) => {
        log(`attempt ${job.attempts}`);
        if (job.attempts === 1) {
          log.error("about to fail", { code: "E1" });
          throw new Error("boom");
        }
        return null;
      },
    });
    const job = await t.conveyor.enqueue({ queue: "q", name: "flaky", maxAttempts: 2, backoff: { type: "fixed", delayMs: 10 } });
    // (No maintenance runs here: promote the retry once it is due.)
    await until(async () => (await t.store.promoteDelayed(Date.now() + 60_000, 10), (await t.conveyor.getJob(job.id)).state === "completed"), "retried and completed");
    expect(atFailure).toEqual([2]);
    expect((await t.lines(job.id)).map((l) => [l.attempt, l.message])).toEqual([
      [1, "attempt 1"],
      [1, "about to fail"],
      [2, "attempt 2"],
    ]);
    expect((await t.view.listJobLogAttempts(job.id))!.map((a) => [a.attempt, a.lines, a.dropped])).toEqual([
      [1, 2, 0],
      [2, 1, 0],
    ]);
  });

  it("writes in batches: a loop of 250 lines makes a few writes, not 250", async () => {
    const t = await open();
    const appends = vi.spyOn(t.broker, "appendLogs");
    t.start({
      chatty: ({ log }) => {
        for (let i = 0; i < 250; i++) log(`line ${i}`);
      },
    });
    const job = await t.conveyor.enqueue({ queue: "q", name: "chatty" });
    await t.finished(job.id);
    expect((await t.lines(job.id)).map((l) => l.message)).toEqual(Array.from({ length: 250 }, (_, i) => `line ${i}`));
    expect(appends.mock.calls.length).toBeLessThanOrEqual(3);
  });

  it("after the handler returned, and after its lease was lost, log() doesn't throw and stores nothing", async () => {
    const t = await open();
    const late: unknown[] = [];
    const tryLog = (log: (m: string) => void, m: string) => {
      try {
        log(m);
      } catch (err) {
        late.push(err);
      }
    };
    t.start({
      // Returns at once; logs later, from a timer it left behind.
      returns: ({ log }) => {
        log("in time");
        setTimeout(() => tryLog(log, "too late"), 50);
        return null;
      },
      // Its job is cancelled while it runs: the heartbeat finds the lease gone and aborts it; it
      // logs once aborted, and again later.
      cancelled: ({ log, signal }) =>
        new Promise((resolve) => {
          log("before the cancel");
          signal.addEventListener("abort", () => {
            tryLog(log, "after the lease was lost");
            setTimeout(() => (tryLog(log, "much later"), resolve(null)), 50);
          });
        }),
    });
    const returns = await t.conveyor.enqueue({ queue: "q", name: "returns" });
    await t.finished(returns.id);
    const cancelled = await t.conveyor.enqueue({ queue: "q", name: "cancelled" });
    await until(async () => (await t.lines(cancelled.id)).length === 1, "its first line stored");
    await t.conveyor.cancel(cancelled.id);
    await sleep(300);
    expect(late).toEqual([]);
    expect((await t.lines(returns.id)).map((l) => l.message)).toEqual(["in time"]);
    expect((await t.lines(cancelled.id)).map((l) => l.message)).toEqual(["before the cancel"]);
  });

  it("a handler logging without end: its attempt's cap holds, the rest is counted as dropped, and it stops costing writes", async () => {
    const t = await open({ jobLogMaxLineBytes: 256, jobLogMaxAttemptBytes: 2000, jobLogMaxJobBytes: 4000 });
    const appends = vi.spyOn(t.broker, "appendLogs");
    let finishedAt = 0;
    t.start({
      endless: async ({ log }) => {
        const started = Date.now();
        for (let i = 0; i < 20_000; i++) {
          log(`line ${i}`.padEnd(100 - 64, ".")); // 100 bytes each
          if (i % 500 === 0) await sleep(1); // let writes happen
        }
        finishedAt = Date.now() - started;
        return null;
      },
    });
    const job = await t.conveyor.enqueue({ queue: "q", name: "endless" });
    await t.finished(job.id);
    const [attempt] = (await t.view.listJobLogAttempts(job.id))!;
    expect(attempt).toMatchObject({ lines: 20, bytes: 2000, dropped: 20_000 - 20 });
    // One write found the attempt full; after that, only the last write (to count what was dropped).
    expect(appends.mock.calls.length).toBeLessThanOrEqual(3);
    expect(finishedAt).toBeLessThan(5000);
  });

  it("a handler that logs faster than the store writes: at most 1000 lines held, the rest dropped and counted; the handler isn't held up", async () => {
    const t = await open();
    const appendLogs = t.broker.appendLogs.bind(t.broker);
    vi.spyOn(t.broker, "appendLogs").mockImplementation(async (...args) => (await sleep(200), appendLogs(...args)));
    let tookMs = -1;
    // The last write must not be cut short here (that's the next test's subject): the default 5 s.
    t.start(
      {
        burst: ({ log }) => {
          const started = Date.now();
          for (let i = 0; i < 5000; i++) log(`line ${i}`);
          tookMs = Date.now() - started;
          return null;
        },
      },
      { jobLogs: { closeTimeoutMs: 5000 } },
    );
    const job = await t.conveyor.enqueue({ queue: "q", name: "burst" });
    await t.finished(job.id);
    expect(tookMs).toBeGreaterThanOrEqual(0);
    expect(tookMs).toBeLessThan(200);
    const [attempt] = (await t.view.listJobLogAttempts(job.id))!;
    expect(attempt).toMatchObject({ lines: 1000, dropped: 4000 });
    expect((await t.lines(job.id)).map((l) => l.message).slice(0, 3)).toEqual(["line 0", "line 1", "line 2"]);
  });

  it("a store that fails or hangs: the handler goes on, the job's result is recorded anyway (after closeTimeoutMs at most), and nothing crashes", async () => {
    const t = await open();
    let mode: "fail" | "hang" = "fail";
    vi.spyOn(t.broker, "appendLogs").mockImplementation(() => (mode === "fail" ? Promise.reject(new Error("database unavailable")) : new Promise(() => {})));
    t.start({
      logs: async ({ log }) => {
        for (let i = 0; i < 10; i++) {
          log(`line ${i}`);
          await sleep(5);
        }
        return "done";
      },
    });
    const failing = await t.conveyor.enqueue({ queue: "q", name: "logs" });
    await t.finished(failing.id);
    expect(await t.conveyor.getJob(failing.id)).toMatchObject({ state: "completed", result: "done" });
    expect(await t.view.listJobLogAttempts(failing.id)).toEqual([]);
    mode = "hang";
    const started = Date.now();
    const hanging = await t.conveyor.enqueue({ queue: "q", name: "logs" });
    await t.finished(hanging.id);
    expect(await t.conveyor.getJob(hanging.id)).toMatchObject({ state: "completed", result: "done" });
    expect(Date.now() - started).toBeLessThan(3000);
  });

  it("prints nothing new: the worker's output is the same with and without ctx.log, and the console isn't used", async () => {
    const consoleCalls = (["log", "info", "warn", "error", "debug"] as const).map((m) => vi.spyOn(console, m));
    const run = async (logs: boolean) => {
      const t = await open();
      t.start({
        job: ({ log }) => {
          if (logs) for (let i = 0; i < 300; i++) log.warn(`secret line ${i}`, { i });
          return null;
        },
      });
      const job = await t.conveyor.enqueue({ queue: "q", name: "job" });
      await t.finished(job.id);
      return t.records.map((r) => `${String(r.level)} ${String(r.msg)}`);
    };
    const without = await run(false);
    const withLogs = await run(true);
    expect(withLogs).toEqual(without);
    for (const spy of consoleCalls) expect(spy).not.toHaveBeenCalled();
  });

  it("the caps and the tenant: another tenant's worker's lines are its own, and count against its own cap only", async () => {
    const t = await open({ jobLogMaxLineBytes: 256, jobLogMaxAttemptBytes: 256, jobLogMaxJobBytes: 256, jobLogMaxTenantBytes: 300 });
    const other = "bravo" as Parameters<Store["insertTenant"]>[0]["id"];
    await t.store.insertTenant({ id: other, name: other, status: "active", createdAt: 0, updatedAt: 0 });
    const mine = await t.conveyor.forTenant(other);
    const registry = new HandlerRegistry().register("x", ({ log }) => (log("from bravo".padEnd(100 - 64, ".")), null));
    const theirWorker = new Worker(new Broker(mine), { queues: ["q"], handlers: registry, ...WORKER });
    theirWorker.start();
    t.start({ x: ({ log }) => (log("from default".padEnd(200 - 64, ".")), null) });
    const a = await t.conveyor.enqueue({ queue: "q", name: "x" });
    const b = await mine.enqueue({ queue: "q", name: "x" });
    await t.finished(a.id);
    await until(async () => (await mine.getJob(b.id)).state === "completed", "bravo's job");
    await theirWorker.stop();
    expect((await t.lines(a.id)).map((l) => l.bytes)).toEqual([200]);
    expect((await mine.store.listJobLogs(b.id))!.items.map((l) => [l.message.slice(0, 10), l.bytes])).toEqual([["from bravo", 100]]);
    expect(await t.view.listJobLogs(b.id)).toBeUndefined();
  });
});

// One real-server test: PGlite has a single connection, so nothing there runs at the same time.
describe.runIf(TEST_DATABASE_URL)("handlers writing job logs on a PostgreSQL server", () => {
  const spec = postgresSpec(TEST_DATABASE_URL!);
  const { open, closeAll } = harnessFor(spec);
  beforeAll(async () => {
    await spec.prepare?.();
  });
  afterAll(async () => {
    await closeAll();
    await spec.teardown?.();
  });

  it("a handler logging many lines while its lease is lost: no line lands after the lease ended, and log() never throws", async () => {
    const t = await open();
    // Another process (its own pool) ends the lease: it cancels the job.
    const other = await connectPostgresStore(TEST_DATABASE_URL!, { schema: (t.store as unknown as { schema: string }).schema });
    try {
      const otherConveyor = new Conveyor({ store: other });
      const thrown: unknown[] = [];
      let logged = 0;
      let stopLogging = false;
      let handlerDone = false;
      t.start({
        // Ignores its signal and logs on, in bursts, for a while after the lease is gone.
        chatty: async ({ log }) => {
          while (!stopLogging) {
            for (let i = 0; i < 50; i++) {
              try {
                log(`line ${logged++}`, { i });
              } catch (err) {
                thrown.push(err);
              }
            }
            await sleep(2);
          }
          handlerDone = true;
          return null;
        },
      });
      const job = await t.conveyor.enqueue({ queue: "q", name: "chatty" });
      await until(async () => (await t.lines(job.id)).length >= 300, "lines written while the lease is held");
      await otherConveyor.cancel(job.id);
      // Read at once after the cancel committed: nothing may be added after this.
      const atCancel = (await other.forTenant(DEFAULT_TENANT).listJobLogAttempts(job.id))!.reduce((n, a) => n + a.lines, 0);
      const loggedAtCancel = logged;
      // The handler logs on (it ignores its signal) for several heartbeats and flushes more.
      await sleep(500);
      stopLogging = true;
      await until(() => handlerDone, "the handler stopped");
      await sleep(200);
      expect(logged - loggedAtCancel).toBeGreaterThan(1000);
      expect(thrown).toEqual([]);
      const view = other.forTenant(DEFAULT_TENANT);
      expect((await view.listJobLogAttempts(job.id))!.map((a) => a.lines)).toEqual([atCancel]);
      expect((await view.getJob(job.id))!.state).toBe("cancelled");
      const seqs = [];
      for (let after = 0; ; ) {
        const page = (await view.listJobLogs(job.id, { after, limit: 500 }))!;
        seqs.push(...page.items.map((l) => l.seq));
        if (page.nextCursor === null) break;
        after = page.nextCursor;
      }
      expect(seqs).toEqual(Array.from({ length: atCancel }, (_, i) => i + 1));
    } finally {
      await other.close();
    }
  }, 60_000);
});
