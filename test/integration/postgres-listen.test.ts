// LISTEN/NOTIFY wake-ups on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL).
//
// The worker under test runs on its own store (its own pool and listener connection) and polls
// only every 60 s, so a job it starts within a second was found because it was woken. The other
// side (a producer, another worker, a reaper) runs on a second store: another connection, as
// another process would be.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg, reconnectDelayMs } from "../../src/storage/postgres/pg-db.js";
import { channelOf, connectPostgresStore, type PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { HandlerRegistry, type JobContext } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

describe("reconnectDelayMs", () => {
  it("backs off from about 100 ms, doubling, up to 5 s, with jitter", () => {
    expect([0, 1, 2, 3, 5, 6, 10].map((a) => reconnectDelayMs(a, () => 1))).toEqual([100, 200, 400, 800, 3200, 5000, 5000]);
    expect(reconnectDelayMs(0, () => 0)).toBe(50);
  });
});

describe.runIf(TEST_DATABASE_URL)("LISTEN/NOTIFY wake-ups on a PostgreSQL server", () => {
  let admin: Db;
  let n = 0;
  let schema: string;
  const stores: PostgresStore[] = [];
  const workers: Worker[] = [];

  const openStore = async (opts: { poolSize?: number; listen?: boolean } = {}) => {
    const s = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: opts.poolSize ?? 3, listen: opts.listen });
    stores.push(s);
    return s;
  };

  /** The listener backends (pid) of this schema's channel. */
  const listeners = async () =>
    (
      await admin.query<{ pid: number }>(
        "SELECT pid FROM pg_stat_activity WHERE application_name = 'conveyor listener' AND query = $1 AND datname = current_database()",
        [`LISTEN "${channelOf(schema)}"`],
      )
    ).rows.map((r) => r.pid);

  async function until(what: string, cond: () => boolean | Promise<boolean>, timeoutMs = 5000) {
    const deadline = Date.now() + timeoutMs;
    while (!(await cond())) {
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  /**
   * A worker on its own store that only polls every `pollMs` (60 s by default): it starts jobs
   * promptly only if something wakes it. Its handler records when each job started and holds
   * it until released.
   */
  async function sleepyWorker(opts: { queues?: string[]; concurrency?: number; pollMs?: number; listen?: boolean } = {}) {
    const store = await openStore({ listen: opts.listen });
    const { logger, records } = memoryLogger("info");
    const conveyor = new Conveyor({ store, logger });
    const started = new Map<string, number>();
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const handlers = new HandlerRegistry();
    handlers.register("x", async ({ job }: JobContext) => {
      started.set(job.id, Date.now());
      await gate;
      return null;
    });
    const pollMs = opts.pollMs ?? 60_000;
    const worker = new Worker(new Broker(conveyor), { queues: opts.queues ?? ["q"], handlers, concurrency: opts.concurrency ?? 1, pollMs, maxPollMs: pollMs });
    workers.push(worker);
    worker.start();
    if (opts.listen !== false) await until("the worker to listen", () => records.some((r) => String(r.msg).includes("LISTEN")));
    // Its loops have looked once (finding nothing) and are asleep.
    await until("the loops to go idle", () => (worker as unknown as { idleLoops: Set<unknown> }).idleLoops.size === (opts.concurrency ?? 1));
    return { worker, started, release, store };
  }

  /** The other side: a Conveyor on another store (another connection, as another process). */
  async function elsewhere() {
    const store = await openStore();
    const conveyor = new Conveyor({ store });
    return { store, conveyor, broker: new Broker(conveyor), maintenance: new Maintenance(conveyor) };
  }

  const startedWithin = async (started: Map<string, number>, id: string, since: number, ms = 1000) => {
    await until(`job ${id} to start`, () => started.has(id), ms);
    return started.get(id)! - since;
  };

  beforeEach(async () => {
    admin ??= await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    schema = testSchema("listen");
    const first = await openStore();
    await first.migrate();
  });

  afterEach(async () => {
    for (const w of workers.splice(0)) await w.stop();
    for (const s of stores.splice(0)) await s.close();
    await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  });

  it("an enqueue elsewhere wakes every idle loop of a worker at once", async () => {
    const { started, release } = await sleepyWorker({ concurrency: 3 });
    const other = await elsewhere();
    const t0 = Date.now();
    const jobs = await other.conveyor.enqueueBulk([0, 1, 2].map(() => ({ queue: "q", name: "x" })));
    // All three loops woke: three jobs running at once, well before any poll.
    for (const j of jobs) expect(await startedWithin(started, j.id, t0)).toBeLessThan(1000);
    release();
  });

  it.each([
    [
      "a retry",
      async (o: Awaited<ReturnType<typeof elsewhere>>) => {
        const job = await o.conveyor.enqueue({ queue: "other", name: "x", maxAttempts: 1 });
        const lease = (await o.broker.claim(["other"], "w"))!;
        await o.broker.fail(job.id, lease.token, "boom");
        await o.store.forTenant(DEFAULT_TENANT).upsertQueue({ ...(await o.conveyor.queueSettings("other")), name: "other" }); // (no effect on q)
        return { run: () => o.conveyor.retry(job.id), jobId: job.id, queue: "other" };
      },
    ],
    [
      "an unblock",
      async (o: Awaited<ReturnType<typeof elsewhere>>) => {
        const parent = await o.conveyor.enqueue({ queue: "parents", name: "p" });
        const child = await o.conveyor.enqueue({ queue: "q", name: "x", dependsOn: [parent.id] });
        const lease = (await o.broker.claim(["parents"], "w"))!;
        return { run: () => o.broker.complete(parent.id, lease.token), jobId: child.id, queue: "q" };
      },
    ],
    [
      "a release",
      async (o: Awaited<ReturnType<typeof elsewhere>>) => {
        const job = await o.conveyor.enqueue({ queue: "q", name: "x" });
        const lease = (await o.broker.claim(["q"], "another-worker"))!;
        return { run: () => o.broker.release(job.id, lease.token), jobId: job.id, queue: "q" };
      },
    ],
    [
      "a delayed job becoming due (the promoter, elsewhere)",
      async (o: Awaited<ReturnType<typeof elsewhere>>) => {
        const job = await o.conveyor.enqueue({ queue: "q", name: "x", delayMs: 200 });
        await new Promise((r) => setTimeout(r, 250));
        return { run: () => o.maintenance.promote(), jobId: job.id, queue: "q" };
      },
    ],
    [
      "a resume",
      async (o: Awaited<ReturnType<typeof elsewhere>>) => {
        await o.conveyor.pause("q");
        const job = await o.conveyor.enqueue({ queue: "q", name: "x" });
        return { run: () => o.conveyor.resume("q"), jobId: job.id, queue: "q" };
      },
    ],
  ])("%s elsewhere wakes the idle worker at once", async (_label, arrange) => {
    const other = await elsewhere();
    const { run, jobId, queue } = await arrange(other);
    const { started, release } = await sleepyWorker({ queues: [queue] });
    const t0 = Date.now();
    await run();
    expect(await startedWithin(started, jobId, t0)).toBeLessThan(1000);
    release();
  });

  it("notifies only when the transaction commits: a rolled-back enqueue wakes nobody", async () => {
    const watcher = await openStore();
    const hints: string[] = [];
    const watch = (await watcher.watchQueues({ onWake: (q) => hints.push(q) }))!;
    const other = await elsewhere();
    const ok = { queue: "q", name: "x" } as const;
    // A batch whose last insert fails (a duplicate id) rolls back, notification and all.
    const [first] = await other.conveyor.enqueueBulk([ok]);
    await until("the first hint", () => hints.length === 1);
    const dup = { ...first!, id: first!.id };
    await expect(other.store.forTenant(DEFAULT_TENANT).insertJobs([{ ...dup, id: `${first!.id}-new` }, dup], [])).rejects.toThrow();
    await new Promise((r) => setTimeout(r, 500));
    expect(hints).toEqual(["q"]); // nothing from the rolled-back batch
    await watch.close();
  });

  it("listens on a connection of its own, outside the pool: with a pool of one, claims still run", async () => {
    const store = await openStore({ poolSize: 1 });
    const watch = (await store.watchQueues({ onWake: () => {} }))!;
    expect(await listeners()).toHaveLength(1);
    const conveyor = new Conveyor({ store });
    const job = await conveyor.enqueue({ queue: "q", name: "x" });
    expect((await new Broker(conveyor).claim(["q"], "w"))?.job.id).toBe(job.id);
    await watch.close();
    expect(await listeners()).toEqual([]);
  });

  it("treats a notification as a hint only: junk or no work wakes the loops, which find nothing and sleep again", async () => {
    const { worker, started, release } = await sleepyWorker({ concurrency: 2 });
    for (const payload of ["q", 'x"; DROP TABLE jobs; --', "", "q".repeat(500)]) await admin.query("SELECT pg_notify($1, $2)", [channelOf(schema), payload]);
    await new Promise((r) => setTimeout(r, 300));
    expect(started.size).toBe(0);
    expect(worker.status.state).toBe("running");
    // A job written behind the store's back (no notification of its own), then a hint that says
    // nothing about it: the woken loops claim it. What a notification carries is never trusted.
    await admin.query(
      `INSERT INTO "${schema}".jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('silent', 'q', 'x', 'waiting', 0, 0, 0, 'default')`,
    );
    const t0 = Date.now();
    await admin.query("SELECT pg_notify($1, $2)", [channelOf(schema), "q"]);
    expect(await startedWithin(started, "silent", t0)).toBeLessThan(1000);
    release();
  });

  it("keeps polling while the listener connection is down, and reconnects", async () => {
    const { started, release } = await sleepyWorker({ pollMs: 100 });
    const other = await elsewhere();
    // Kill the listener's backend again and again for two seconds: it is down most of the time.
    const killing = (async () => {
      const end = Date.now() + 2000;
      while (Date.now() < end) {
        for (const pid of await listeners()) await admin.query("SELECT pg_terminate_backend($1)", [pid]);
        await new Promise((r) => setTimeout(r, 20));
      }
    })();
    await new Promise((r) => setTimeout(r, 300));
    const t0 = Date.now();
    const job = await other.conveyor.enqueue({ queue: "q", name: "x" });
    expect(await startedWithin(started, job.id, t0, 1500)).toBeLessThan(1500); // found by polling (every 100 ms)
    await killing;
    await until("the listener to reconnect", async () => (await listeners()).length === 1, 10_000);
    release();
  });

  it("after the listener reconnects, looks for work once: a job enqueued while it was down starts without waiting for a poll", async () => {
    for (let attempt = 1; ; attempt++) {
      const { started, release, store } = await sleepyWorker();
      const other = await elsewhere();
      const [old] = await listeners();
      await admin.query("SELECT pg_terminate_backend($1)", [old]);
      // Enqueue before the listener is back (it waits at least 50 ms): the notification is lost.
      const job = await other.conveyor.enqueue({ queue: "q", name: "x" });
      const enqueuedAt = (await admin.query<{ t: Date }>("SELECT now() AS t")).rows[0]!.t;
      await until("a new listener", async () => {
        const l = await listeners();
        return l.length === 1 && l[0] !== old;
      });
      const [fresh] = await listeners();
      const backendStart = (await admin.query<{ t: Date }>("SELECT backend_start AS t FROM pg_stat_activity WHERE pid = $1", [fresh])).rows[0]!.t;
      if (backendStart <= enqueuedAt && attempt < 5) {
        // The listener was back before the enqueue committed: it got the notification, and this
        // round proves nothing about the catch-up. Try again.
        release();
        await store.close();
        continue;
      }
      expect(backendStart > enqueuedAt).toBe(true);
      expect(await startedWithin(started, job.id, Date.now(), 2000)).toBeLessThan(2000); // the catch-up poll, not the 60 s one
      release();
      return;
    }
  }, 30_000);

  it("stopping the worker closes the listener", async () => {
    const { worker, release } = await sleepyWorker({ concurrency: 2 });
    expect(await listeners()).toHaveLength(1);
    release();
    await worker.stop();
    await until("the listener to close", async () => (await listeners()).length === 0);
  });

  it("with LISTEN off, the worker only polls", async () => {
    const { started, release } = await sleepyWorker({ listen: false, pollMs: 60_000 });
    expect(await listeners()).toEqual([]);
    const other = await elsewhere();
    const job = await other.conveyor.enqueue({ queue: "q", name: "x" });
    await new Promise((r) => setTimeout(r, 1000));
    expect(started.has(job.id)).toBe(false);
    release();
  });
});
