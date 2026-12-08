// Idle workers find a held job of a concurrency group as soon as it may run: when a slot of its
// group comes back, or the group's limit is raised or removed. The worker under test polls only
// every 60 s, so a held job it starts within a second or two was found because it was woken.
//
// In one process (SQLite and PGlite): through the events the change published on the process's bus
// (Worker.start). Across processes (a PostgreSQL server, CONVEYOR_TEST_DATABASE_URL): through the
// NOTIFY the change sent in its transaction, with the worker on a store of its own.
import { afterEach, beforeAll, afterAll, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { Job } from "../../src/core/types.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, type PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry, type JobContext } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { pgliteSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

const POLL_MS = 60_000;

async function until(what: string, cond: () => boolean | Promise<boolean>, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await cond())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A worker that polls only every POLL_MS; records the jobs it starts, and holds them until released. */
function sleepyWorker(conveyor: Conveyor) {
  const started = new Set<string>();
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  const handlers = new HandlerRegistry();
  handlers.register("x", async ({ job }: JobContext) => {
    started.add(job.id);
    await gate;
    return null;
  });
  const worker = new Worker(new Broker(conveyor), { queues: ["q"], handlers, concurrency: 1, pollMs: POLL_MS, maxPollMs: POLL_MS });
  return { worker, started, release };
}

/** What frees the held job's way: done through `c` (and its broker `b`) to the running job of the group. */
type Trigger = (c: Conveyor, b: Broker, running: { job: Job; token: string }) => Promise<unknown>;
const TRIGGERS: [string, Trigger][] = [
  ["its group's running job completes", (_c, b, r) => b.complete(r.job.id, r.token, null)],
  ["its group's running job fails, to be retried later", (_c, b, r) => b.fail(r.job.id, r.token, "boom", { retryInMs: 60_000 })],
  ["its group's running job dies", (_c, b, r) => b.fail(r.job.id, r.token, "boom", { unrecoverable: true })],
  ["its group's running job is cancelled", (c, _b, r) => c.cancel(r.job.id)],
  ["its group's running job is handed back", (_c, b, r) => b.release(r.job.id, r.token)],
  ["its group's limit is raised", (c) => c.setGroupLimit("q", "k", 2)],
  ["its group's limit is removed", (c) => c.deleteGroupLimit("q", "k")],
];

describe.each([sqliteFileSpec, pgliteSpec()] as StoreSpec[])("a held job wakes an idle worker of the same process: $name", (spec) => {
  let h: StoreHarness | undefined;
  let stop: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    await spec.prepare?.();
  }, 120_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  afterEach(async () => {
    await stop?.();
    await h?.cleanup();
    h = undefined;
    stop = undefined;
  });

  it.each(TRIGGERS)("when %s", async (_what, trigger) => {
    h = await spec.create();
    const conveyor = new Conveyor({ store: h.store });
    await conveyor.init();
    const other = new Broker(conveyor); // another worker of this process, holding the group's slot
    await conveyor.setGroupLimit("q", "k", 1);
    const first = await conveyor.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
    const held = await conveyor.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
    const running = (await other.claim(["q"], "other"))!;
    expect(running.job.id).toBe(first.id);
    const { worker, started, release } = sleepyWorker(conveyor);
    stop = async () => {
      release();
      await worker.stop();
    };
    worker.start();
    await pause(200); // it looked, found only the held job, and went to sleep for POLL_MS
    expect(started.has(held.id)).toBe(false);
    await trigger(conveyor, other, { job: running.job, token: running.token });
    // The slot goes to a job of the group: the held one (a job handed back is waiting again, with
    // a higher priority, and gets the slot back itself).
    await until("a job of the group to start", () => started.has(held.id) || started.has(first.id));
    expect(started.size).toBe(1);
  });
});

describe.runIf(TEST_DATABASE_URL)("a held job wakes an idle worker of another process (PostgreSQL NOTIFY)", () => {
  let admin: Db;
  let schema: string;
  const stores: PostgresStore[] = [];
  let stop: (() => Promise<void>) | undefined;

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
  });
  afterAll(async () => {
    await admin.close();
  });
  afterEach(async () => {
    await stop?.();
    stop = undefined;
    for (const s of stores.splice(0)) await s.close();
    await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  });

  /** The worker's process (its own store, listening) and the other process (another store). */
  async function twoProcesses(clock?: ManualClock) {
    schema = testSchema("gwake");
    const mine = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 3 });
    const theirs = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 3 });
    stores.push(mine, theirs);
    const { logger, records } = memoryLogger("info");
    const workerSide = new Conveyor({ store: mine, logger });
    await workerSide.init();
    const otherSide = new Conveyor({ store: theirs, ...(clock ? { clock, config: { leaseMs: 1000, heartbeatMs: 100 } } : {}) });
    return { workerSide, otherSide, listening: () => records.some((r) => String(r.msg).includes("LISTEN")) };
  }

  async function scenario(trigger: Trigger, clock?: ManualClock) {
    const { workerSide, otherSide, listening } = await twoProcesses(clock);
    const other = new Broker(otherSide);
    await otherSide.setGroupLimit("q", "k", 1);
    const first = await otherSide.enqueue({ queue: "q", name: "x", concurrencyKey: "k", priority: 1 });
    const held = await otherSide.enqueue({ queue: "q", name: "x", concurrencyKey: "k" });
    const running = (await other.claim(["q"], "other"))!;
    expect(running.job.id).toBe(first.id);
    const { worker, started, release } = sleepyWorker(workerSide);
    stop = async () => {
      release();
      await worker.stop();
    };
    worker.start();
    await until("the worker to listen", listening);
    await pause(200);
    expect(started.has(held.id)).toBe(false);
    await trigger(otherSide, other, { job: running.job, token: running.token });
    return { first, held, started, otherSide };
  }

  it.each(TRIGGERS)("when %s", async (_what, trigger) => {
    const { first, held, started } = await scenario(trigger);
    // (As above: a job handed back gets its slot back itself.)
    await until("a job of the group to start", () => started.has(held.id) || started.has(first.id));
    expect(started.size).toBe(1);
  });

  it("when the running job's worker crashed and another process's reaper ends its lease", async () => {
    const clock = new ManualClock(Date.now());
    const { held, started, otherSide } = await scenario(async () => {}, clock);
    clock.advance(1001);
    expect(await new Maintenance(otherSide).reap()).toBe(1);
    await until("the held job to start", () => started.has(held.id));
  });

  it("a limit set again without being raised (which frees nothing) sends no wake-up: the held job waits for the poll", async () => {
    const { held, started } = await scenario((c) => c.setGroupLimit("q", "k", 1));
    await pause(500);
    expect(started.has(held.id)).toBe(false);
  });
});
