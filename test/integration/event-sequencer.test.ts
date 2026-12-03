// The sequencer loop (src/events/sequencer.ts) and the event log's maintenance pass
// (Maintenance.eventLog): on SQLite (where positions are given on insert and the loop does
// nothing), on PGlite, and on a real server for nudges from another process (NOTIFY).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { EventSequencer } from "../../src/events/sequencer.js";
import { connectPostgresStore, type PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { memoryLogger } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { pgliteSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

async function until(check: () => Promise<boolean>, ms = 5000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 5));
  }
}

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`the event log in the background: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let clock: ManualClock;
    let logs: ReturnType<typeof memoryLogger>;
    let conveyor: Conveyor;
    const config = { eventRetentionMs: 60_000, eventMaxRows: 0, eventBacklogWarnMs: 30_000 };

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      clock = new ManualClock(T);
      logs = memoryLogger();
      conveyor = new Conveyor({ store, clock, config, logger: logs.logger });
      await conveyor.init();
    });
    afterEach(async () => {
      await h.cleanup();
    });

    describe("EventSequencer", () => {
      if (spec.backend === "sqlite") {
        it("does nothing on SQLite: positions are given on insert", async () => {
          const sequencer = new EventSequencer(conveyor, { pollMs: 5 });
          sequencer.start();
          expect(sequencer.active).toBe(false);
          await conveyor.enqueue({ queue: "q", name: "x" });
          expect((await store.listEvents()).map((e) => e.position)).toEqual([1]);
          await sequencer.stop();
          expect(sequencer.rounds).toBe(0);
        });
        return;
      }

      it("gives positions as soon as this process commits events (its EventBus nudges it), without waiting for its poll", async () => {
        const sequencer = new EventSequencer(conveyor, { pollMs: 60_000 });
        sequencer.start();
        try {
          await until(async () => sequencer.rounds > 0); // the first round, at start
          const job = await conveyor.enqueue({ queue: "q", name: "x" });
          await until(async () => (await store.listEvents()).length === 1, 2000);
          expect((await store.listEvents())[0]).toMatchObject({ position: 1, jobId: job.id });
        } finally {
          await sequencer.stop();
        }
      });

      it("runs at most one round every minIntervalMs however often it is nudged", async () => {
        const sequencer = new EventSequencer(conveyor, { pollMs: 60_000, minIntervalMs: 50 });
        sequencer.start();
        try {
          const started = Date.now();
          for (let i = 0; i < 100; i++) await conveyor.enqueue({ queue: "q", name: "x" }); // 100 nudges
          await until(async () => (await store.listEvents()).length === 100, 3000);
          const elapsed = Date.now() - started;
          expect(sequencer.rounds).toBeLessThanOrEqual(Math.ceil(elapsed / 50) + 2);
          expect(sequencer.sequenced).toBe(100);
        } finally {
          await sequencer.stop();
        }
      });

      it("retries a nudged round that found nothing once, minIntervalMs later, not at its next poll (another process may have held the lock)", async () => {
        const sequencer = new EventSequencer(conveyor, { pollMs: 60_000, minIntervalMs: 20 });
        sequencer.start();
        try {
          await until(async () => sequencer.rounds > 0);
          await new Promise((r) => setTimeout(r, 50)); // past the start's own retry
          // The next round finds the lock held (as if another process's round were running).
          const spy = vi.spyOn(store, "sequenceEvents").mockResolvedValueOnce(0);
          await conveyor.enqueue({ queue: "q", name: "x" });
          await until(async () => (await store.listEvents()).length === 1, 2000);
          expect(spy.mock.calls.length).toBeGreaterThanOrEqual(2);
          spy.mockRestore();
        } finally {
          await sequencer.stop();
        }
      });

      it("finds events written elsewhere (no nudge) by polling, and goes on at once while rounds come back full", async () => {
        const sequencer = new EventSequencer(conveyor, { pollMs: 20, batchSize: 2, minIntervalMs: 1000 });
        sequencer.start();
        try {
          // Straight through the store: nothing is published, so only the poll finds them.
          for (let i = 0; i < 5; i++) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob());
          await until(async () => (await store.listEvents()).length === 5);
          expect((await store.listEvents()).map((e) => e.position)).toEqual([1, 2, 3, 4, 5]);
          expect(sequencer.sequenced).toBe(5);
        } finally {
          await sequencer.stop();
        }
      });

      it("logs a failed round and goes on; stop() waits for the round in progress, then nothing more runs", async () => {
        const sequencer = new EventSequencer(conveyor, { pollMs: 10 });
        const spy = vi.spyOn(store, "sequenceEvents").mockRejectedValueOnce(new Error("connection lost"));
        sequencer.start();
        await until(async () => sequencer.rounds >= 2);
        expect(logs.records.filter((r) => r.msg === "sequencing events failed")).toHaveLength(1);
        await sequencer.stop();
        expect(sequencer.active).toBe(false);
        const rounds = sequencer.rounds;
        await store.forTenant(DEFAULT_TENANT).insertJob(makeJob());
        await new Promise((r) => setTimeout(r, 50));
        expect(sequencer.rounds).toBe(rounds);
        expect(await store.listEvents()).toEqual([]);
        spy.mockRestore();
        await sequencer.stop(); // a second stop is fine
      });
    });

    describe("Maintenance.eventLog", () => {
      const maintenance = () => new Maintenance(conveyor, { batchSize: 2 });
      const sequenced = async () => {
        await store.sequenceEvents(1000);
        return (await store.listEvents()).map((e) => e.position);
      };

      it("prunes processed events older than eventRetentionMs, in batches, and keeps the rest", async () => {
        for (let i = 0; i < 5; i++) await conveyor.enqueue({ queue: "q", name: "x" });
        await store.registerConsumer("c", "start", T);
        await store.sequenceEvents(1000);
        await store.consumeEvents("c", 4, () => {}, T);
        clock.advance(60_001);
        await conveyor.enqueue({ queue: "q", name: "young" });
        const check = await maintenance().eventLog();
        // Batches of 2: 1-2, 3-4, then nothing more: 5 is unprocessed, 6 is young.
        expect(check).toMatchObject({ expired: 4, trimmed: 0 });
        expect(await sequenced()).toEqual([5, 6]);
        expect(logs.records.find((r) => r.msg === "pruned the event log")).toMatchObject({ expired: 4, trimmed: 0 });
      });

      it("warns when a consumer's oldest unprocessed event is older than eventBacklogWarnMs (only workers running: nothing consumes)", async () => {
        await store.registerConsumer("webhooks", "end", T);
        await conveyor.enqueue({ queue: "q", name: "x" });
        await store.sequenceEvents(1000);
        expect((await maintenance().eventLog()).warnings).toEqual([]);
        clock.advance(30_001);
        const check = await maintenance().eventLog();
        expect(check.warnings).toEqual(["consumer-behind"]);
        expect(logs.records.find((r) => r.level === "warn")).toMatchObject({ consumer: "webhooks", backlog: 1, oldestMs: 30_001 });
        // Not deleted, however old: it hasn't been processed.
        clock.advance(10 * 60_000);
        await maintenance().eventLog();
        expect(await sequenced()).toEqual([1]);
      });

      it("over the row cap: trims processed events, and warns about the unprocessed ones it keeps", async () => {
        const capped = new Conveyor({ store, clock, config: { ...config, eventMaxRows: 2 }, logger: logs.logger });
        await store.registerConsumer("c", "start", T);
        for (let i = 0; i < 5; i++) await capped.enqueue({ queue: "q", name: "x" });
        await store.sequenceEvents(1000);
        await store.consumeEvents("c", 1, () => {}, T);
        const check = await new Maintenance(capped).eventLog();
        expect(check).toMatchObject({ expired: 0, trimmed: 1, warnings: ["over-cap"], stats: { rows: 4 } });
        expect(logs.records.find((r) => r.level === "warn")).toMatchObject({ rows: 4, maxRows: 2 });
      });

      it("eventRetentionMs 0: no window (events are kept however old); the cap still applies", async () => {
        const keep = new Conveyor({ store, clock, config: { ...config, eventRetentionMs: 0 }, logger: logs.logger });
        for (let i = 0; i < 3; i++) await keep.enqueue({ queue: "q", name: "x" });
        clock.advance(365 * 24 * 3600_000);
        expect(await new Maintenance(keep).eventLog()).toMatchObject({ expired: 0, trimmed: 0 });
        expect(await sequenced()).toEqual([1, 2, 3]);
      });

      if (spec.backend === "postgres") {
        it("warns when events have waited eventBacklogWarnMs for their positions (no sequencer running)", async () => {
          await conveyor.enqueue({ queue: "q", name: "x" });
          clock.advance(30_001);
          const check = await maintenance().eventLog();
          expect(check.warnings).toEqual(["unsequenced"]);
          expect(logs.records.find((r) => r.level === "warn")).toMatchObject({ unsequenced: 1, oldestMs: 30_001 });
        });
      }

      it("runs every eventLogIntervalMs once maintenance is started", async () => {
        const m = new Maintenance(conveyor, { eventLogIntervalMs: 10, reaperIntervalMs: 60_000, promoteIntervalMs: 60_000, reconcileIntervalMs: 60_000 });
        const spy = vi.spyOn(m, "eventLog");
        m.start();
        await until(async () => spy.mock.calls.length >= 2);
        await m.stop();
      });
    });
  });
}

describe.runIf(TEST_DATABASE_URL)("EventSequencer on a PostgreSQL server", () => {
  const open: PostgresStore[] = [];
  let schema: string;
  beforeEach(() => {
    schema = testSchema("seq");
  });
  afterEach(async () => {
    for (const s of open.splice(0)) await s.close();
    const admin = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 1 });
    await admin.db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin.close();
  });
  const connect = async (listen = true) => {
    const s = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 2, listen });
    open.push(s);
    return s;
  };

  it("is nudged by another process's commit (NOTIFY), without waiting for its poll", async () => {
    const mine = await connect();
    const theirs = await connect();
    await mine.migrate();
    const sequencer = new EventSequencer(new Conveyor({ store: mine }), { pollMs: 60_000 });
    sequencer.start();
    try {
      await until(async () => sequencer.rounds > 0);
      await new Promise((r) => setTimeout(r, 200)); // listening
      const started = Date.now();
      await theirs.forTenant(DEFAULT_TENANT).insertJob(makeJob()); // another process: nothing on this one's EventBus
      await until(async () => (await mine.listEvents()).length === 1, 3000);
      expect(Date.now() - started).toBeLessThan(3000);
      expect(sequencer.sequenced).toBe(1);
    } finally {
      await sequencer.stop();
    }
  });

  it("a process that runs a sequencer doesn't NOTIFY for its own events (it nudges itself); one without does", async () => {
    const listener = await connect();
    const writer = await connect();
    await listener.migrate();
    let nudges = 0;
    const watch = (await listener.watchEvents({ onEvents: () => nudges++ }))!;
    try {
      await new Promise((r) => setTimeout(r, 200)); // listening
      const conveyor = new Conveyor({ store: writer });
      const sequencer = new EventSequencer(conveyor, { pollMs: 60_000 });
      sequencer.start();
      await conveyor.enqueue({ queue: "q", name: "x" });
      await until(async () => (await writer.listEvents()).length === 1);
      await new Promise((r) => setTimeout(r, 200));
      expect(nudges).toBe(0);
      await sequencer.stop();
      await writer.forTenant(DEFAULT_TENANT).insertJob(makeJob()); // no sequencer here any more: it tells the others
      await until(async () => nudges > 0, 3000);
      expect(nudges).toBe(1);
    } finally {
      await watch.close();
    }
  });

  it("with LISTEN off, is not nudged from elsewhere: it polls", async () => {
    const mine = await connect(false);
    const theirs = await connect();
    await mine.migrate();
    const sequencer = new EventSequencer(new Conveyor({ store: mine }), { pollMs: 30 });
    sequencer.start();
    try {
      await theirs.forTenant(DEFAULT_TENANT).insertJob(makeJob());
      await until(async () => (await mine.listEvents()).length === 1, 3000);
    } finally {
      await sequencer.stop();
    }
  });
});
