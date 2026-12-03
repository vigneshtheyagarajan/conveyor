// The event log under concurrency, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL):
// producers on several connections (holding their transactions open, some rolling back),
// several sequencers (one killed mid-round), several consumers and pruners, 50 rounds each
// (CONVEYOR_RACE_ROUNDS). What must hold: every consumer sees every committed event exactly once,
// in strictly increasing positions, with each job's events in the order of its job_events
// history; nothing waits for a transaction that rolled back; a killed round leaves no gap and no
// duplicate; retention never deletes an event a consumer has not processed.
//
// Each "process" is a PostgresStore with its own pool (its own server connections).
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import type { StoredEvent } from "../../src/storage/store.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";
import { makeJob, T } from "./store-contract.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Wrap = (db: Db) => Db;
const plain: Wrap = (db) => db;

/** Every statement in a transaction first waits a random 0-2 ms (widens every window). */
const jittered: Wrap = (db) => {
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await sleep(Math.random() * 2), tx.query(sql, params)),
    exec: async (sql) => (await sleep(Math.random() * 2), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
};

/**
 * After the store's work, the transaction sleeps up to `maxMs` on the server (pg_sleep) before it
 * commits: its rows, with their ids, stay invisible while later transactions commit.
 */
const holding =
  (maxMs: number): Wrap =>
  (db) => ({
    ...db,
    transaction: (fn) =>
      db.transaction(async (tx) => {
        const result = await fn(tx);
        await tx.query("SELECT pg_sleep($1)", [(Math.random() * maxMs) / 1000]);
        return result;
      }),
  });

/** History types of job_events for each event type the scenarios produce. */
const HISTORY: Record<string, string> = {
  "job.enqueued": "enqueued",
  "job.claimed": "claimed",
  "job.released": "released",
  "job.completed": "completed",
  "job.cancelled": "cancelled",
};

describe.runIf(TEST_DATABASE_URL)(`the event log under concurrency on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** A new schema, migrated, and a store on it for setting up and checking. */
  async function fresh(tag: string): Promise<{ schema: string; setup: PostgresStore }> {
    const schema = testSchema(tag);
    schemas.push(schema);
    const [setup] = await storesOn(schema, 1, plain);
    await setup!.migrate();
    return { schema, setup: setup! };
  }

  async function storesOn(schema: string, count: number, wrap: Wrap): Promise<PostgresStore[]> {
    const out: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      out.push(new PostgresStore({ db: wrap(db), schema, listen: false }));
    }
    open.push(...out);
    return out;
  }

  /**
   * Background loops that run until stop(); each swallows nothing: stop() rethrows a loop's error.
   * Every loop set is also halted after its test (halt(), in afterEach), so a failed test doesn't
   * leave loops running against stores that are being closed.
   */
  const loopSets: { halt(): Promise<void> }[] = [];
  function loops() {
    let running = true;
    const all: Promise<void>[] = [];
    const set = {
      add(step: () => Promise<boolean>) {
        // `step` returns whether it did something; if not, wait a little before the next.
        all.push(
          (async () => {
            while (running) if (!(await step())) await sleep(1);
          })(),
        );
      },
      async stop() {
        running = false;
        await Promise.all(all);
      },
      async halt() {
        running = false;
        await Promise.allSettled(all);
      },
    };
    loopSets.push(set);
    return set;
  }

  /** Wait (up to `ms`) for `check`: for what the loops do in JavaScript after their commit. */
  async function until(check: () => boolean, ms = 3000): Promise<void> {
    const deadline = Date.now() + ms;
    while (!check() && Date.now() < deadline) await sleep(2);
  }

  /** Wait until every event is sequenced and every consumer's cursor is at the last position. */
  async function caughtUp(store: PostgresStore, ms = 10_000): Promise<void> {
    const deadline = Date.now() + ms;
    for (;;) {
      const s = await store.eventLogStats();
      if (s.unsequenced === 0 && s.consumers.every((c) => c.position === s.lastPosition)) return;
      if (Date.now() > deadline) throw new Error(`not caught up: ${JSON.stringify(s)}`);
      await sleep(5);
    }
  }

  /** Consumer batches (as committed) for `name`: each batch exactly once, and they tile 1..n. */
  function expectEachOnceInOrder(batches: StoredEvent[][], all: StoredEvent[]): void {
    for (const b of batches) {
      const p = b.map((e) => e.position!);
      expect(p).toEqual(p.toSorted((x, y) => x - y));
      expect(p.every((x, i) => i === 0 || x === p[i - 1]! + 1)).toBe(true);
    }
    const seen = batches.toSorted((a, b) => a[0]!.position! - b[0]!.position!).flat();
    expect(seen.map((e) => e.position)).toEqual(all.map((e) => e.position));
    expect(seen.map((e) => e.uid)).toEqual(all.map((e) => e.uid));
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterEach(async () => {
    for (const set of loopSets.splice(0)) await set.halt();
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[event races] ${report.join(" | ")}`);
  });

  it("producers holding their transactions open, three sequencers, two consumers of two processes each: every event once, in order, each job's as in its history", async () => {
    const { schema, setup } = await fresh("evlog");
    const producers = await storesOn(schema, 3, (db) => holding(15)(jittered(db)));
    const sequencers = await storesOn(schema, 3, jittered);
    const consumerStores = await storesOn(schema, 4, jittered);
    const names = ["webhooks", "metrics"];
    for (const n of names) await setup.registerConsumer(n, "start", T);
    const batches: Record<string, StoredEvent[][]> = { webhooks: [], metrics: [] };
    let busy = 0;
    const bg = loops();
    for (const s of sequencers) bg.add(async () => (await s.sequenceEvents(7)) > 0);
    consumerStores.forEach((s, i) => {
      const name = names[i % 2]!;
      bg.add(async () => {
        const r = await s.consumeEvents(name, 5, () => {}, T);
        if (r.status === "busy") busy++;
        if (r.status !== "consumed" || r.events.length === 0) return false;
        batches[name]!.push(r.events);
        return true;
      });
    });
    const jobIds: string[] = [];
    for (let round = 0; round < ROUNDS; round++) {
      // Each producer enqueues a job, claims one (maybe another producer's), and completes or
      // releases it: a job's events come from several connections' transactions.
      await Promise.all(
        producers.map(async (p, i) => {
          const job = makeJob({ queue: `r${round}` });
          jobIds.push(job.id);
          await p.forTenant(DEFAULT_TENANT).insertJobs([job], [{ jobId: job.id, type: "enqueued", data: null, at: T }]);
          const claimed = await p.forTenant(DEFAULT_TENANT).claimNext({ queues: [`r${round}`], workerId: `w${i}`, leaseToken: `${round}-${i}`, leaseExpiresAt: T + 1000, now: T });
          if (!claimed) return;
          if (Math.random() < 0.5) await p.forTenant(DEFAULT_TENANT).releaseLease(claimed.job.id, `${round}-${i}`, T);
          else await p.forTenant(DEFAULT_TENANT).completeJob(claimed.job.id, `${round}-${i}`, null, T);
        }),
      );
      // Finish the round's jobs (released ones run again).
      for (let k = 0; ; k++) {
        const c = await setup.forTenant(DEFAULT_TENANT).claimNext({ queues: [`r${round}`], workerId: "drain", leaseToken: `d${round}-${k}`, leaseExpiresAt: T + 1000, now: T });
        if (!c) break;
        await setup.forTenant(DEFAULT_TENANT).completeJob(c.job.id, `d${round}-${k}`, null, T);
      }
      await caughtUp(setup);
    }
    await bg.stop();
    const all = await setup.listEvents();
    expect(all.map((e) => e.position)).toEqual(Array.from({ length: all.length }, (_, i) => i + 1));
    for (const n of names) expectEachOnceInOrder(batches[n]!, all);
    // Each job's events, in log order, are its history, in history order.
    for (const id of jobIds) {
      const logged = all.filter((e) => e.jobId === id).map((e) => HISTORY[e.type]);
      const history = (await setup.forTenant(DEFAULT_TENANT).listJobEvents(id)).map((e) => e.type);
      expect({ id, logged }).toEqual({ id, logged: history });
      expect(logged.at(-1)).toBe("completed");
    }
    report.push(`${all.length} events, ${batches.webhooks!.length + batches.metrics!.length} batches, ${busy} busy`);
  }, 180_000);

  // The case a (transaction id, id) ordering gets wrong: cancelFlow takes its transaction id
  // first, then waits for a job that a claim (with a later transaction id) locked, and commits
  // its cancellation of that job after the claim. The log must still show the claim first.
  it("cancelFlow racing a claim of one of its jobs: the job's events are in the order they happened, whatever order the transactions began in", async () => {
    const { schema, setup } = await fresh("evflow");
    let cancelStarted!: () => void;
    let cancelGate!: Promise<void>;
    let openCancel!: () => void;
    let claimDone!: () => void;
    let claimGate!: Promise<void>;
    let openClaim!: () => void;
    const xids: { cancel?: bigint; claim?: bigint } = {};
    const canceller = (await storesOn(schema, 1, (db) => ({
      ...db,
      transaction: (fn) =>
        db.transaction(async (tx) => {
          xids.cancel = BigInt((await tx.query<{ x: string }>("SELECT pg_current_xact_id()::text AS x")).rows[0]!.x);
          cancelStarted();
          await cancelGate;
          return fn(tx);
        }),
    })))[0]!;
    const claimer = (await storesOn(schema, 1, (db) => ({
      ...db,
      transaction: (fn) =>
        db.transaction(async (tx) => {
          const result = await fn(tx);
          xids.claim = BigInt((await tx.query<{ x: string }>("SELECT pg_current_xact_id()::text AS x")).rows[0]!.x);
          claimDone();
          await claimGate;
          return result;
        }),
    })))[0]!;
    let lowerXidCancelled = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const flowId = `flow-${round}`;
      const a = makeJob({ flowId, flowKey: "a", queue: `a${round}` });
      const x = makeJob({ flowId, flowKey: "x", queue: `x${round}` });
      await setup.forTenant(DEFAULT_TENANT).insertFlow({ id: flowId, jobs: [a, x], dependencies: [], events: [a, x].map((j) => ({ jobId: j.id, type: "enqueued", data: null, at: T })) });
      const started = new Promise<void>((r) => (cancelStarted = r));
      cancelGate = new Promise<void>((r) => (openCancel = r));
      const claimed = new Promise<void>((r) => (claimDone = r));
      claimGate = new Promise<void>((r) => (openClaim = r));
      // 1. cancelFlow begins and takes a transaction id; 2. the claim locks x and waits to commit.
      const cancel = canceller.forTenant(DEFAULT_TENANT).cancelFlow(flowId, T + 1);
      await started;
      const claim = claimer.forTenant(DEFAULT_TENANT).claimNext({ queues: [`x${round}`], workerId: "w", leaseToken: `t${round}`, leaseExpiresAt: T + 1000, now: T });
      await claimed;
      // 3. cancelFlow locks a, then waits for x.
      openCancel();
      const deadline = Date.now() + 5000;
      while (
        Number(
          (await admin.query<{ n: number }>("SELECT count(*) AS n FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'", [schema])).rows[0]!.n,
        ) === 0
      ) {
        if (Date.now() > deadline) throw new Error("cancelFlow never waited for the claim");
        await sleep(1);
      }
      // 4. The claim commits first; then cancelFlow cancels x, and commits.
      openClaim();
      expect((await claim)!.job.id).toBe(x.id);
      const cancelled = await cancel;
      expect(cancelled!.jobs.map((t) => [t.job.id, t.from])).toEqual([
        [a.id, "waiting"],
        [x.id, "active"],
      ]);
      if (xids.cancel! < xids.claim!) lowerXidCancelled++;
      while ((await setup.sequenceEvents(100)) > 0);
      const logged = (await setup.listEvents()).filter((e) => e.jobId === x.id);
      expect({ round, logged: logged.map((e) => e.type) }).toEqual({ round, logged: ["job.enqueued", "job.claimed", "job.cancelled"] });
      expect((await setup.forTenant(DEFAULT_TENANT).listJobEvents(x.id)).map((e) => e.type)).toEqual(["enqueued", "claimed", "cancelled"]);
    }
    // The scenario really happened: the cancellation had the lower transaction id every time.
    expect(lowerXidCancelled).toBe(ROUNDS);
    report.push(`cancelFlow with the lower transaction id committed after the claim ${lowerXidCancelled}/${ROUNDS}`);
  }, 180_000);

  it("transactions that roll back after writing events never stall a reader", async () => {
    const { schema, setup } = await fresh("evroll");
    let rolledBack = 0;
    const producers = await storesOn(schema, 3, (db) => ({
      ...db,
      transaction: (fn) =>
        db.transaction(async (tx) => {
          const result = await fn(tx);
          await tx.query("SELECT pg_sleep($1)", [Math.random() * 0.005]);
          if (Math.random() < 0.5) {
            rolledBack++;
            throw new Error("rolled back on purpose");
          }
          return result;
        }),
    }));
    const [sequencer, consumer] = await storesOn(schema, 2, jittered);
    await setup.registerConsumer("c", "start", T);
    const committed: string[] = [];
    const consumed: StoredEvent[] = [];
    const bg = loops();
    bg.add(async () => (await sequencer!.sequenceEvents(5)) > 0);
    bg.add(async () => {
      const r = await consumer!.consumeEvents("c", 4, () => {}, T);
      if (r.status !== "consumed" || r.events.length === 0) return false;
      consumed.push(...r.events);
      return true;
    });
    for (let round = 0; round < ROUNDS; round++) {
      await Promise.all(
        producers.flatMap((p) =>
          [0, 1, 2].map(async () => {
            const job = makeJob();
            try {
              await p.forTenant(DEFAULT_TENANT).insertJob(job);
              committed.push(job.id);
            } catch (err) {
              expect((err as Error).message).toBe("rolled back on purpose");
            }
          }),
        ),
      );
      // Caught up on everything committed, promptly, whatever rolled back in between. (The cursor
      // first, in the database; then the consumer loop's handling of its last batch, after commit.)
      await caughtUp(setup, 3000);
      await until(() => consumed.length >= committed.length);
      expect({ round, consumed: consumed.length }).toEqual({ round, consumed: committed.length });
    }
    await bg.stop();
    expect(consumed.map((e) => e.position)).toEqual(Array.from({ length: committed.length }, (_, i) => i + 1));
    expect(consumed.map((e) => e.jobId).toSorted()).toEqual(committed.toSorted());
    // Ids drawn by the rolled-back transactions are gaps in the ids, never in the positions.
    const ids = consumed.map((e) => e.id);
    expect(Math.max(...ids)).toBeGreaterThan(ids.length);
    expect(rolledBack).toBeGreaterThan(0);
    report.push(`${committed.length} committed, ${rolledBack} rolled back`);
  }, 180_000);

  it("a sequencer killed mid-round (its connection terminated after numbering, before commit) leaves no gap and no duplicate", async () => {
    const { schema, setup } = await fresh("evkill");
    let killedAfterNumbering = 0;
    const victim = (await storesOn(schema, 1, (db) => ({
      ...db,
      transaction: (fn) =>
        db.transaction(async (tx) => {
          const result = await fn(tx);
          // Numbered (the UPDATE ran) and not committed: kill the connection now.
          if (typeof result === "number" && result > 0) {
            const pid = (await tx.query<{ pid: number }>("SELECT pg_backend_pid() AS pid")).rows[0]!.pid;
            await admin.query("SELECT pg_terminate_backend($1)", [pid]);
            killedAfterNumbering++;
          }
          return result;
        }),
    })))[0]!;
    const [producer, healthy] = await storesOn(schema, 2, jittered);
    for (let round = 0; round < ROUNDS; round++) {
      for (let i = 0; i < 5; i++) await producer!.forTenant(DEFAULT_TENANT).insertJob(makeJob());
      const results = await Promise.allSettled([victim.sequenceEvents(3), healthy!.sequenceEvents(3)]);
      // The victim's round failed at its commit, if it got the lock and numbered anything.
      if (results[0].status === "fulfilled") expect(results[0].value).toBe(0);
      while ((await healthy!.sequenceEvents(2)) > 0);
      const check = (
        await admin.query<{ n: number; numbered: number; distinct: number; min: number | null; max: number | null; last: number }>(
          `SELECT count(*) AS n, count(position) AS numbered, count(DISTINCT position) AS distinct, min(position) AS min, max(position) AS max,
                  (SELECT last_position FROM "${schema}".event_sequence) AS last
             FROM "${schema}".events`,
        )
      ).rows[0]!;
      const n = Number(check.n);
      expect({ round, numbered: Number(check.numbered), distinct: Number(check.distinct), min: Number(check.min), max: Number(check.max), last: Number(check.last) }).toEqual({
        round,
        numbered: n,
        distinct: n,
        min: 1,
        max: n,
        last: n,
      });
    }
    expect(killedAfterNumbering).toBeGreaterThanOrEqual(Math.ceil(ROUNDS / 5));
    report.push(`sequencer killed after numbering in ${killedAfterNumbering}/${ROUNDS} rounds`);
  }, 180_000);

  it("retention racing consumers never deletes an event they have not processed", async () => {
    const { schema, setup } = await fresh("evprune");
    const producers = await storesOn(schema, 2, jittered);
    const [sequencer, pruneA, pruneB, c1, c2] = await storesOn(schema, 5, jittered);
    await setup.registerConsumer("c", "start", T);
    await setup.registerConsumer("slow", "start", T);
    const consumed: StoredEvent[][] = [];
    const slow: StoredEvent[] = [];
    let pruned = 0;
    const bg = loops();
    bg.add(async () => (await sequencer!.sequenceEvents(4)) > 0);
    // Everything is old enough for the window, and the cap is tiny: only the cursors protect events.
    for (const p of [pruneA!, pruneB!]) {
      bg.add(async () => {
        const r = await p.pruneEvents(T + 10 ** 12, 3, Math.random() < 0.5 ? 0 : 1);
        pruned += r.expired + r.trimmed;
        return r.expired + r.trimmed > 0;
      });
    }
    for (const c of [c1!, c2!]) {
      bg.add(async () => {
        const r = await c.consumeEvents("c", 3, () => {}, T);
        if (r.status !== "consumed" || r.events.length === 0) return false;
        consumed.push(r.events);
        return true;
      });
    }
    // A second consumer that lags behind, taking one event at a time.
    bg.add(async () => {
      await sleep(Math.random() * 3);
      const r = await setup.consumeEvents("slow", 1, () => {}, T);
      if (r.status !== "consumed" || r.events.length === 0) return false;
      slow.push(...r.events);
      return true;
    });
    let produced = 0;
    for (let round = 0; round < ROUNDS; round++) {
      await Promise.all(producers.map(async (p) => {
        for (let i = 0; i < 3; i++) {
          await p.forTenant(DEFAULT_TENANT).insertJob(makeJob());
          produced++;
        }
      }));
      await caughtUp(setup);
    }
    await bg.stop();
    const seen = consumed.toSorted((a, b) => a[0]!.position! - b[0]!.position!).flat();
    expect(seen.map((e) => e.position)).toEqual(Array.from({ length: produced }, (_, i) => i + 1));
    expect(slow.map((e) => e.position)).toEqual(Array.from({ length: produced }, (_, i) => i + 1));
    expect(pruned).toBeGreaterThan(0);
    report.push(`${produced} events consumed by both, ${pruned} pruned meanwhile`);
  }, 180_000);
});
