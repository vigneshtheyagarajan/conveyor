// The stale sweep against the worker it is taking jobs from, on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL): the worker's late heartbeat and completions race the sweep
// (TenantStore.sweepWorkers) from another "process", many rounds. Whatever the order:
// exactly one of the heartbeat and the sweep wins, no job is lost, and none is run twice.
//
// As in postgres-races.test.ts, each process is a PostgresStore with its own pool (its own server
// connections), every statement inside a transaction first waits a random 0-2 ms (widening the
// windows a missing lock would leave open), and the test fails unless the competing calls really
// overlapped in enough rounds. PGlite can't show any of this: it runs transactions one at a time.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore, WorkerRelease } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 100);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
const TIMEOUT = 5_000;
const JOBS = 3;

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}

describe.runIf(TEST_DATABASE_URL)(`the stale sweep racing its worker on a PostgreSQL server (${ROUNDS} rounds)`, () => {
  let admin: Db;
  let schema: string;
  const stores: PostgresStore[] = [];

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    schema = testSchema("stale");
    for (let i = 0; i < 3; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 4 })), schema }));
    await stores[0]!.migrate();
  }, 60_000);

  afterAll(async () => {
    for (const s of stores) await s.close();
    await admin?.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin?.close();
  });

  it("a heartbeat racing the sweep: exactly one wins, no job is lost, none is run twice", async () => {
    const [workerProc, sweeperProc, rescuerProc] = stores.map((s) => s.forTenant(DEFAULT_TENANT)) as [TenantStore, TenantStore, TenantStore];
    const tally = { heartbeatWon: 0, sweepWon: 0, overlapping: 0, lateAcksRefused: 0, rescued: 0, dead: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `r${round}`;
      const workerId = `w${round}`;
      await workerProc.registerWorker({ id: workerId, labels: [], queues: [queue] }, T);
      // Two jobs with attempts to spare, one with none: taken back, it goes dead instead.
      const jobs = [makeJob({ queue }), makeJob({ queue }), makeJob({ queue, maxAttempts: 1 })];
      for (const j of jobs) await workerProc.insertJob(j);
      const leases = new Map<string, string>();
      for (let i = 0; i < JOBS; i++) {
        const c = (await workerProc.claimNext({ queues: [queue], workerId, leaseToken: `${round}-${i}`, leaseExpiresAt: T + 30_000, now: T }))!;
        leases.set(c.job.id, c.job.leaseToken!);
      }
      // The worker is overdue now. It heartbeats and finishes its jobs, while another process sweeps.
      const now = T + TIMEOUT + 1;
      const doneByWorker = new Set<string>();
      const [work, sweep] = await Promise.all([
        timed(async () => {
          // The heartbeat is one statement, the sweep a transaction: start the heartbeat a little
          // later at random, so that either can commit first.
          await new Promise((r) => setTimeout(r, Math.random() * 6));
          const beat = await workerProc.heartbeatWorker(workerId, now);
          await Promise.all(
            [...leases].map(async ([id, token]) => {
              if (await workerProc.completeJob(id, token, { by: workerId }, now)) doneByWorker.add(id);
              else tally.lateAcksRefused++;
            }),
          );
          return beat;
        }),
        timed(async () => {
          const marked: string[] = [];
          const released: WorkerRelease[] = [];
          for (;;) {
            const res = await sweeperProc.sweepWorkers({ now, timeoutMs: TIMEOUT, limit: 100 });
            marked.push(...res.stale.map((w) => w.id));
            released.push(...res.released);
            if (res.stale.length === 0 && res.released.length === 0) return { marked, released };
          }
        }),
      ]);
      if (work.start < sweep.end && sweep.start < work.end) tally.overlapping++;
      const beat = work.value;
      const { marked, released } = sweep.value;
      // Exactly one of the heartbeat and the sweep won.
      const swept = marked.includes(workerId);
      expect(swept, `round ${round}: the heartbeat ${beat ? "counted" : "was refused"} and the sweep ${swept ? "marked" : "kept"} the worker`).toBe(beat === undefined);
      if (swept) tally.sweepWon++;
      else tally.heartbeatWon++;
      expect((await rescuerProc.getWorker(workerId))?.state).toBe(swept ? "stale" : "active");
      // A job the worker finished was not taken, and a job taken was not finished by it.
      const releasedIds = released.map((r) => r.job.id);
      expect(releasedIds.filter((id) => doneByWorker.has(id)), `round ${round}`).toEqual([]);
      expect(new Set(releasedIds).size).toBe(releasedIds.length);
      if (!swept) expect(releasedIds).toEqual([]);
      // Another worker runs whatever was taken back and is waiting.
      const doneByRescuer = new Set<string>();
      for (;;) {
        const c = await rescuerProc.claimNext({ queues: [queue], workerId: `rescuer${round}`, leaseToken: `rescue-${round}-${doneByRescuer.size}`, leaseExpiresAt: now + 30_000, now });
        if (!c) break;
        expect(doneByWorker.has(c.job.id), `round ${round}: ${c.job.id} was finished already`).toBe(false);
        expect(await rescuerProc.completeJob(c.job.id, c.job.leaseToken!, { by: "rescuer" }, now)).toBeDefined();
        doneByRescuer.add(c.job.id);
        tally.rescued++;
      }
      // Every job ended exactly once: completed by one of them, or (out of attempts) dead.
      for (const j of jobs) {
        const final = (await rescuerProc.getJob(j.id))!;
        const by = [doneByWorker.has(j.id) && "worker", doneByRescuer.has(j.id) && "rescuer"].filter(Boolean);
        if (final.state === "dead") {
          tally.dead++;
          expect(by, `round ${round}: ${j.id} is dead and was also run`).toEqual([]);
          expect(releasedIds).toContain(j.id);
          expect(j.maxAttempts).toBe(1);
        } else {
          expect(final.state, `round ${round}: ${j.id}`).toBe("completed");
          expect(by, `round ${round}: ${j.id} ran ${by.length} times`).toHaveLength(1);
          expect(final.result).toEqual({ by: by[0] === "worker" ? workerId : "rescuer" });
          expect(final.attempts).toBe(by[0] === "worker" ? 1 : 2);
        }
      }
    }
    console.log(`stale sweep race: ${JSON.stringify(tally)}`);
    expect(tally.overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    // Both outcomes must have happened, or the race wasn't exercised from both sides.
    expect(tally.heartbeatWon).toBeGreaterThan(0);
    expect(tally.sweepWon).toBeGreaterThan(0);
  }, 300_000);
});
