// Claims racing a drain, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL), many rounds.
// A worker claims and finishes jobs on several connections at once while another process drains
// it, and a third keeps running the worker sweep. The drain has no deadline, so nothing may ever
// be handed over: a worker found without running jobs must really have none (a claim locks its
// worker's row, so a drain can't commit between a claim's check and its commit). Whatever the
// order: no claim starting after the drain succeeds, every job the worker claimed is finished by
// it, the worker leaves, and every job is run exactly once.
//
// As in postgres-races.test.ts, each process is a PostgresStore with its own pool, every
// statement inside a transaction first waits a random 0-2 ms, and the test fails unless claims
// and the drain really overlapped in enough rounds. PGlite can't show this: one connection.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 100);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
const JOBS = 8;
const LOOPS = 3;

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

const pause = (maxMs: number) => new Promise((r) => setTimeout(r, Math.random() * maxMs));

describe.runIf(TEST_DATABASE_URL)(`claims racing a drain on a PostgreSQL server (${ROUNDS} rounds)`, () => {
  let admin: Db;
  let schema: string;
  const stores: PostgresStore[] = [];

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    schema = testSchema("drain");
    for (let i = 0; i < 3; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: LOOPS + 2 })), schema }));
    await stores[0]!.migrate();
  }, 60_000);

  afterAll(async () => {
    for (const s of stores) await s.close();
    await admin?.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin?.close();
  });

  it("no job lost or run twice, nothing handed over, and no claim after the drain", async () => {
    const [workerProc, drainerProc, sweeperProc] = stores.map((s) => s.forTenant(DEFAULT_TENANT)) as [TenantStore, TenantStore, TenantStore];
    const tally = { overlapping: 0, claimedBeforeDrain: 0, refusedAfterDrain: 0, rescued: 0, sweeps: 0 };
    const now = T + 1;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `d${round}`;
      const workerId = `w${round}`;
      await workerProc.registerWorker({ id: workerId, labels: [], queues: [queue] }, T);
      const jobs = Array.from({ length: JOBS }, () => makeJob({ queue }));
      await workerProc.insertJobs(jobs, []);

      const runs = new Map<string, string[]>();
      const ran = (id: string, by: string) => runs.set(id, [...(runs.get(id) ?? []), by]);
      const claims: { start: number; end: number; id: string | null }[] = [];
      const refusedCompletions: string[] = [];
      let drain: { start: number; end: number } | undefined;
      let working = LOOPS;

      const loop = async (k: number) => {
        for (let n = 0; ; n++) {
          const start = performance.now();
          const c = await workerProc.claimNext({ queues: [queue], workerId, leaseToken: `${round}-${k}-${n}`, leaseExpiresAt: now + 60_000, now });
          claims.push({ start, end: performance.now(), id: c?.job.id ?? null });
          if (!c) break;
          await pause(2);
          if (await workerProc.completeJob(c.job.id, c.job.leaseToken!, { by: workerId }, now)) ran(c.job.id, workerId);
          else refusedCompletions.push(c.job.id);
        }
        working--;
      };
      const drainer = async () => {
        // A claim takes a few ms (its statements wait too); the drain, one statement, comes while
        // some have finished, some are under way and some have yet to start.
        await new Promise((r) => setTimeout(r, 5 + Math.random() * 20));
        const start = performance.now();
        expect((await drainerProc.drainWorker(workerId, now, { deadline: null }))?.worker).toMatchObject({ state: "draining" });
        drain = { start, end: performance.now() };
      };
      const handedOver: string[] = [];
      const sweeper = async () => {
        while (working > 0) {
          const res = await sweeperProc.sweepWorkers({ now, timeoutMs: 600_000, limit: 100 });
          handedOver.push(...res.released.map((r) => r.job.id));
          tally.sweeps++;
          await pause(1);
        }
      };
      await Promise.all([...Array.from({ length: LOOPS }, (_, k) => loop(k)), drainer(), sweeper()]);

      // Nothing was handed over, and every job the worker claimed it finished itself.
      expect(handedOver, `round ${round}: handed over`).toEqual([]);
      expect(refusedCompletions, `round ${round}: completions refused`).toEqual([]);
      // No claim that started after the drain had returned got a job.
      const late = claims.filter((c) => c.start > drain!.end);
      expect(late.filter((c) => c.id !== null), `round ${round}: claimed after the drain`).toEqual([]);
      tally.refusedAfterDrain += late.length;
      tally.claimedBeforeDrain += claims.filter((c) => c.id !== null).length;
      if (claims.some((c) => c.start < drain!.end && c.end > drain!.start)) tally.overlapping++;

      // The worker runs nothing now and, once it has heard of the drain (a heartbeat since), the
      // sweep finds it has left, and hands nothing over.
      expect(await workerProc.heartbeatWorker(workerId, now + 1)).toMatchObject({ state: "draining" });
      const final = await sweeperProc.sweepWorkers({ now: now + 1, timeoutMs: 600_000, limit: 100 });
      expect(final.released).toEqual([]);
      expect((await sweeperProc.getWorker(workerId))?.state).toBe("left");
      // Another worker runs what the drained one never claimed.
      await sweeperProc.registerWorker({ id: `rescuer${round}`, labels: [], queues: [queue] }, now);
      for (let n = 0; ; n++) {
        const c = await sweeperProc.claimNext({ queues: [queue], workerId: `rescuer${round}`, leaseToken: `r${round}-${n}`, leaseExpiresAt: now + 60_000, now });
        if (!c) break;
        expect(await sweeperProc.completeJob(c.job.id, c.job.leaseToken!, { by: "rescuer" }, now)).toBeDefined();
        ran(c.job.id, "rescuer");
        tally.rescued++;
      }
      for (const j of jobs) {
        expect((await sweeperProc.getJob(j.id))?.state, `round ${round}: ${j.id}`).toBe("completed");
        expect(runs.get(j.id), `round ${round}: ${j.id} ran ${runs.get(j.id)?.length ?? 0} times`).toHaveLength(1);
      }
    }
    console.log(`drain race: ${JSON.stringify(tally)}`);
    expect(tally.overlapping).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    // Both sides must have had their turn: jobs claimed before the drain, and claims refused after.
    expect(tally.claimedBeforeDrain).toBeGreaterThan(0);
    expect(tally.refusedAfterDrain).toBeGreaterThan(0);
  }, 300_000);
});
