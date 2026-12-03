// Races between connections, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL).
//
// Each "process" is a PostgresStore with its own pool, so its own server connections, as
// `serve` and `conveyor worker` processes have. In every round the competing calls start
// together, and every statement inside their transactions first waits a random 0-2 ms: that
// widens the gap between a read and the write that depends on it, while locks are held, so the
// windows in which a missing lock would let two transactions interleave are wide open. Each test
// counts the rounds in which the competing calls really overlapped in time, and fails if that
// didn't happen often enough to mean anything.
//
// None of this can show a race on PGlite: it has a single connection, and its transaction()
// holds it until the transaction ends, so transactions run one after another there.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import type { Job } from "../../src/core/types.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, makeQueue, makeSchedule, T } from "./store-contract.js";
import { testSchema } from "../pg-schemas.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
/** Rounds in which the competing calls must have overlapped, at least. */
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);

/** Every statement in a transaction waits a random 0-maxMs first (see the header). */
function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

/** A call's result and when it ran. */
async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}
const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");
/** A job row for a tenant. */
const jobIn = (tenant: TenantId, over: Partial<Job> = {}) => makeJob({ ...over, tenantId: tenant });

const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};

describe.runIf(TEST_DATABASE_URL)(`races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let n = 0;
  let retries = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** `count` stores ("processes") on a new schema, migrated, with tenants ACME and BRAVO (and the default one). */
  async function processes(count: number, wrap: (db: Db, i: number) => Db = (db) => db): Promise<PostgresStore[]> {
    const schema = testSchema("race");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: wrap(jittered(db), i), schema }));
    }
    await stores[0]!.migrate();
    for (const id of [ACME, BRAVO]) await stores[0]!.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
    open.push(...stores);
    return stores;
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    // Shown with --reporter=verbose or in the console output.
    console.log(`[races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  it("two parents completing at the same moment on separate connections release their dependent exactly once", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const [p1, p2] = [makeJob({ state: "active", leaseToken: "t1" }), makeJob({ state: "active", leaseToken: "t2" })];
      const kid = makeJob({ state: "blocked", queue: `kids-${round}` });
      await setup!.forTenant(DEFAULT_TENANT).insertJobs([p1, p2, kid], [], [
        { childId: kid.id, parentId: p1.id, onFailure: "fail" },
        { childId: kid.id, parentId: p2.id, onFailure: "fail" },
      ]);
      const calls = await Promise.all([timed(() => a!.forTenant(DEFAULT_TENANT).completeJob(p1.id, "t1", null, T + 1)), timed(() => b!.forTenant(DEFAULT_TENANT).completeJob(p2.id, "t2", null, T + 1))]);
      if (overlapping(calls)) overlapped++;
      const released = calls.flatMap((c) => c.value!.dependents.map((t) => t.job.id));
      expect({ round, released, state: (await setup!.forTenant(DEFAULT_TENANT).getJob(kid.id))!.state, events: (await setup!.forTenant(DEFAULT_TENANT).listJobEvents(kid.id)).map((e) => e.type) }).toEqual({
        round,
        released: [kid.id],
        state: "waiting",
        events: ["unblocked"],
      });
    }
    report.push(`unblock-once overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a dependent inserted on one connection while its parent completes on another is released exactly once", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const parent = makeJob({ state: "active", leaseToken: "p" });
      await setup!.forTenant(DEFAULT_TENANT).insertJob(parent);
      const kid = makeJob({ state: "blocked", queue: `late-${round}` });
      const calls = await Promise.all([
        timed(() => a!.forTenant(DEFAULT_TENANT).insertJobs([kid], [], [{ childId: kid.id, parentId: parent.id, onFailure: "fail" }]).then((r) => r.settled)),
        timed(() => b!.forTenant(DEFAULT_TENANT).completeJob(parent.id, "p", null, T + 1).then((r) => r!.dependents)),
      ]);
      if (overlapping(calls)) overlapped++;
      const released = calls.flatMap((c) => c.value.map((t) => t.job.id));
      expect({ round, released, state: (await setup!.forTenant(DEFAULT_TENANT).getJob(kid.id))!.state, events: (await setup!.forTenant(DEFAULT_TENANT).listJobEvents(kid.id)).map((e) => e.type) }).toEqual({
        round,
        released: [kid.id],
        state: "waiting",
        events: ["unblocked"],
      });
    }
    report.push(`insert vs completion overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("the last two jobs of a flow finishing at the same moment on separate connections record one verdict", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const flowId = `flow-${round}`;
      const jobs = ["x", "y"].map((flowKey, i) => makeJob({ flowId, flowKey, state: "active", leaseToken: `t${i}` }));
      await setup!.forTenant(DEFAULT_TENANT).insertFlow({ id: flowId, jobs, dependencies: [], events: [] });
      // Both complete (even rounds): each needs the other's completion to decide flow.completed,
      // so without the flow's lock both can see the other still running and neither records it.
      // One completes and one dies (odd rounds): the death decides flow.failed on its own.
      const bothComplete = round % 2 === 0;
      const calls = await Promise.all([
        timed(() => a!.forTenant(DEFAULT_TENANT).completeJob(jobs[0]!.id, "t0", null, T + 1)),
        timed(() => (bothComplete ? b!.forTenant(DEFAULT_TENANT).completeJob(jobs[1]!.id, "t1", null, T + 1) : b!.forTenant(DEFAULT_TENANT).markDead(jobs[1]!.id, "t1", "boom", T + 1))),
      ]);
      if (overlapping(calls)) overlapped++;
      const expected = bothComplete ? "flow.completed" : "flow.failed";
      const verdicts = calls.flatMap((c) => c.value!.flowOutcomes.map((o) => o.event));
      expect({ round, verdicts, stored: (await setup!.forTenant(DEFAULT_TENANT).getFlowOutcome(flowId))?.event }).toEqual({ round, verdicts: [expected], stored: expected });
    }
    report.push(`flow verdict overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("two schedulers firing the same slot on separate connections fire it once", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const schedule = makeSchedule({ nextRunAt: T, overlap: round % 2 === 0 ? "allow" : "skip" });
      await setup!.forTenant(DEFAULT_TENANT).insertSchedule(schedule);
      const fire = (store: PostgresStore) => {
        const job = makeJob({ scheduleId: schedule.id });
        return timed(async () => ({ job, outcome: (await store.forTenant(DEFAULT_TENANT).fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T + 1, job })).outcome }));
      };
      const calls = await Promise.all([fire(a!), fire(b!)]);
      if (overlapping(calls)) overlapped++;
      const outcomes = calls.map((c) => c.value.outcome);
      const winner = calls.find((c) => c.value.outcome === "fired")?.value.job;
      const jobs = (await setup!.forTenant(DEFAULT_TENANT).listJobs({ scheduleId: schedule.id })).items.map((j) => j.id);
      expect({ round, outcomes: outcomes.toSorted(), jobs, lastJobId: (await setup!.forTenant(DEFAULT_TENANT).getSchedule(schedule.id))!.lastJobId }).toEqual({
        round,
        outcomes: ["fired", "stale"],
        jobs: [winner!.id],
        lastJobId: winner!.id,
      });
    }
    report.push(`schedule fires once overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("enqueues with the same unique key on separate connections store one job, and every caller gets it back", async () => {
    const stores = await processes(4);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const key = `user:${round}`;
      const calls = await Promise.all(
        stores.map((store) => {
          const job = makeJob({ uniqueKey: key, queue: "uq" });
          // Each with an unrelated job in the same batch, which must be stored either way.
          const other = makeJob({ queue: "other" });
          return timed(() => store.forTenant(DEFAULT_TENANT).insertJobs([job, other], [{ jobId: job.id, type: "enqueued", data: null, at: T }]));
        }),
      );
      if (overlapping(calls)) overlapped++;
      const holders = new Set(calls.map((c) => c.value.jobs[0]!.id));
      const stored = (await stores[0]!.forTenant(DEFAULT_TENANT).listJobs({ queue: "uq", limit: 500 })).items.filter((j) => j.uniqueKey === key);
      expect({ round, holders: [...holders], stored: stored.map((j) => j.id), enqueuedEvents: (await stores[0]!.forTenant(DEFAULT_TENANT).listJobEvents(stored[0]!.id)).length }).toEqual({
        round,
        holders: [stored[0]!.id],
        stored: [stored[0]!.id],
        enqueuedEvents: 1,
      });
    }
    expect((await stores[0]!.forTenant(DEFAULT_TENANT).countJobs("other")).waiting).toBe(ROUNDS * stores.length);
    report.push(`unique keys overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("claims from several connections never take a queue over its concurrency limit, and never lease a job twice", async () => {
    const stores = await processes(6);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `lim-${round}`;
      const limit = 1 + (round % 3);
      await stores[0]!.forTenant(DEFAULT_TENANT).updateQueue(queue, { concurrency: limit }, T);
      for (let i = 0; i < 10; i++) await stores[0]!.forTenant(DEFAULT_TENANT).insertJob(makeJob({ queue }));
      // Two claims per connection, twelve in all, for ten jobs and a limit of 1-3.
      const calls = await Promise.all(
        stores.flatMap((store, i) =>
          [0, 1].map((k) => timed(() => store.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${round}-${i}-${k}`, leaseExpiresAt: T + 1000, now: T }))),
        ),
      );
      if (overlapping(calls)) overlapped++;
      const leased = calls.map((c) => c.value?.job).filter((j): j is Job => j !== undefined);
      expect({ round, leased: leased.length, distinct: new Set(leased.map((j) => j.id)).size, active: await stores[0]!.forTenant(DEFAULT_TENANT).countActive(queue) }).toEqual({
        round,
        leased: limit,
        distinct: limit,
        active: limit,
      });
      for (const j of leased) expect((await stores[0]!.forTenant(DEFAULT_TENANT).listJobEvents(j.id)).map((e) => e.type)).toEqual(["claimed"]);
    }
    report.push(`concurrency limit overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a reaper and the lease holder at the same moment on separate connections: exactly one changes the job", async () => {
    const [setup, worker, reaper] = await processes(3);
    let overlapped = 0;
    const wins = { completed: 0, reaped: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const job = makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T - 1, attempts: 1 });
      await setup!.forTenant(DEFAULT_TENANT).insertJob(job);
      const calls = await Promise.all([
        timed(() => worker!.forTenant(DEFAULT_TENANT).completeJob(job.id, "tok", { round }, T)),
        timed(() => reaper!.forTenant(DEFAULT_TENANT).expireLease({ id: job.id, leaseToken: "tok", leaseExpiresAt: T - 1, now: T, error: "lease expired", retryAt: T + 100, event: null })),
      ]);
      if (overlapping(calls)) overlapped++;
      const [completed, reaped] = calls.map((c) => c.value);
      expect({ round, winners: [completed, reaped].filter(Boolean).length }).toEqual({ round, winners: 1 });
      const winner = (completed ?? reaped)!;
      wins[completed ? "completed" : "reaped"]++;
      // The job is exactly as the winner left it, with the winner's history entry only.
      expect(await setup!.forTenant(DEFAULT_TENANT).getJob(job.id)).toEqual(winner.job);
      expect((await setup!.forTenant(DEFAULT_TENANT).listJobEvents(job.id)).map((e) => e.type)).toEqual([completed ? "completed" : "lease_expired"]);
    }
    report.push(`stale lease overlapped ${overlapped}/${ROUNDS} (completed ${wins.completed}, reaped ${wins.reaped})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a pause on one connection while claims run on others: once it has returned, no claim takes a job from the queue", async () => {
    const [pauser, ...claimers] = await processes(7);
    let overlapped = 0;
    let raced = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `pause-${round}`;
      await pauser!.forTenant(DEFAULT_TENANT).updateQueue(queue, {}, T);
      for (let i = 0; i < 30; i++) await pauser!.forTenant(DEFAULT_TENANT).insertJob(makeJob({ queue }));
      const claim = (store: PostgresStore, tag: string) => timed(() => store.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: tag, leaseToken: `${round}-${tag}`, leaseExpiresAt: T + 1000, now: T }));
      // Claims in flight on six connections; the pause lands somewhere among them.
      const inFlight = claimers.flatMap((store, i) => [claim(store, `a${i}`), claim(store, `b${i}`)]);
      await new Promise((r) => setTimeout(r, Math.random() * 4));
      const paused = await timed(() => pauser!.forTenant(DEFAULT_TENANT).updateQueue(queue, { paused: true }, T));
      const activeAtPause = await pauser!.forTenant(DEFAULT_TENANT).countActive(queue);
      const after = await Promise.all(claimers.map((store, i) => claim(store, `c${i}`)));
      const calls = await Promise.all(inFlight);
      if (overlapping([...calls, paused])) overlapped++;
      if (activeAtPause > 0 && activeAtPause < calls.length) raced++; // some claims before the pause, some refused
      expect({ round, after: after.filter((c) => c.value).length, activeAtEnd: await pauser!.forTenant(DEFAULT_TENANT).countActive(queue) }).toEqual({ round, after: 0, activeAtEnd: activeAtPause });
    }
    report.push(`strict pause overlapped ${overlapped}/${ROUNDS} (pause between claims in ${raced})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a retry of a dependent while its dependency completes on another connection: never left blocked behind a completed dependency", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    const outcomes = { blockedThenReleased: 0, waitingAtOnce: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const parent = makeJob({ state: "active", leaseToken: "p" });
      const kid = makeJob({ state: "blocked", queue: `rk-${round}` });
      await setup!.forTenant(DEFAULT_TENANT).insertJobs([parent, kid], [], [{ childId: kid.id, parentId: parent.id, onFailure: "fail" }]);
      await setup!.forTenant(DEFAULT_TENANT).cancelJob(kid.id, T); // cancelled directly, so it can be retried while the parent runs
      // A random head start for one side, so that both orders happen.
      const head = Math.random() * 4;
      const [ra, rb] = round % 2 ? [head, 0] : [0, head];
      const calls = await Promise.all([
        timed(async () => (await new Promise((r) => setTimeout(r, ra)), a!.forTenant(DEFAULT_TENANT).retryJob(kid.id, T + 1))),
        // The retry takes more statements before it reaches the dependency: the completion waits longer.
        timed(async () => (await new Promise((r) => setTimeout(r, rb * 3)), b!.forTenant(DEFAULT_TENANT).completeJob(parent.id, "p", null, T + 1))),
      ]);
      if (overlapping(calls)) overlapped++;
      const retried = calls[0].value!;
      const final = (await setup!.forTenant(DEFAULT_TENANT).getJob(kid.id))!;
      // Whichever landed first, the dependent ends up released, and its dependency completed.
      expect({ round, state: final.state, parent: (await setup!.forTenant(DEFAULT_TENANT).getJob(parent.id))!.state }).toEqual({ round, state: "waiting", parent: "completed" });
      outcomes[retried.job.state === "blocked" ? "blockedThenReleased" : "waitingAtOnce"]++;
    }
    report.push(`retry vs dependency overlapped ${overlapped}/${ROUNDS} (retry first ${outcomes.blockedThenReleased}, completion first ${outcomes.waitingAtOnce})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a retry and an enqueue with the same unique key on separate connections: exactly one unfinished job holds the key", async () => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    const outcomes = { retried: 0, refused: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const key = `rk:${round}`;
      const old = makeJob({ state: "dead", uniqueKey: key, queue: "ru", finishedAt: T });
      await setup!.forTenant(DEFAULT_TENANT).insertJob(old);
      const fresh = makeJob({ uniqueKey: key, queue: "ru" });
      // A random head start for one side, so that both orders happen.
      const head = Math.random() * 4;
      const [ra, rb] = round % 2 ? [head, 0] : [0, head];
      const calls = await Promise.all([
        timed(async () => {
          await new Promise((r) => setTimeout(r, ra));
          return a!.forTenant(DEFAULT_TENANT).retryJob(old.id, T + 1).then((r) => ({ ok: r !== undefined, err: null as unknown }), (err: unknown) => ({ ok: false, err }));
        }),
        // The retry takes more statements before it reaches the key: the insert waits longer.
        timed(async () => (await new Promise((r) => setTimeout(r, rb * 3)), b!.forTenant(DEFAULT_TENANT).insertJobs([fresh], []))),
      ]);
      if (overlapping(calls)) overlapped++;
      const [retry, insert] = [calls[0].value, calls[1].value];
      const holders = (await setup!.forTenant(DEFAULT_TENANT).listJobs({ queue: "ru", limit: 500 })).items.filter((j) => j.uniqueKey === key && j.state === "waiting").map((j) => j.id);
      if (retry.ok) {
        outcomes.retried++;
        expect({ round, holders, got: insert.jobs[0]!.id }).toEqual({ round, holders: [old.id], got: old.id });
      } else {
        outcomes.refused++;
        expect({ round, holders, got: insert.jobs[0]!.id, error: (retry.err as Error).constructor.name }).toEqual({ round, holders: [fresh.id], got: fresh.id, error: "ConflictError" });
      }
    }
    report.push(`retry vs unique key overlapped ${overlapped}/${ROUNDS} (retried ${outcomes.retried}, refused ${outcomes.refused})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("claims from several connections with no limit lease every job exactly once", async () => {
    const stores = await processes(6);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `free-${round}`;
      const jobs = Array.from({ length: 8 }, () => makeJob({ queue }));
      for (const j of jobs) await stores[0]!.forTenant(DEFAULT_TENANT).insertJob(j);
      const calls = await Promise.all(
        stores.flatMap((store, i) =>
          [0, 1].map((k) => timed(() => store.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${round}-${i}-${k}`, leaseExpiresAt: T + 1000, now: T }))),
        ),
      );
      if (overlapping(calls)) overlapped++;
      const leased = calls.map((c) => c.value?.job.id).filter((id): id is string => id !== undefined);
      expect({ round, leased: leased.toSorted() }).toEqual({ round, leased: jobs.map((j) => j.id).toSorted() });
    }
    report.push(`no double claim overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);
  // -----------------------------------------------------------------------------------------------
  // Two tenants with the same names, at the same moment.

  it("claims on the same queue name in two tenants at the same moment: each tenant's claims lease only its own jobs, within its own limit", async () => {
    const stores = await processes(6);
    const [forA, forB] = [stores.slice(0, 3), stores.slice(3)];
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `shared-${round}`;
      const limit = round % 2 === 0 ? 2 : 0; // a limit (exclusive lock, counted) or none (shared lock)
      // A's jobs are older and of higher priority: a claim that looked past its tenant would take them first.
      const jobs = new Map([
        [ACME, Array.from({ length: 6 }, () => jobIn(ACME, { queue, priority: 10 }))],
        [BRAVO, Array.from({ length: 6 }, () => jobIn(BRAVO, { queue }))],
      ]);
      for (const t of [ACME, BRAVO]) {
        await stores[0]!.forTenant(t).updateQueue(queue, { concurrency: limit }, T);
        for (const j of jobs.get(t)!) await stores[0]!.forTenant(t).insertJob(j);
      }
      const claim = (store: PostgresStore, t: TenantId, tag: string) =>
        timed(() => store.forTenant(t).claimNext({ queues: [queue], workerId: tag, leaseToken: `${round}-${tag}`, leaseExpiresAt: T + 1000, now: T }));
      const calls = await Promise.all([
        ...forA.flatMap((store, i) => [claim(store, ACME, `a${i}.0`), claim(store, ACME, `a${i}.1`)]),
        ...forB.flatMap((store, i) => [claim(store, BRAVO, `b${i}.0`), claim(store, BRAVO, `b${i}.1`)]),
      ]);
      if (overlapping(calls)) overlapped++;
      const leased = (from: number) => calls.slice(from, from + 6).map((c) => c.value?.job).filter((j): j is Job => j !== undefined);
      const [leasedA, leasedB] = [leased(0), leased(6)];
      const expected = limit || 6;
      const summary = async (t: TenantId, got: Job[]) => ({
        leased: got.length,
        distinct: new Set(got.map((j) => j.id)).size,
        foreign: got.filter((j) => j.tenantId !== t || !jobs.get(t)!.some((x) => x.id === j.id)).map((j) => j.id),
        active: await stores[0]!.forTenant(t).countActive(queue),
      });
      expect({ round, acme: await summary(ACME, leasedA), bravo: await summary(BRAVO, leasedB) }).toEqual({
        round,
        acme: { leased: expected, distinct: expected, foreign: [], active: expected },
        bravo: { leased: expected, distinct: expected, foreign: [], active: expected },
      });
    }
    report.push(`two tenants' claims overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("a pause in one tenant holding its queue's lock doesn't hold up claims on the same queue name in another tenant", async () => {
    // The pauser's transaction holds the queue's exclusive lock for HOLD_MS once it has it. Claims
    // on that queue in the pauser's tenant must wait for it (that is what makes the pause strict);
    // claims on the same queue name in the other tenant must not wait at all.
    const HOLD_MS = 300;
    let holding: (() => void) | undefined;
    const holdAfterLock = (db: Db): Db => ({
      ...db,
      transaction: (fn) =>
        db.transaction((tx) =>
          fn({
            query: async <R,>(sql: string, params?: readonly unknown[]) => {
              const res = await tx.query<R>(sql, params);
              if (holding && sql.includes("pg_advisory_xact_lock(hashtext('conveyor:queue')")) {
                const signal = holding;
                holding = undefined;
                signal();
                await new Promise((r) => setTimeout(r, HOLD_MS));
              }
              return res;
            },
            exec: (sql) => tx.exec(sql),
          }),
        ),
    });
    const [pauser, ...claimers] = await processes(6, (db, i) => (i === 0 ? holdAfterLock(db) : db));
    const [forA, forB] = [claimers.slice(0, 2), claimers.slice(2)];
    let overlapped = 0;
    const latencyB: number[] = [];
    const latencyA: number[] = [];
    // Every connection opened and every tenant checked before anything is timed.
    const warm = (store: PostgresStore, t: TenantId) => store.forTenant(t).claimNext({ queues: ["warm"], workerId: "w", leaseToken: "w", leaseExpiresAt: T + 1000, now: T });
    await Promise.all([...forA.map((s) => warm(s, ACME)), ...forA.map((s) => warm(s, ACME)), ...forB.map((s) => warm(s, BRAVO)), ...forB.map((s) => warm(s, BRAVO))]);
    await pauser!.forTenant(ACME).updateQueue("warm", {}, T);
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `held-${round}`;
      const limit = round % 2 === 0 ? 0 : 3; // B's claims take the lock shared, or exclusively
      for (const t of [ACME, BRAVO]) {
        await claimers[0]!.forTenant(t).updateQueue(queue, { concurrency: limit }, T);
        for (let i = 0; i < 5; i++) await claimers[0]!.forTenant(t).insertJob(jobIn(t, { queue }));
      }
      const locked = new Promise<void>((r) => (holding = r));
      const pause = timed(() => pauser!.forTenant(ACME).updateQueue(queue, { concurrency: limit, paused: true }, T));
      await locked; // A's queue lock is held from here until the pause commits
      const claim = (store: PostgresStore, t: TenantId, tag: string) =>
        timed(() => store.forTenant(t).claimNext({ queues: [queue], workerId: tag, leaseToken: `${round}-${tag}`, leaseExpiresAt: T + 1000, now: T }));
      const [callsB, callsA, paused] = await Promise.all([
        Promise.all(forB.map((store, i) => claim(store, BRAVO, `b${i}`))),
        Promise.all(forA.map((store, i) => claim(store, ACME, `a${i}`))),
        pause,
      ]);
      // B's claims started and finished while A's pause held its lock.
      if (callsB.every((c) => c.start >= paused.start && c.end <= paused.end)) overlapped++;
      latencyB.push(...callsB.map((c) => c.end - c.start));
      latencyA.push(...callsA.map((c) => c.end - c.start));
      expect({
        round,
        bravoLeased: callsB.filter((c) => c.value?.job.tenantId === BRAVO).length,
        bravoWaited: callsB.filter((c) => c.end - c.start >= HOLD_MS / 2).length,
        acmeLeased: callsA.filter((c) => c.value).length, // the pause was strict: A's claims waited, then found it paused
        acmeWaited: callsA.filter((c) => c.end >= paused.end - 5).length,
        acmeActive: await claimers[0]!.forTenant(ACME).countActive(queue),
      }).toEqual({ round, bravoLeased: forB.length, bravoWaited: 0, acmeLeased: 0, acmeWaited: forA.length, acmeActive: 0 });
    }
    const pct = (xs: number[], p: number) => xs.toSorted((a, b) => a - b)[Math.floor((xs.length - 1) * p)]!.toFixed(1);
    report.push(
      `pause in A vs claims in B overlapped ${overlapped}/${ROUNDS} (A's lock held ${HOLD_MS} ms; B claim p50 ${pct(latencyB, 0.5)} ms, max ${pct(latencyB, 1)} ms; A claim p50 ${pct(latencyA, 0.5)} ms)`,
    );
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  it("enqueues with the same queue and unique key in two tenants at the same moment: each tenant stores one job, and each caller gets its own tenant's", async () => {
    const stores = await processes(4);
    const tenantOf = (i: number) => (i < 2 ? ACME : BRAVO);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const key = `user:${round}`;
      const calls = await Promise.all(
        stores.map((store, i) => {
          const job = jobIn(tenantOf(i), { uniqueKey: key, queue: "uq" });
          return timed(() => store.forTenant(tenantOf(i)).insertJobs([job], [{ jobId: job.id, type: "enqueued", data: null, at: T }]));
        }),
      );
      if (overlapping(calls)) overlapped++;
      const stored = async (t: TenantId) => (await stores[0]!.forTenant(t).listJobs({ queue: "uq", limit: 500 })).items.filter((j) => j.uniqueKey === key).map((j) => j.id);
      const [inA, inB] = [await stored(ACME), await stored(BRAVO)];
      const got = calls.map((c) => c.value.jobs[0]!);
      expect({ round, inA: inA.length, inB: inB.length, got: got.map((j) => j.id) }).toEqual({ round, inA: 1, inB: 1, got: [inA[0], inA[0], inB[0], inB[0]] });
      expect(got.map((j) => j.tenantId)).toEqual([ACME, ACME, BRAVO, BRAVO]);
    }
    report.push(`same unique key in two tenants overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  // Regression (was KB-28). Through Conveyor, as `serve` and the CLI change settings: two pauses
  // and a concurrency change on three connections at once. Before, each read every setting in
  // one call and wrote them all back in another, so the last writer undid the others (a pause
  // could be lost). Every round must keep the pause and the change, and record queue.paused
  // exactly once. Even rounds start with no settings row, odd rounds with one.
  it("a pause racing a concurrency change on another connection is never lost, and is recorded once", async () => {
    const [setup, a, b, c] = await processes(4);
    const [pauserA, pauserB, changer] = [a!, b!, c!].map((store) => new Conveyor({ store }));
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `settings-${round}`;
      if (round % 2 === 1) await setup!.forTenant(DEFAULT_TENANT).updateQueue(queue, { concurrency: 1 }, T);
      const calls = await Promise.all([
        timed(() => pauserA!.pause(queue)),
        timed(() => changer!.updateQueue(queue, { concurrency: 5 + round })),
        timed(() => pauserB!.pause(queue)),
      ]);
      if (overlapping(calls)) overlapped++;
      await setup!.sequenceEvents(1000);
      const stored = await setup!.forTenant(DEFAULT_TENANT).getQueue(queue);
      const recorded = (await setup!.listEvents()).filter((e) => e.queue === queue).map((e) => e.type);
      expect({ round, paused: stored?.paused, concurrency: stored?.concurrency, recorded }).toEqual({
        round,
        paused: true,
        concurrency: 5 + round,
        recorded: ["queue.paused"],
      });
    }
    report.push(`queue settings overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 120_000);

  // Identity values are drawn at insert and transactions commit in any order: an event with a
  // lower id can become visible after one with a higher id was read. Positions are given after
  // commit, so a reader going by position never passes it.
  it("an event whose transaction commits after a later one's is read after it, never skipped", async () => {
    const [fast, reader] = await processes(2);
    const slowDb = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    let written!: () => void;
    const inserted = new Promise<void>((r) => (written = r));
    let commit!: () => void;
    const gate = new Promise<void>((r) => (commit = r));
    // Holds its transaction open after the store's work (events included) until `gate`.
    const held: Db = { ...slowDb, transaction: (fn) => slowDb.transaction(async (tx) => {
      const result = await fn(tx);
      written();
      await gate;
      return result;
    }) };
    const slow = new PostgresStore({ db: held, schema: fast!.schema });
    open.push(slow);
    const first = makeJob();
    const second = makeJob();
    const slowInsert = slow.forTenant(DEFAULT_TENANT).insertJob(first);
    await inserted; // first's event has its id, uncommitted
    await fast!.forTenant(DEFAULT_TENANT).insertJob(second);
    expect(await reader!.sequenceEvents(100)).toBe(1);
    const seen = await reader!.listEvents();
    expect(seen.map((e) => [e.position, e.jobId])).toEqual([[1, second.id]]);
    commit();
    await slowInsert;
    expect(await reader!.sequenceEvents(100)).toBe(1);
    const next = await reader!.listEvents({ after: seen.at(-1)!.position! });
    expect(next.map((e) => [e.position, e.jobId])).toEqual([[2, first.id]]);
    expect(next[0]!.id).toBeLessThan(seen[0]!.id); // drawn first, committed (and read) second
  }, 60_000);

  it("producers, two sequencers and a reader on separate connections: every event read once, in order, each job's in its own order", async () => {
    const [reader, sequencerA, sequencerB, ...producers] = await processes(7);
    const JOBS = Math.max(10, ROUNDS);
    let producing = true;
    const produce = async (store: PostgresStore, i: number) => {
      for (let k = 0; k < JOBS; k++) {
        const job = makeJob({ queue: `p${i}` });
        await store.forTenant(DEFAULT_TENANT).insertJob(job);
        const claimed = await store.forTenant(DEFAULT_TENANT).claimNext({ queues: [`p${i}`], workerId: `w${i}`, leaseToken: `t${i}-${k}`, leaseExpiresAt: T + 1000, now: T });
        await store.forTenant(DEFAULT_TENANT).completeJob(claimed!.job.id, `t${i}-${k}`, null, T);
      }
    };
    const sequence = async (store: PostgresStore) => {
      while (producing) if ((await store.sequenceEvents(7)) === 0) await new Promise((r) => setTimeout(r, 1));
    };
    const read: { position: number; uid: string; jobId: string; type: string }[] = [];
    const expected = producers.length * JOBS * 3;
    const tail = async () => {
      while (read.length < expected) {
        const page = await reader!.listEvents({ after: read.at(-1)?.position ?? 0, limit: 50 });
        for (const e of page) read.push({ position: e.position!, uid: e.uid, jobId: e.jobId!, type: e.type });
        if (page.length === 0) await new Promise((r) => setTimeout(r, 2));
      }
    };
    const sequencers = [sequence(sequencerA!), sequence(sequencerB!)];
    const reading = tail();
    await Promise.all(producers.map((p, i) => produce(p, i)));
    // The sequencers finish what is left, then stop.
    while ((await reader!.sequenceEvents(1000)) > 0);
    await reading;
    producing = false;
    await Promise.all(sequencers);
    expect(read.map((e) => e.position)).toEqual(Array.from({ length: expected }, (_, i) => i + 1));
    expect(new Set(read.map((e) => e.uid)).size).toBe(expected);
    const byJob = new Map<string, string[]>();
    for (const e of read) byJob.set(e.jobId, [...(byJob.get(e.jobId) ?? []), e.type]);
    expect(byJob.size).toBe(producers.length * JOBS);
    for (const [jobId, types] of byJob) expect({ jobId, types }).toEqual({ jobId, types: ["job.enqueued", "job.claimed", "job.completed"] });
    expect(await reader!.listEvents({ after: expected })).toEqual([]);
    report.push(`sequenced ${expected} events from ${producers.length} producers`);
  }, 120_000);
});
