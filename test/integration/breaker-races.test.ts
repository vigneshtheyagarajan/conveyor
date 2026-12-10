// Circuit breaker races between connections on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL), built like postgres-races.test.ts: each "process" is a
// PostgresStore with its own pool, every statement inside a transaction first waits a random
// 0-2 ms (which widens the window between a read and the write that depends on it while locks are
// held), and each test counts the rounds in which the competing calls really overlapped in time,
// failing if that didn't happen often enough to mean anything.
//
// The locks these races are about (see the PostgreSQL store's header and docs/circuit-breaker.md):
// - the breaker's state row, locked FOR UPDATE by every outcome counted and every operator's change
//   (lockedBreaker): no count lost, one open, one close, events that match the state;
// - with no state row yet, the row inserted (ON CONFLICT DO NOTHING) and then locked like any
//   other: the first outcomes counted at once lose nothing either;
// - a half-open queue's advisory lock taken exclusively by claims: at most `probes` jobs at once.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { StoredEvent } from "../../src/storage/store.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";
import { testSchema } from "../pg-schemas.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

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

async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}

const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};

/** An active job of `queue`, claimed at `startedAt` with lease `lease`. */
const activeJob = (queue: string, lease: string, startedAt: number): Job =>
  makeJob({ queue, state: "active", leaseToken: lease, leaseExpiresAt: startedAt + 60_000, workerId: "w", attempts: 1, startedAt, runAt: startedAt, createdAt: startedAt });

type Kind = "closed" | "open" | "forced_open";

/**
 * The state a breaker's events lead to from `from`, checking that each is one the state it
 * happens in can record (an open breaker here is open or half-open: its time isn't known):
 * closed -> opened (threshold, forced); open -> opened (probe_failed, forced), closed
 * (probes_succeeded, reset, turned_off); forced open -> closed (reset, turned_off). Throws on an
 * event no transition makes, which is what an interleaving without the state row's lock records.
 */
function replay(from: Kind, events: StoredEvent[]): { state: Kind; openUntil: number | null } {
  let state = from;
  let openUntil: number | null = null;
  for (const e of events) {
    const d = e.data as { reason: string; openUntil?: number | null };
    const allowed: Record<Kind, string[]> = {
      closed: ["opened:threshold", "opened:forced"],
      open: ["opened:probe_failed", "opened:forced", "closed:probes_succeeded", "closed:reset", "closed:turned_off"],
      forced_open: ["closed:reset", "closed:turned_off"],
    };
    const step = `${e.type === "queue.breaker_opened" ? "opened" : "closed"}:${d.reason}`;
    if (!allowed[state].includes(step)) throw new Error(`${step} can't follow ${state} (events: ${events.map((x) => `${x.type}:${(x.data as { reason: string }).reason}`).join(", ")})`);
    state = step.startsWith("closed") ? "closed" : d.reason === "forced" ? "forced_open" : "open";
    openUntil = state === "open" ? (d.openUntil ?? null) : null;
  }
  return { state, openUntil };
}

describe.runIf(TEST_DATABASE_URL)(`circuit breaker races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];
  let retries = 0;

  /** `count` stores ("processes") on a new schema, migrated. */
  async function processes(count: number): Promise<PostgresStore[]> {
    const schema = testSchema("brace");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: jittered(db), schema }));
    }
    await stores[0]!.migrate();
    open.push(...stores);
    return stores;
  }

  /** The breaker events of `queue`, in the order they committed (positions). */
  async function eventsOf(store: PostgresStore, queue: string): Promise<StoredEvent[]> {
    await store.sequenceEvents(100_000);
    const out: StoredEvent[] = [];
    for (let after = 0; ; ) {
      const page = await store.listEvents({ after, limit: 1000 });
      if (page.length === 0) return out;
      out.push(...page.filter((e) => e.queue === queue && e.type.startsWith("queue.breaker_")));
      after = page.at(-1)!.position!;
    }
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[breaker races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  it("failures reported on six connections at the same moment: no count is lost, and the breaker opens exactly once", async () => {
    const [setup, ...racers] = await processes(7);
    const s = setup!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `fail-${round}`;
      await s.updateQueue(queue, { breaker: { minCalls: 24, failureRate: 0.5 } }, T);
      const jobs = Array.from({ length: 24 }, (_, i) => activeJob(queue, `${round}-${i}`, T));
      for (const j of jobs) await s.insertJob(j);
      const fail = (batch: Job[]) =>
        Promise.all(batch.map((j, i) => timed(() => racers[i % racers.length]!.forTenant(DEFAULT_TENANT).scheduleRetry(j.id, j.leaseToken!, "down", T + 60_000, T))));
      // Twelve at once: counted, every one (24 needed to open).
      const first = await fail(jobs.slice(0, 12));
      expect({ round, breaker: await s.getBreaker(queue) }).toMatchObject({ round, breaker: { state: "closed", calls: 12, failures: 12 } });
      // Twelve more at once: the 24th counted opens it, once.
      const second = await fail(jobs.slice(12));
      if (overlapping(first) && overlapping(second)) overlapped++;
      const returned = [...first, ...second].flatMap((c) => c.value!.events.filter((e) => e.type === "queue.breaker_opened"));
      expect({ round, returned: returned.length, logged: (await eventsOf(setup!, queue)).length, state: (await s.getBreaker(queue))?.state }).toEqual({ round, returned: 1, logged: 1, state: "open" });
    }
    report.push(`failures at once overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("with no state row yet (as after an import), the first failures on six connections at once still lose no count", async () => {
    const [setup, ...racers] = await processes(7);
    const s = setup!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `fresh-${round}`;
      await s.updateQueue(queue, { breaker: { minCalls: 100 } }, T);
      await admin.query(`DELETE FROM "${setup!.schema}".queue_breakers WHERE queue = $1`, [queue]);
      const jobs = Array.from({ length: 12 }, (_, i) => activeJob(queue, `${round}-${i}`, T));
      for (const j of jobs) await s.insertJob(j);
      const calls = await Promise.all(jobs.map((j, i) => timed(() => racers[i % racers.length]!.forTenant(DEFAULT_TENANT).scheduleRetry(j.id, j.leaseToken!, "down", T + 60_000, T))));
      if (overlapping(calls)) overlapped++;
      expect({ round, breaker: await s.getBreaker(queue) }).toMatchObject({ round, breaker: { state: "closed", since: 0, calls: 12, failures: 12 } });
    }
    report.push(`first failures without a row overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("two probe successes on separate connections at the same moment close the breaker exactly once", async () => {
    const [setup, a, b] = await processes(3);
    const s = setup!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `close-${round}`;
      await s.updateQueue(queue, { breaker: { minCalls: 1, cooldownMs: 1_000, probes: 2 } }, T);
      const tripper = activeJob(queue, `${round}-t`, T);
      await s.insertJob(tripper);
      await s.scheduleRetry(tripper.id, tripper.leaseToken!, "down", T + 60_000, T); // open until T + 1000
      const probes = [activeJob(queue, `${round}-p1`, T + 1_000), activeJob(queue, `${round}-p2`, T + 1_000)];
      for (const p of probes) await s.insertJob(p);
      const calls = await Promise.all([
        timed(() => a!.forTenant(DEFAULT_TENANT).completeJob(probes[0]!.id, probes[0]!.leaseToken!, null, T + 1_005)),
        timed(() => b!.forTenant(DEFAULT_TENANT).completeJob(probes[1]!.id, probes[1]!.leaseToken!, null, T + 1_005)),
      ]);
      if (overlapping(calls)) overlapped++;
      const closes = (await eventsOf(setup!, queue)).filter((e) => e.type === "queue.breaker_closed");
      expect({ round, closes: closes.map((e) => (e.data as { reason: string }).reason), state: (await s.getBreaker(queue))?.state }).toEqual({ round, closes: ["probes_succeeded"], state: "closed" });
    }
    // Both probes of every round counted in conveyor_breaker_probes_total, by the same transactions.
    const probes = await admin.query<{ value: number }>(`SELECT sum(value) AS value FROM "${setup!.schema}".metric_samples WHERE name = 'conveyor_breaker_probes_total' AND labels = 'outcome="succeeded"'`);
    expect(Number(probes.rows[0]!.value)).toBe(2 * ROUNDS);
    report.push(`two probes closing overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("claims from several connections never hand out more than `probes` jobs of a half-open queue", async () => {
    const stores = await processes(6);
    const s = stores[0]!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `probes-${round}`;
      const probes = 1 + (round % 3);
      await s.updateQueue(queue, { breaker: { minCalls: 1, cooldownMs: 1_000, probes } }, T);
      const tripper = activeJob(queue, `${round}-t`, T);
      await s.insertJob(tripper);
      await s.scheduleRetry(tripper.id, tripper.leaseToken!, "down", T + 60_000, T); // half-open from T + 1000
      for (let i = 0; i < 10; i++) await s.insertJob(makeJob({ queue, runAt: T }));
      const now = T + 1_000;
      // Two claims per connection, twelve in all, for ten jobs and 1-3 probes.
      const calls = await Promise.all(
        stores.flatMap((store, i) =>
          [0, 1].map((k) => timed(() => store.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${round}-${i}-${k}`, leaseExpiresAt: now + 30_000, now }))),
        ),
      );
      if (overlapping(calls)) overlapped++;
      const leased = calls.map((c) => c.value?.job).filter((j): j is Job => j !== undefined);
      expect({ round, leased: leased.length, distinct: new Set(leased.map((j) => j.id)).size, active: await s.countActive(queue) }).toEqual({
        round,
        leased: probes,
        distinct: probes,
        active: probes,
      });
    }
    report.push(`half-open probes overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("a probe failing on one connection while another probe closes the breaker: one event, and the state it says", async () => {
    const [setup, a, b] = await processes(3);
    const s = setup!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    const outcomes = { closed: 0, reopened: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `close-vs-fail-${round}`;
      await s.updateQueue(queue, { breaker: { minCalls: 1, cooldownMs: 1_000, probes: 2 } }, T);
      const tripper = activeJob(queue, `${round}-t`, T);
      await s.insertJob(tripper);
      await s.scheduleRetry(tripper.id, tripper.leaseToken!, "down", T + 60_000, T);
      const [p0, p1, p2] = [0, 1, 2].map((i) => activeJob(queue, `${round}-p${i}`, T + 1_000));
      for (const p of [p0!, p1!, p2!]) await s.insertJob(p);
      await s.completeJob(p0!.id, p0!.leaseToken!, null, T + 1_001); // one probe of two succeeded
      const before = await eventsOf(setup!, queue);
      const calls = await Promise.all([
        timed(() => a!.forTenant(DEFAULT_TENANT).completeJob(p1!.id, p1!.leaseToken!, null, T + 1_005)), // closes it
        timed(() => b!.forTenant(DEFAULT_TENANT).scheduleRetry(p2!.id, p2!.leaseToken!, "down", T + 60_000, T + 1_005)), // opens it again
      ]);
      if (overlapping(calls)) overlapped++;
      const events = (await eventsOf(setup!, queue)).slice(before.length);
      const expected = replay("open", events);
      const stored = (await s.getBreaker(queue))!;
      expect({ round, events: events.length, state: stored.state, openUntil: stored.openUntil }).toEqual({ round, events: 1, state: expected.state, openUntil: expected.openUntil });
      outcomes[expected.state === "closed" ? "closed" : "reopened"]++;
    }
    report.push(`close vs probe failure overlapped ${overlapped}/${ROUNDS} (closed ${outcomes.closed}, reopened ${outcomes.reopened})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("a probe failing on one connection while an operator resets the breaker on another: the events are ones the states allow, and the state is where they lead", async () => {
    const [setup, a, b] = await processes(3);
    const s = setup!.forTenant(DEFAULT_TENANT);
    let overlapped = 0;
    const orders = { resetFirst: 0, failureFirst: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `reset-vs-fail-${round}`;
      await s.updateQueue(queue, { breaker: { minCalls: 1, cooldownMs: 1_000, probes: 2 } }, T);
      const tripper = activeJob(queue, `${round}-t`, T);
      await s.insertJob(tripper);
      await s.scheduleRetry(tripper.id, tripper.leaseToken!, "down", T + 60_000, T);
      const probe = activeJob(queue, `${round}-p`, T + 1_000);
      await s.insertJob(probe);
      const before = await eventsOf(setup!, queue);
      // The reset has more to do before it reaches the state row (the queue's lock and row): a
      // random head start for it, so that both orders happen.
      const delay = Math.random() * 8;
      const calls = await Promise.all([
        timed(async () => (await new Promise((r) => setTimeout(r, delay)), a!.forTenant(DEFAULT_TENANT).scheduleRetry(probe.id, probe.leaseToken!, "down", T + 60_000, T + 1_005))),
        timed(() => b!.forTenant(DEFAULT_TENANT).updateQueue(queue, { breakerControl: "reset" }, T + 1_005)),
      ]);
      if (overlapping(calls)) overlapped++;
      const events = (await eventsOf(setup!, queue)).slice(before.length);
      const expected = replay("open", events);
      const stored = (await s.getBreaker(queue))!;
      expect({ round, state: stored.state, openUntil: stored.openUntil }).toEqual({ round, state: expected.state, openUntil: expected.openUntil });
      // Either way the reset is last: closed. The failure records an event only if it came first.
      expect({ round, state: stored.state, last: (events.at(-1)?.data as { reason: string } | undefined)?.reason }).toEqual({ round, state: "closed", last: "reset" });
      orders[events.length === 2 ? "failureFirst" : "resetFirst"]++;
    }
    report.push(`reset vs probe failure overlapped ${overlapped}/${ROUNDS} (failure first ${orders.failureFirst}, reset first ${orders.resetFirst})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);
});
