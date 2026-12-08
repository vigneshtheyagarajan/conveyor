// Job deadlines racing the rest of Conveyor, between connections, on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL), in the style of postgres-races.test.ts. Skipped without one:
// PGlite's single connection runs transactions one after another, so it can't race.
//
// Each "process" is a PostgresStore with its own pool (its own server connections). Every
// statement inside a transaction first waits a random 0-2 ms (jitter), and each process has a
// gate: armed, its next transaction does all its work and then waits, before it commits, holding
// its locks, until the test releases it. That is how both orders are made to happen on purpose
// rather than by luck: in some rounds one side holds the contested rows while the other runs
// (and, where it must wait for a lock, the test checks on the server that it really is waiting
// before it releases the first); in others the other side does; and in the rest both simply start
// together. Every round's outcome must be one of the allowed ones, and each forced order must
// produce its own.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { QuotaExceededError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { Job } from "../../src/core/types.js";
import { METRICS } from "../../src/metrics/fold.js";
import { MetricsFolder } from "../../src/metrics/folder.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
const ACME = tenantId("acme");

/** Every statement in a transaction waits a random 0-maxMs first (see the header). */
function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

/** A process's gate (see the header): arm() makes its next transaction wait, before commit, for release(). */
class Gate {
  private armed?: { reached: () => void; released: Promise<void> };
  arm(): { reached: Promise<void>; release: () => void } {
    let reached!: () => void;
    let release!: () => void;
    const r = new Promise<void>((res) => (reached = res));
    this.armed = { reached, released: new Promise<void>((res) => (release = res)) };
    return { reached: r, release };
  }
  async hold(): Promise<void> {
    const a = this.armed;
    this.armed = undefined;
    if (!a) return;
    a.reached();
    await a.released;
  }
}

function gated(db: Db, gate: Gate): Db {
  return { ...db, transaction: (fn) => db.transaction(async (tx) => {
    const result = await fn(tx);
    await gate.hold();
    return result;
  }) }; // prettier-ignore
}

type Order = "first holds" | "second holds" | "together";
const orderOf = (round: number): Order => (["first holds", "second holds", "together"] as const)[round % 3]!;

/** A process of the race: its store and its gate. */
interface Proc {
  store: PostgresStore;
  gate: Gate;
}

describe.runIf(TEST_DATABASE_URL)(`job deadlines racing between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** `count` processes on a new schema, migrated, with tenant ACME (maxUnfinishedJobs `quota`) and the default one. */
  async function processes(count: number, quota?: number): Promise<Proc[]> {
    const schema = testSchema("xrace");
    schemas.push(schema);
    const procs: Proc[] = [];
    for (let i = 0; i < count; i++) {
      const gate = new Gate();
      procs.push({ store: new PostgresStore({ db: gated(jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 2 })), gate), schema }), gate });
    }
    await procs[0]!.store.migrate();
    await procs[0]!.store.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T, ...(quota !== undefined ? { quotas: { maxUnfinishedJobs: quota } } : {}) });
    open.push(...procs.map((p) => p.store));
    return procs;
  }

  /** Wait until `n` sessions on `schema` are waiting for a lock: the other side really is blocked. */
  async function blocked(schema: string, n: number): Promise<void> {
    const deadline = Date.now() + 5_000;
    for (;;) {
      const rows = (await admin.query<{ n: number }>(`SELECT count(*)::int AS n FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND position($1 in query) > 0`, [schema])).rows;
      if (rows[0]!.n >= n) return;
      if (Date.now() > deadline) throw new Error(`expected ${n} sessions waiting for a lock, found ${rows[0]!.n}`);
      await new Promise((r) => setTimeout(r, 2));
    }
  }

  /**
   * Run `a` and `b` in the given order: with one of them holding (its transaction done, not
   * committed) while the other runs; `waits` says whether the other one must wait for a lock (it
   * is then started, seen waiting, and finished after the release) or runs past it (skipping the
   * held rows) and finishes first.
   */
  async function race<A, B>(order: Order, a: { proc: Proc; call: () => Promise<A> }, b: { proc: Proc; call: () => Promise<B> }, waits: boolean): Promise<[A, B]> {
    if (order === "together") return Promise.all([a.call(), b.call()]);
    const [holder, other] = order === "first holds" ? [a, b] : [b, a];
    const gate = holder.proc.gate.arm();
    const held = holder.call();
    await gate.reached;
    const running = (other.call as () => Promise<unknown>)();
    if (waits) await blocked(holder.proc.store.schema, 1);
    else await running;
    gate.release();
    const [h, o] = await Promise.all([held, running]);
    return (order === "first holds" ? [h, o] : [o, h]) as [A, B];
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[expiry races] ${report.join(" | ")}`);
  });

  it("(a) a claim just before the deadline and the sweep at it: claimed or expired, never both; the counts and the expired counter stay exact", async () => {
    const [setup, claimer, sweeper] = await processes(3);
    const v = setup!.store.forTenant(DEFAULT_TENANT);
    const won: Record<Order, { claimed: number; expired: number }> = { "first holds": { claimed: 0, expired: 0 }, "second holds": { claimed: 0, expired: 0 }, together: { claimed: 0, expired: 0 } };
    for (let round = 0; round < ROUNDS; round++) {
      const deadline = T + 10_000 * (round + 1);
      // One queue for every round: the earlier rounds' jobs are active or expired, never claimable.
      const job = makeJob({ queue: "race", createdAt: deadline - 1_000, runAt: deadline - 1_000, updatedAt: deadline - 1_000, expireAfterMs: 1_000 });
      await v.insertJob(job);
      const order = orderOf(round);
      // The claim holds its row (it skips nothing); the sweep skips a held row instead of waiting, and so does the claim.
      const [lease, swept] = await race(
        order,
        { proc: claimer!, call: () => claimer!.store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["race"], workerId: "w", leaseToken: `l${round}`, leaseExpiresAt: deadline + 60_000, now: deadline - 1 }) },
        { proc: sweeper!, call: () => sweeper!.store.expireOverdue(deadline, 100) },
        false,
      );
      const claimed = lease?.job.id === job.id;
      const expired = swept.jobs.some((t) => t.job.id === job.id);
      const state = (await v.getJob(job.id))!.state;
      expect({ round, order, outcome: claimed === expired ? "both or neither" : claimed ? "claimed" : "expired", state }).toEqual({
        round,
        order,
        outcome: order === "first holds" ? "claimed" : order === "second holds" ? "expired" : claimed ? "claimed" : "expired",
        state: claimed ? "active" : "expired",
      });
      won[order][claimed ? "claimed" : "expired"]++;
    }
    // Counts, the log and the folded counter agree with what the calls returned.
    const claimed = won["first holds"].claimed + won.together.claimed;
    const expired = won["second holds"].expired + won.together.expired;
    expect(await v.countJobs("race")).toMatchObject({ active: claimed, expired, waiting: 0 });
    await setup!.store.sequenceEvents(100_000);
    const types = (await setup!.store.listEvents({ limit: 10_000 })).map((e) => e.type);
    expect([types.filter((t) => t === "job.claimed").length, types.filter((t) => t === "job.expired").length]).toEqual([claimed, expired]);
    const conveyor = new Conveyor({ store: setup!.store });
    await new MetricsFolder(conveyor).fold();
    const counter = (await setup!.store.listMetricSamples()).find((s) => s.name === METRICS.expired.name && s.queue === "race");
    expect(counter?.value ?? 0).toBe(expired);
    report.push(`(a) claimed ${claimed}, expired ${expired}; together: ${won.together.claimed}/${won.together.expired}`);
  }, 120_000);

  it("(b) a retry of an expired job racing the janitor and a second retry: exactly one retry wins, or the janitor and none; nothing reopened is deleted", async () => {
    const [setup, first, second, janitor] = await processes(4);
    const v = setup!.store.forTenant(DEFAULT_TENANT);
    const seen = new Set<string>();
    for (let round = 0; round < ROUNDS; round++) {
      const job = makeJob({ queue: `b-${round}`, state: "expired", finishedAt: T, expireAfterMs: 1_000 });
      await v.insertJob(job);
      const retry = (p: Proc) => () => p.store.forTenant(DEFAULT_TENANT).retryJob(job.id, T + 10);
      const sweep = () => janitor!.store.deleteFinishedBefore(T + 1, 100);
      const order = orderOf(round);
      let results: [unknown, unknown, number];
      if (order === "first holds") {
        // A retry holds the job: the janitor skips it, the second retry waits for it.
        const [r1, [r2, deleted]] = await race(order, { proc: first!, call: retry(first!) }, { proc: second!, call: () => Promise.all([retry(second!)(), sweep()]) }, true);
        results = [r1, r2, deleted];
      } else if (order === "second holds") {
        // The janitor holds (deleted, not committed): both retries wait, then find no job.
        const [[r1, r2], deleted] = await race(order, { proc: first!, call: () => Promise.all([retry(first!)(), retry(second!)()]) }, { proc: janitor!, call: sweep }, true);
        results = [r1, r2, deleted];
      } else {
        const [r1, r2, deleted] = await Promise.all([retry(first!)(), retry(second!)(), sweep()]);
        results = [r1, r2, deleted];
      }
      const [r1, r2, deleted] = results;
      const retried = [r1, r2].filter((r) => r !== undefined).length;
      const now = await v.getJob(job.id);
      const outcome = retried === 1 && deleted === 0 && now?.state === "waiting" ? "retried once" : retried === 0 && deleted === 1 && now === undefined ? "deleted" : "not allowed";
      expect({ round, order, outcome, retried, deleted, state: now?.state }).toMatchObject({
        round,
        outcome: order === "first holds" ? "retried once" : order === "second holds" ? "deleted" : expect.stringMatching(/^(retried once|deleted)$/),
      });
      seen.add(`${order}: ${outcome}`);
    }
    // A reopened job is never deleted later either.
    expect(await janitor!.store.deleteFinishedBefore(T + 1_000_000_000, 1_000)).toBe(0);
    report.push(`(b) ${[...seen].sort().join(", ")}`);
  }, 120_000);

  it("(c) two sweeps at once: each overdue job gets exactly one job.expired and one history row", async () => {
    const [setup, a, b] = await processes(3);
    const v = setup!.store.forTenant(DEFAULT_TENANT);
    const all: Job[] = [];
    let split = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const deadline = T + 10_000 * (round + 1);
      const jobs = Array.from({ length: 6 }, () => makeJob({ queue: "c", expiresAt: deadline, createdAt: deadline - 5, runAt: deadline - 5 }));
      await v.insertJobs(jobs, []);
      all.push(...jobs);
      // Three each: the holder takes three (locked, not committed); the other skips them and takes the other three.
      const order = orderOf(round);
      const [ra, rb] = await race(order, { proc: a!, call: () => a!.store.expireOverdue(deadline, 3) }, { proc: b!, call: () => b!.store.expireOverdue(deadline, 3) }, false);
      const ids = [...ra.jobs, ...rb.jobs].map((t) => t.job.id);
      expect({ round, ids: [...ids].sort(), disjoint: new Set(ids).size === ids.length }).toEqual({ round, ids: jobs.map((j) => j.id).sort(), disjoint: true });
      if (order !== "together") expect({ round, a: ra.jobs.length, b: rb.jobs.length }).toEqual({ round, a: 3, b: 3 });
      if (ra.jobs.length > 0 && rb.jobs.length > 0) split++;
    }
    await setup!.store.sequenceEvents(100_000);
    const expiredEvents = (await setup!.store.listEvents({ limit: 100_000 })).filter((e) => e.type === "job.expired").map((e) => e.jobId);
    expect([...expiredEvents].sort()).toEqual(all.map((j) => j.id).sort());
    for (const j of all) expect((await v.listJobEvents(j.id)).filter((e) => e.type === "expired")).toHaveLength(1);
    // Every forced round split the jobs between the two sweeps: each ran while the other held its rows.
    const forced = Array.from({ length: ROUNDS }, (_, r) => orderOf(r)).filter((o) => o !== "together").length;
    expect(split).toBeGreaterThanOrEqual(forced);
    report.push(`(c) rounds where both sweeps expired some: ${split}/${ROUNDS}`);
  }, 120_000);

  it("(d) a retry of an expired job and an enqueue racing for the last unfinished-job slot: exactly one gets it; the other changes nothing", async () => {
    const [setup, retrier, enqueuer] = await processes(3, 1);
    const v = setup!.store.forTenant(ACME);
    const seen = new Set<string>();
    for (let round = 0; round < ROUNDS; round++) {
      const expired = makeJob({ tenantId: ACME, queue: "d", state: "expired", finishedAt: T, expireAfterMs: 1_000 });
      await v.insertJob(expired);
      const fresh = makeJob({ tenantId: ACME, queue: "d" });
      const attempt = <R>(fn: () => Promise<R>) => fn().then((value) => ({ value }), (err: unknown) => ({ err }));
      const order = orderOf(round);
      // Both take the tenant's row first (its quota lock): whichever holds it, the other waits.
      const [r, e] = await race(
        order,
        { proc: retrier!, call: () => attempt(() => retrier!.store.forTenant(ACME).retryJob(expired.id, T + 10)) },
        { proc: enqueuer!, call: () => attempt(() => enqueuer!.store.forTenant(ACME).insertJobs([fresh], [])) },
        order !== "together",
      );
      const retried = "value" in r && r.value !== undefined;
      const inserted = "value" in e;
      const refused = ["err" in r && r.err instanceof QuotaExceededError, "err" in e && e.err instanceof QuotaExceededError].filter(Boolean).length;
      const state = (await v.getJob(expired.id))!.state;
      const freshStored = (await v.getJob(fresh.id)) !== undefined;
      const outcome = retried && !inserted && refused === 1 && state === "waiting" && !freshStored ? "retry" : !retried && inserted && refused === 1 && state === "expired" && freshStored ? "enqueue" : "not allowed";
      expect({ round, order, outcome, unfinished: (await v.usage(T)).unfinishedJobs }).toEqual({
        round,
        order,
        outcome: order === "first holds" ? "retry" : order === "second holds" ? "enqueue" : outcome === "not allowed" ? "retry or enqueue" : outcome,
        unfinished: 1,
      });
      seen.add(`${order}: ${outcome}`);
      // Free the slot for the next round.
      await v.cancelJob(outcome === "retry" ? expired.id : fresh.id, T + 20);
    }
    report.push(`(d) ${[...seen].sort().join(", ")}`);
  }, 120_000);
});
