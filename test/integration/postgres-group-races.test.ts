// Concurrency-group races between connections, on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL; `bash scripts/pg-dev.sh` prints one).
//
// Built like postgres-races.test.ts: each "process" is a PostgresStore with its own pool, every
// statement inside a transaction first waits a random 0-2 ms (so a read and the write that depends
// on it are far apart while locks are held), and each test counts the rounds in which the
// competing calls really overlapped. Each test fails without the group lock it is about (see
// PostgresTenantStore.lockGroup): claims of a group take it (exclusive while the group has a
// limit), and setGroupLimit / deleteGroupLimit take it exclusively.
//
// PGlite can't show these races: it has one connection, and runs transactions one after another.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";
import { makeJob, T } from "./store-contract.js";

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

describe.runIf(TEST_DATABASE_URL)(`concurrency-group races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  let retries = 0;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  /** `count` stores ("processes") on a new, migrated schema; their default tenant's views. */
  async function processes(count: number): Promise<TenantStore[]> {
    const schema = testSchema("grace");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) {
      const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 2, onRetry: () => retries++ });
      stores.push(new PostgresStore({ db: jittered(db), schema }));
    }
    await stores[0]!.migrate();
    open.push(...stores);
    return stores.map((s) => s.forTenant(DEFAULT_TENANT));
  }

  const claim = (store: TenantStore, queue: string, tag: string) =>
    timed(() => store.claimNext({ queues: [queue], workerId: tag, leaseToken: `${tag}-${Math.random()}`, leaseExpiresAt: T + 60_000, now: T }));
  const active = async (store: TenantStore, queue: string, key: string | null) =>
    (await store.listJobs({ queue, state: "active", limit: 500 })).items.filter((j) => j.concurrencyKey === key).length;

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });

  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[group races] ${report.join(" | ")} | deadlock/serialization retries: ${retries}`);
  });

  it("claims from several connections never take a group over its limit, pass over it to every other ready job, and lease each job once", async () => {
    const stores = await processes(6);
    const [setup] = stores;
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `grp-${round}`;
      const limit = 1 + (round % 3);
      await setup!.setGroupLimit(queue, "g", limit, T);
      // The limited group first (highest priority), then an unlimited group and jobs without a key.
      for (let i = 0; i < 8; i++) await setup!.insertJob(makeJob({ queue, concurrencyKey: "g", priority: 10 }));
      for (let i = 0; i < 2; i++) await setup!.insertJob(makeJob({ queue, concurrencyKey: "h", priority: 5 }));
      for (let i = 0; i < 2; i++) await setup!.insertJob(makeJob({ queue, concurrencyKey: null }));
      // Twelve claims at once: enough for the limit plus the four others, with some to spare.
      const calls = await Promise.all(stores.flatMap((store, i) => [claim(store, queue, `a${i}`), claim(store, queue, `b${i}`)]));
      if (overlapping(calls)) overlapped++;
      const leased = calls.map((c) => c.value?.job).filter((j): j is Job => j !== undefined);
      expect({
        round,
        leased: leased.length,
        distinct: new Set(leased.map((j) => j.id)).size,
        g: await active(setup!, queue, "g"),
        h: await active(setup!, queue, "h"),
        none: await active(setup!, queue, null),
      }).toEqual({ round, leased: limit + 4, distinct: limit + 4, g: limit, h: 2, none: 2 });
      for (const j of leased) expect((await setup!.listJobEvents(j.id)).map((e) => e.type)).toEqual(["claimed"]);
    }
    report.push(`group limit overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 180_000);

  it("a limit set on one connection while claims of the group run on others: once it has returned, no claim takes the group past it", async () => {
    const [setter, ...claimers] = await processes(7);
    let overlapped = 0;
    let raced = 0;
    const seen: number[] = [];
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `set-${round}`;
      // No limit yet: claims of the group take its lock shared, and run side by side.
      for (let i = 0; i < 30; i++) await setter!.insertJob(makeJob({ queue, concurrencyKey: "g" }));
      // Staggered over ~20 ms, so that the limit lands among them.
      const later = <R>(fn: () => Promise<R>) => new Promise<void>((r) => setTimeout(r, Math.random() * 20)).then(fn);
      const inFlight = claimers.flatMap((store, i) => [later(() => claim(store, queue, `a${i}`)), later(() => claim(store, queue, `b${i}`))]);
      // The limit lands somewhere among them: with the jitter a claim takes some tens of ms, so
      // some commit before it and some after (claims commit within ~5-40 ms of starting; the limit lands in that window).
      await new Promise((r) => setTimeout(r, 4 + Math.random() * 30));
      const set = await timed(() => setter!.setGroupLimit(queue, "g", 1, T));
      const activeAtSet = await active(setter!, queue, "g");
      const after = await Promise.all(claimers.map((store, i) => claim(store, queue, `c${i}`)));
      const calls = await Promise.all(inFlight);
      // The limit change overlapped some claim's transaction (one started before it ended and ended after it started).
      if (calls.some((c) => c.start < set.end && c.end > set.start)) overlapped++;
      seen.push(activeAtSet);
      if (activeAtSet > 0 && activeAtSet < calls.length) raced++; // some claims before the limit, some after
      // Claims that committed before the limit stay (a limit stops nothing running). After it has
      // returned (and the group was counted), none takes the group past max(that count, the limit).
      const activeAtEnd = await active(setter!, queue, "g");
      expect({ round, activeAtSet, activeAtEnd, within: activeAtSet >= 1 ? activeAtEnd === activeAtSet : activeAtEnd <= 1 }).toMatchObject({ round, within: true });
      expect(after.filter((c) => c.value).length).toBeLessThanOrEqual(activeAtSet >= 1 ? 0 : 1);
    }
    report.push(`limit set while claiming overlapped ${overlapped}/${ROUNDS} (limit between claims in ${raced}; running when set: ${seen.join(",")})`);
    // What this is about: rounds in which some claims committed before the limit and others after.
    expect(raced).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 180_000);

  it("claims and completions racing on several connections, with the limit raised and lowered meanwhile: the group is never seen over its limit", async () => {
    const stores = await processes(6);
    const [setup] = stores;
    const queue = "churn";
    for (let i = 0; i < 400; i++) await setup!.insertJob(makeJob({ queue, concurrencyKey: "g" }));
    let limit = 2;
    await setup!.setGroupLimit(queue, "g", limit, T);
    let worst = 0;
    let steps = 0;
    const deadline = Date.now() + 20_000;
    // Each worker claims and then completes what it got; one changes the limit now and then. A
    // check after every claim: the group's active jobs never exceed the highest limit in force
    // since the previous check (a lowered limit stops nothing running).
    let allowed = limit;
    const worker = async (store: TenantStore, i: number) => {
      for (let k = 0; Date.now() < deadline && steps < ROUNDS * 20; k++) {
        const got = (await claim(store, queue, `w${i}.${k}`)).value;
        steps++;
        const now = await active(setup!, queue, "g");
        worst = Math.max(worst, now - allowed);
        if (got) await store.completeJob(got.job.id, got.job.leaseToken!, null, T + 1);
      }
    };
    const changer = async () => {
      while (Date.now() < deadline && steps < ROUNDS * 20) {
        await new Promise((r) => setTimeout(r, 5 + Math.random() * 10));
        const next = 1 + Math.floor(Math.random() * 3);
        // Raising: allowed goes up once the new limit is in force; lowering: it may still be
        // exceeded by jobs already running, so allowed follows only once they have drained.
        if (next > limit) {
          allowed = next; // before it is in force: claims may use it as soon as it commits
          await setup!.setGroupLimit(queue, "g", next, T);
        } else {
          await setup!.setGroupLimit(queue, "g", next, T);
          while ((await active(setup!, queue, "g")) > next && Date.now() < deadline) await new Promise((r) => setTimeout(r, 1));
          allowed = next;
        }
        limit = next;
      }
    };
    await Promise.all([...stores.slice(1).map((s, i) => worker(s, i)), changer()]);
    report.push(`churn: ${steps} claims, worst excess ${worst}`);
    expect(steps).toBeGreaterThan(50);
    expect(worst).toBeLessThanOrEqual(0);
  }, 60_000);
});
