// Job groups (docs/fairness.md, "Job groups"): enqueueing with a group through Conveyor, and
// several connections claiming grouped jobs at once (the groups still take exact turns). What turns
// do with one connection is in the fairness contract (fairness-contract.ts), which every backend
// runs. Fake time throughout: every job is enqueued and claimed at T.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Store } from "../../src/storage/store.js";
import { claimThreads, overlapping, pgliteBackend, serverBackend, type Backend } from "../claim-backends.js";
import { manualClock, setup } from "../helpers.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

/** Rounds of the tests with claims at once. */
const ROUNDS = 3;

describe("enqueue with a group", () => {
  it("keeps the group of single and bulk enqueues; a job without one (or with \"\") has no group field", async () => {
    const { conveyor } = await setup({ clock: manualClock() });
    const one = await conveyor.enqueue({ queue: "q", name: "x", group: "acme" });
    const bulk = await conveyor.enqueueBulk([
      { queue: "q", name: "x", group: "bravo" },
      { queue: "q", name: "x", group: "" },
      { queue: "q", name: "x" },
    ]);
    expect([one, ...bulk].map((j) => j.group)).toEqual(["acme", "bravo", undefined, undefined]);
    expect((await conveyor.getJob(one.id)).group).toBe("acme");
    expect("group" in (await conveyor.getJob(bulk[1]!.id))).toBe(false);
    expect((await conveyor.listJobs({ queue: "q" })).items.map((j) => j.group)).toEqual([undefined, undefined, "bravo", "acme"]);
  });

  it("refuses a group that is too long, not a string, or contains NUL, like the other string fields", async () => {
    const { conveyor } = await setup({ clock: manualClock() });
    await expect(conveyor.enqueue({ queue: "q", name: "x", group: "g".repeat(128) })).resolves.toMatchObject({ group: "g".repeat(128) });
    for (const group of ["g".repeat(129), 7 as unknown as string, "a\0b"]) {
      await expect(conveyor.enqueue({ queue: "q", name: "x", group })).rejects.toThrow(ValidationError);
      await expect(conveyor.enqueueBulk([{ queue: "q", name: "x", group }])).rejects.toThrow(ValidationError);
    }
    expect((await conveyor.store.countJobs("q")).waiting).toBe(1);
  });
});

describe("claiming by groups: PostgreSQL (PGlite), several stores", () => {
  // PGlite has one connection: these claims run one after another (the logic, not the locking).
  const backend = pgliteBackend();
  beforeAll(async () => {
    await backend.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend.cleanup();
    await backend.teardown?.();
  });

  it("claims from several connections at once take the groups in turns and never the same job", async () => {
    await claimAtOnceOnStores(await backend.open(4), backend);
  }, 60_000);
});

describe("claiming by groups: SQLite, several connections at once (one thread each)", () => {
  const threads = claimThreads(4);
  beforeAll(() => threads.start(), 60_000);
  afterAll(() => threads.stop());

  it("claims from several connections at once take the groups in turns and never the same job", async () => {
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `q${round}`;
      const groupOf = await fillGroups(threads.store, queue);
      const calls = await threads.claimAtOnce(queue, T, 2);
      if (overlapping(calls)) overlapped++;
      expectTurns(round, calls.flatMap((c) => c.leased), groupOf);
    }
    expect(overlapped).toBeGreaterThan(0);
  }, 60_000);
});

describe.runIf(TEST_DATABASE_URL)("claiming by groups: PostgreSQL (server), several connections at once", () => {
  const backend = TEST_DATABASE_URL ? serverBackend(TEST_DATABASE_URL) : undefined;
  beforeAll(async () => {
    await backend!.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend!.cleanup();
    await backend!.teardown?.();
  });

  it("claims from several connections at once take the groups in turns and never the same job", async () => {
    const stores = await backend!.open(4);
    expect(await claimAtOnceOnStores(stores, backend!)).toBeGreaterThan(0);
  }, 60_000);
});

/** Three groups of four jobs in `queue`, inserted x, x, x, x, y..., z...; their groups by id. */
async function fillGroups(store: Store, queue: string): Promise<Map<string, string>> {
  const groupOf = new Map<string, string>();
  for (const group of ["x", "y", "z"]) {
    for (let i = 0; i < 4; i++) {
      const job = makeJob({ queue, group });
      await store.forTenant(DEFAULT_TENANT).insertJob(job);
      groupOf.set(job.id, group);
    }
  }
  return groupOf;
}

/**
 * Eight claims at once take eight different jobs, in exact turns: x, y, z, x, y, z, x, y (claims
 * take turns on the queue's lock, and each sees the turn the one before it recorded).
 */
function expectTurns(round: number, leased: string[], groupOf: Map<string, string>): void {
  const perGroup: Record<string, number> = {};
  for (const id of leased) perGroup[groupOf.get(id)!] = (perGroup[groupOf.get(id)!] ?? 0) + 1;
  expect({ round, leased: leased.length, distinct: new Set(leased).size, perGroup }).toEqual({ round, leased: 8, distinct: 8, perGroup: { x: 3, y: 3, z: 2 } });
}

/**
 * ROUNDS rounds of two claims per store at once (stores: connections on one database); the rounds
 * in which claims overlapped. Where transactions are counted, each claim takes exactly one: claims
 * wait for the queue's lock instead of picking the same job and starting again.
 */
async function claimAtOnceOnStores(stores: Store[], backend: Backend): Promise<number> {
  let overlapped = 0;
  for (let round = 0; round < ROUNDS; round++) {
    const queue = `q${round}`;
    const groupOf = await fillGroups(stores[0]!, queue);
    const before = backend.transactions?.();
    const calls = await Promise.all(
      stores.flatMap((s, i) =>
        [0, 1].map(async (k) => {
          const start = performance.now();
          const res = await s.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${round}-${i}-${k}`, leaseExpiresAt: T + 60_000, now: T });
          return { leased: res ? [res.job.id] : [], start, end: performance.now() };
        }),
      ),
    );
    if (overlapping(calls)) overlapped++;
    expectTurns(round, calls.flatMap((c) => c.leased), groupOf);
    if (before !== undefined) expect({ round, transactions: backend.transactions!() - before }).toEqual({ round, transactions: calls.length });
  }
  if (backend.concurrent) expect(overlapped).toBeGreaterThan(0);
  return overlapped;
}
