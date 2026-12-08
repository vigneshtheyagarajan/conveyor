// Per-group limits (docs/fairness.md, "Per-group limits") with several connections claiming at
// once, and a PostgreSQL-only case (a grouped job arriving after a claim's first look). What the
// limits do with one connection is in the fairness contract (fairness-contract.ts), which every
// backend runs. Fake time throughout.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { QueuePatch, Store } from "../../src/storage/store.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { claimThreads, overlapping, pgliteBackend, serverBackend, type Backend } from "../claim-backends.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = 2;

describe("per-group limits: PostgreSQL (PGlite), several stores", () => {
  // PGlite has one connection: these claims run one after another (the logic, not the locking).
  const backend = pgliteBackend();
  beforeAll(async () => {
    await backend.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend.cleanup();
    await backend.teardown?.();
  });

  it("claims from several connections at once never take a group past its limits", async () => {
    await claimAtOnceOnStores(await backend.open(4), backend);
  }, 60_000);
});

describe("per-group limits: PostgreSQL (PGlite), a grouped job that arrives after a claim's first look", () => {
  it("is still held to its group's limit: a queue with group limits always takes turns", async () => {
    const pg = await createPGlite();
    try {
      const store = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "late" });
      await store.migrate();
      const t = store.forTenant(DEFAULT_TENANT);
      await t.updateQueue("q", { groupConcurrency: 1 }, T);
      await t.insertJob(makeJob({ queue: "q", group: "a", state: "active", leaseToken: "held", leaseExpiresAt: T + 60_000, attempts: 1 }));
      const plain = makeJob({ queue: "q", priority: -10 });
      await t.insertJob(plain);
      // Right after the claim's first look (which saw no grouped job waiting), a's next job arrives, first in plain order.
      const late = makeJob({ queue: "q", group: "a", priority: 10 });
      const db = pgliteDb(pg, { shared: true });
      let injected = 0;
      const intercepted: Db = {
        ...db,
        query: async (sql, params) => {
          const res = await db.query(sql, params);
          if (sql.includes(" AS due") && injected++ === 0) await t.insertJob(late);
          return res as never;
        },
      };
      const claimed = await new PostgresStore({ db: intercepted, schema: "late" }).forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 60_000, now: T });
      expect({ injected, claimed: claimed?.job.id }).toEqual({ injected: 1, claimed: plain.id });
      expect((await t.getJob(late.id))?.state).toBe("waiting");
    } finally {
      await pg.close();
    }
  }, 60_000);
});

describe("per-group limits: SQLite, several connections at once (one thread each)", () => {
  const threads = claimThreads(4);
  beforeAll(() => threads.start(), 60_000);
  afterAll(() => threads.stop());

  it("claims from several connections at once never take a group past its limits", async () => {
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      for (const limit of LIMITS) {
        const queue = `${limit.name}-${round}`;
        const groupOf = await fillGroups(threads.store, queue, limit.patch);
        const calls = await threads.claimAtOnce(queue, T, 2);
        if (overlapping(calls)) overlapped++;
        expectLimited(round, limit, calls.flatMap((c) => c.leased), groupOf);
      }
    }
    expect(overlapped).toBeGreaterThan(0);
  }, 60_000);
});

describe.runIf(TEST_DATABASE_URL)("per-group limits: PostgreSQL (server), several connections at once", () => {
  const backend = TEST_DATABASE_URL ? serverBackend(TEST_DATABASE_URL) : undefined;
  beforeAll(async () => {
    await backend!.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend!.cleanup();
    await backend!.teardown?.();
  });

  it("claims from several connections at once never take a group past its limits", async () => {
    const stores = await backend!.open(4);
    expect(await claimAtOnceOnStores(stores, backend!)).toBeGreaterThan(0);
  }, 60_000);
});

/** The limits the rounds try: one job of a group at a time, or two claims of a group a minute. Eight claims for three groups of four jobs. */
const LIMITS = [
  { name: "concurrency", patch: { groupConcurrency: 1 } as QueuePatch, perGroup: 1 },
  { name: "rate", patch: { groupRateLimitMax: 2, groupRateLimitIntervalMs: 60_000 } as QueuePatch, perGroup: 2 },
];

/** Three groups of four jobs in `queue`, which gets `patch`; their groups by id. */
async function fillGroups(store: Store, queue: string, patch: QueuePatch): Promise<Map<string, string>> {
  const t = store.forTenant(DEFAULT_TENANT);
  await t.updateQueue(queue, patch, T);
  const groupOf = new Map<string, string>();
  for (const group of ["x", "y", "z"]) {
    for (let i = 0; i < 4; i++) {
      const job = makeJob({ queue, group });
      await t.insertJob(job);
      groupOf.set(job.id, group);
    }
  }
  return groupOf;
}

/** Eight claims at once leased `perGroup` different jobs of each group, no more. */
function expectLimited(round: number, limit: (typeof LIMITS)[number], leased: string[], groupOf: Map<string, string>): void {
  const perGroup: Record<string, number> = {};
  for (const id of leased) perGroup[groupOf.get(id)!] = (perGroup[groupOf.get(id)!] ?? 0) + 1;
  const n = limit.perGroup;
  expect({ round, limit: limit.name, distinct: new Set(leased).size, perGroup }).toEqual({ round, limit: limit.name, distinct: 3 * n, perGroup: { x: n, y: n, z: n } });
}

/**
 * ROUNDS rounds of both limits, two claims per store at once (stores: connections on one
 * database); the rounds in which claims overlapped. Where transactions are counted, each claim
 * takes exactly one (it waits for the queue's lock rather than starting again).
 */
async function claimAtOnceOnStores(stores: Store[], backend: Backend): Promise<number> {
  let overlapped = 0;
  for (let round = 0; round < ROUNDS; round++) {
    for (const limit of LIMITS) {
      const queue = `${limit.name}-${round}`;
      const groupOf = await fillGroups(stores[0]!, queue, limit.patch);
      const before = backend.transactions?.();
      const calls = await Promise.all(
        stores.flatMap((s, i) =>
          [0, 1].map(async (k) => {
            const start = performance.now();
            const res = await s.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${queue}-${i}-${k}`, leaseExpiresAt: T + 60_000, now: T });
            return { leased: res ? [res.job.id] : [], start, end: performance.now() };
          }),
        ),
      );
      if (overlapping(calls)) overlapped++;
      expectLimited(round, limit, calls.flatMap((c) => c.leased), groupOf);
      if (before !== undefined) expect({ round, limit: limit.name, transactions: backend.transactions!() - before }).toEqual({ round, limit: limit.name, transactions: calls.length });
    }
  }
  if (backend.concurrent) expect(overlapped).toBeGreaterThan(0);
  return overlapped;
}
