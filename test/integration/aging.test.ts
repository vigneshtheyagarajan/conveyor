// Priority aging with several connections claiming at once (docs/fairness.md, "Priority aging"):
// they take the jobs one process would. What aging does with one connection is in the fairness
// contract (fairness-contract.ts), which every backend runs. Fake time throughout.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Store } from "../../src/storage/store.js";
import { claimThreads, overlapping, pgliteBackend, serverBackend, type Backend } from "../claim-backends.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const MINUTE = 60_000;
const ROUNDS = 2;

describe("priority aging: PostgreSQL (PGlite), several stores", () => {
  // PGlite has one connection: these claims run one after another (the logic, not the locking).
  const backend = pgliteBackend();
  beforeAll(async () => {
    await backend.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend.cleanup();
    await backend.teardown?.();
  });

  it("claims from several connections at once take the same jobs one process would", async () => {
    await claimAtOnceOnStores(await backend.open(4), backend);
  }, 60_000);
});

describe("priority aging: SQLite, several connections at once (one thread each)", () => {
  const threads = claimThreads(4);
  beforeAll(() => threads.start(), 60_000);
  afterAll(() => threads.stop());

  it("claims from several connections at once take the same jobs one process would", async () => {
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `q${round}`;
      const expected = await fill(threads.store, queue);
      const calls = await threads.claimAtOnce(queue, T, 2);
      if (overlapping(calls)) overlapped++;
      expect({ round, leased: calls.flatMap((c) => c.leased).sort() }).toEqual({ round, leased: expected });
    }
    expect(overlapped).toBeGreaterThan(0);
  }, 60_000);
});

describe.runIf(TEST_DATABASE_URL)("priority aging: PostgreSQL (server), several connections at once", () => {
  const backend = TEST_DATABASE_URL ? serverBackend(TEST_DATABASE_URL) : undefined;
  beforeAll(async () => {
    await backend!.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend!.cleanup();
    await backend!.teardown?.();
  });

  it("claims from several connections at once take the same jobs one process would", async () => {
    expect(await claimAtOnceOnStores(await backend!.open(4), backend!)).toBeGreaterThan(0);
  }, 60_000);
});

/**
 * A queue with aging (one minute) and, at T, four jobs aged (priority 0, ready two minutes ago)
 * and eight fresh ones (priority 5). Eight claims one after another take the four aged jobs and
 * the first four fresh ones: those ids, sorted.
 */
async function fill(store: Store, queue: string): Promise<string[]> {
  const t = store.forTenant(DEFAULT_TENANT);
  await t.updateQueue(queue, { agingMs: MINUTE }, T);
  const aged = Array.from({ length: 4 }, () => makeJob({ queue, runAt: T - 2 * MINUTE, createdAt: T - 2 * MINUTE }));
  const fresh = Array.from({ length: 8 }, () => makeJob({ queue, priority: 5 }));
  for (const j of [...aged, ...fresh]) await t.insertJob(j);
  return [...aged, ...fresh.slice(0, 4)].map((j) => j.id).sort();
}

/**
 * ROUNDS rounds of two claims per store at once (stores: connections on one database): each
 * takes exactly the jobs eight claims in a row would. Where transactions are counted, one per
 * claim. The rounds in which claims overlapped.
 */
async function claimAtOnceOnStores(stores: Store[], backend: Backend): Promise<number> {
  let overlapped = 0;
  for (let round = 0; round < ROUNDS; round++) {
    const queue = `q${round}`;
    const expected = await fill(stores[0]!, queue);
    const before = backend.transactions?.();
    const calls = await Promise.all(
      stores.flatMap((s, i) =>
        [0, 1].map(async (k) => {
          const start = performance.now();
          const res = await s.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}.${k}`, leaseToken: `${queue}-${i}-${k}`, leaseExpiresAt: T + MINUTE, now: T });
          return { leased: res ? [res.job.id] : [], start, end: performance.now() };
        }),
      ),
    );
    if (overlapping(calls)) overlapped++;
    expect({ round, leased: calls.flatMap((c) => c.leased).sort() }).toEqual({ round, leased: expected });
    if (before !== undefined) expect({ round, transactions: backend.transactions!() - before }).toEqual({ round, transactions: calls.length });
  }
  if (backend.concurrent) expect(overlapped).toBeGreaterThan(0);
  return overlapped;
}
