// Cluster-wide rate limits (docs/fairness.md): a queue's token bucket is in the database, so every
// connection and process claiming from the queue shares one: brokers of two processes, and
// several connections claiming at once. Runs on SQLite, on PostgreSQL in PGlite, and on a real
// PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set. What the bucket does with one
// connection is in the fairness contract (fairness-contract.ts).
//
// "Several connections at once": see test/claim-backends.ts (threads on SQLite, jittered pools on
// the server; on PGlite the claims run one after another, which checks the arithmetic, not the
// locking).
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { claimThreads, overlapping, pgliteBackend, serverBackend, sqliteBackend } from "../claim-backends.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

/** Rounds of the tests with claims at once. */
const ROUNDS = 5;

const backends = [sqliteBackend(), pgliteBackend(), ...(TEST_DATABASE_URL ? [serverBackend(TEST_DATABASE_URL)] : [])];

for (const backend of backends) {
  describe(`cluster-wide rate limits: ${backend.name}`, () => {
    beforeAll(async () => {
      await backend.prepare?.();
    }, 60_000);
    afterAll(async () => {
      await backend.teardown?.();
    });
    afterEach(async () => {
      await backend.cleanup();
    });

    let n = 0;
    /** One claim of `queues` at `now` (a new lease token each time). */
    const claim = (t: TenantStore, now: number, queues = ["q"]) => t.claimNext({ queues, workerId: "w", leaseToken: `lt-${++n}`, leaseExpiresAt: now + 60_000, now });
    const fill = async (t: TenantStore, queue: string, count: number) => {
      for (let i = 0; i < count; i++) await t.insertJob(makeJob({ queue, tenantId: t.tenantId }));
    };

    it("brokers of two processes share the limit (no bucket per process)", async () => {
      const stores = await backend.open(2);
      const clock = new ManualClock(T);
      const [a, b] = stores.map((store) => new Conveyor({ store, clock, config: { leaseMs: 60_000 } }));
      const [brokerA, brokerB] = [new Broker(a!), new Broker(b!)];
      await a!.updateQueue("q", { rateLimitMax: 3, rateLimitIntervalMs: 60_000 });
      for (let i = 0; i < 6; i++) await a!.enqueue({ queue: "q", name: "x" });
      expect(await brokerA.claim(["q"], "wa")).toBeDefined();
      expect(await brokerA.claim(["q"], "wa")).toBeDefined();
      expect(await brokerB.claim(["q"], "wb")).toBeDefined();
      expect(await brokerB.claim(["q"], "wb")).toBeUndefined();
      expect(await brokerA.claim(["q"], "wa")).toBeUndefined();
      clock.advance(20_000); // one token
      expect(await brokerB.claim(["q"], "wb")).toBeDefined();
      expect(await brokerA.claim(["q"], "wa")).toBeUndefined();
    });

    if (backend.name !== "SQLite") {
      it("claims from several connections at once take no more tokens than the bucket holds", async () => {
        const stores = await backend.open(4);
        const setup = stores[0]!.forTenant(DEFAULT_TENANT);
        let overlapped = 0;
        for (let round = 0; round < ROUNDS; round++) {
          const queue = `q${round}`;
          await setup.updateQueue(queue, { rateLimitMax: 3, rateLimitIntervalMs: 60_000 }, T);
          await fill(setup, queue, 10);
          // Two claims per connection, eight in all, for 3 tokens; then 20 s later, for 1.
          for (const [at, tokens] of [[T, 3], [T + 20_000, 1]] as const) {
            const calls = await Promise.all(
              stores.flatMap((s) =>
                [0, 1].map(async () => {
                  const start = performance.now();
                  const res = await claim(s.forTenant(DEFAULT_TENANT), at, [queue]);
                  return { id: res?.job.id, start, end: performance.now() };
                }),
              ),
            );
            if (overlapping(calls)) overlapped++;
            const leased = calls.map((c) => c.id).filter(Boolean);
            expect({ round, at: at - T, leased: leased.length, distinct: new Set(leased).size }).toEqual({ round, at: at - T, leased: tokens, distinct: tokens });
          }
          expect(await setup.countActive(queue)).toBe(4);
        }
        if (backend.concurrent) expect(overlapped).toBeGreaterThan(0);
      }, 60_000);
    } else {
      describe("several connections at once (one thread each)", () => {
        const threads = claimThreads(4);
        beforeAll(() => threads.start(), 60_000);
        afterAll(() => threads.stop());

        it("claims from several connections at once take no more tokens than the bucket holds", async () => {
          const setup = threads.store.forTenant(DEFAULT_TENANT);
          let overlapped = 0;
          for (let r = 0; r < ROUNDS; r++) {
            const queue = `q${r}`;
            await setup.updateQueue(queue, { rateLimitMax: 3, rateLimitIntervalMs: 60_000 }, T);
            await fill(setup, queue, 10);
            for (const [at, tokens] of [[T, 3], [T + 20_000, 1]] as const) {
              const calls = await threads.claimAtOnce(queue, at);
              if (overlapping(calls)) overlapped++;
              const leased = calls.flatMap((c) => c.leased);
              expect({ r, at: at - T, leased: leased.length, distinct: new Set(leased).size }).toEqual({ r, at: at - T, leased: tokens, distinct: tokens });
            }
            expect(await setup.countActive(queue)).toBe(4);
          }
          expect(overlapped).toBeGreaterThan(0);
        }, 60_000);
      });
    }
  });
}
