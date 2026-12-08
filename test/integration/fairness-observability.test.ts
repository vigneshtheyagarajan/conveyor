// The fairness features in the audit log, the event log and /metrics (docs/fairness.md): what a
// queue.update changed; the group on job events, webhook bodies and stream messages (only when a
// job has one); the aged flag on job.claimed; and the claim metrics: aged claims folded from the
// event log; throttled claims and passed-over groups counted in memory by each process and written
// every few seconds (ClaimStatsFlusher). On SQLite and PostgreSQL (PGlite); the claim metrics under
// claims at once also on a real server.
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { streamEventData } from "../../src/api/event-stream.js";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { deliveryBody } from "../../src/webhooks/dispatcher.js";
import { flushClaimStats } from "../../src/metrics/claim-stats.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { raw } from "../raw-sql.js";
import { tenantId } from "../../src/core/tenant.js";
import { pgliteBackend, serverBackend, sqliteBackend, type Backend } from "../claim-backends.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const MINUTE = 60_000;
const ACME = tenantId("acme");

/** A Conveyor and a Broker on `store`, at T. */
function conveyorOn(store: Store) {
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store, clock, config: { leaseMs: 60 * MINUTE } });
  return { clock, conveyor, broker: new Broker(conveyor) };
}

/** This tenant's events, sequenced first where positions are given after commit (PostgreSQL). */
async function events(store: Store) {
  if (!store.positionsOnInsert) await store.sequenceEvents(10_000);
  return store.forTenant(DEFAULT_TENANT).listEvents({ limit: 500 });
}

/** One line of /metrics, by its start. */
const line = (text: string, start: string) => text.split("\n").find((l) => l.startsWith(start));

for (const backend of [sqliteBackend(), pgliteBackend()]) {
  describe(`fairness in audit, events and metrics: ${backend.name}`, () => {
    beforeAll(async () => {
      await backend.prepare?.();
    }, 60_000);
    afterAll(async () => {
      await backend.teardown?.();
    });
    afterEach(async () => {
      await backend.cleanup();
    });

    it("a queue.update audit entry shows the old and new value of each setting it changed; claims write no entry", async () => {
      const [store] = await backend.open(1);
      const { conveyor, broker } = conveyorOn(store!);
      await conveyor.updateQueue("q", { groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: 1000, rateLimitMax: 10, rateLimitIntervalMs: 1000, agingMs: MINUTE });
      await conveyor.updateQueue("q", { groupConcurrency: 0, agingMs: 2 * MINUTE, rateLimitMax: 10 });
      await conveyor.pause("q");
      await conveyor.resume("q");
      await conveyor.enqueue({ queue: "q", name: "x", group: "a" });
      await broker.claim(["q"], "w");
      const audit = (await store!.forTenant(DEFAULT_TENANT).listAudit({ limit: 10 })).items.reverse();
      expect(audit.map((e) => ({ action: e.action, ...(e.changes ? { changes: e.changes } : {}) }))).toEqual([
        {
          action: "queue.update",
          changes: {
            groupConcurrency: { from: null, to: 2 },
            groupRateLimitMax: { from: null, to: 5 },
            groupRateLimitIntervalMs: { from: null, to: 1000 },
            rateLimitMax: { from: 0, to: 10 },
            rateLimitIntervalMs: { from: 0, to: 1000 },
            agingMs: { from: null, to: MINUTE },
          },
        },
        // rateLimitMax was given again, unchanged: not listed.
        { action: "queue.update", changes: { groupConcurrency: { from: 2, to: null }, agingMs: { from: MINUTE, to: 2 * MINUTE } } },
        { action: "queue.pause" },
        { action: "queue.resume" },
      ]);
    });

    it("job events, webhook bodies and stream messages carry the group when a job has one, and nothing extra when it doesn't", async () => {
      const [store] = await backend.open(1);
      const { conveyor } = conveyorOn(store!);
      const grouped = await conveyor.enqueue({ queue: "q", name: "x", group: "acme" });
      const plain = await conveyor.enqueue({ queue: "q", name: "x" });
      const enqueued = (await events(store!)).filter((e) => e.type === "job.enqueued");
      const of = (id: string) => enqueued.find((e) => e.jobId === id)!;
      expect((of(grouped.id).data as { job: { group?: string } }).job.group).toBe("acme");
      expect("group" in (of(plain.id).data as { job: object }).job).toBe(false);
      expect(JSON.parse(deliveryBody(of(grouped.id), new Map())).data.group).toBe("acme");
      expect("group" in JSON.parse(deliveryBody(of(plain.id), new Map())).data).toBe(false);
      expect((streamEventData(of(grouped.id)).data as { job: { group?: string } }).job.group).toBe("acme");
      expect("group" in (streamEventData(of(plain.id)).data as { job: object }).job).toBe(false);
    });

    it("job.claimed says aged only for a job taken because it had aged, and folds into conveyor_jobs_claimed_aged_total (no labels)", async () => {
      const [store] = await backend.open(1);
      const { clock, conveyor, broker } = conveyorOn(store!);
      await conveyor.updateQueue("q", { agingMs: MINUTE });
      await conveyor.enqueue({ queue: "q", name: "x", priority: -5, payload: "old" });
      clock.advance(MINUTE);
      await conveyor.enqueueBulk([{ queue: "q", name: "x", priority: 5, payload: "new" }]);
      await broker.claim(["q"], "w");
      await broker.claim(["q"], "w");
      const claimed = (await events(store!)).filter((e) => e.type === "job.claimed").map((e) => e.data as { aged?: boolean; job: { payload?: unknown } });
      expect(claimed.map((d) => d.aged ?? "-")).toEqual([true, "-"]);
      const text = await conveyorMetrics(conveyor).render();
      expect(line(text, "conveyor_jobs_claimed_aged_total")).toBe("conveyor_jobs_claimed_aged_total 1");
    });

    it("counts, in this process, claims throttled by a queue rate limit and groups passed over at their limits", async () => {
      const [store] = await backend.open(1);
      const { conveyor, broker } = conveyorOn(store!);
      await conveyor.updateQueue("metered", { rateLimitMax: 1, rateLimitIntervalMs: MINUTE });
      await broker.claim(["metered"], "w"); // empty: not throttled, nothing to hold back
      await conveyor.enqueueBulk([{ queue: "metered", name: "x" }, { queue: "metered", name: "x" }]);
      await broker.claim(["metered"], "w");
      await broker.claim(["metered"], "w"); // out of tokens, with a job due
      // Groups not served yet go first: a group at its limit is passed over once every group has had a turn.
      await conveyor.updateQueue("running", { groupConcurrency: 1 });
      await conveyor.enqueueBulk(["a", "a", "b", "b"].map((group) => ({ queue: "running", name: "x", group })));
      for (let i = 0; i < 3; i++) await broker.claim(["running"], "w"); // a, b, then both at their limit: passed over
      await conveyor.updateQueue("paced", { groupRateLimitMax: 1, groupRateLimitIntervalMs: MINUTE });
      await conveyor.enqueueBulk(["x", "x", "y"].map((group) => ({ queue: "paced", name: "x", group })));
      for (let i = 0; i < 3; i++) await broker.claim(["paced"], "w"); // x, y, then x out of tokens: passed over
      // Counted in memory, by tenant: nothing was written for these claims.
      expect(store!.claimStats.get(DEFAULT_TENANT)).toEqual({ throttled: 1, groupSkipped: { concurrency: 1, rate: 1 } });
      expect(await raw(store!, "SELECT count(*) AS n FROM {metric_samples} WHERE name LIKE 'conveyor_claims_%'")).toEqual([{ n: 0 }]);
      // A scrape writes this process's counts (and starts them again from 0), then shows them.
      for (let scrape = 0; scrape < 2; scrape++) {
        const text = await conveyorMetrics(conveyor).render();
        expect(line(text, "conveyor_claims_throttled_total")).toBe("conveyor_claims_throttled_total 1");
        expect(line(text, 'conveyor_claims_group_skipped_total{reason="concurrency"}')).toBe('conveyor_claims_group_skipped_total{reason="concurrency"} 1');
        expect(line(text, 'conveyor_claims_group_skipped_total{reason="rate"}')).toBe('conveyor_claims_group_skipped_total{reason="rate"} 1');
        expect(store!.claimStats.size).toBe(0);
      }
      // Another tenant's /metrics doesn't show them.
      await store!.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: T, updatedAt: T });
      expect(await conveyorMetrics(await conveyor.forTenant(ACME), { global: false }).render()).not.toMatch(/^conveyor_claims_throttled_total /m);
    });

    it("a worker process's claim counts reach every serve's /metrics: written every few seconds and when it stops, never per claim", async () => {
      const [serveStore, workerStore] = await backend.open(2);
      const serve = conveyorOn(serveStore!);
      const worker = conveyorOn(workerStore!);
      await worker.conveyor.updateQueue("metered", { rateLimitMax: 1, rateLimitIntervalMs: MINUTE });
      await worker.conveyor.enqueueBulk([{ queue: "metered", name: "x" }, { queue: "metered", name: "x" }]);
      await worker.broker.claim(["metered"], "w");
      await worker.broker.claim(["metered"], "w"); // throttled, in the worker process
      expect(line(await conveyorMetrics(serve.conveyor).render(), "conveyor_claims_throttled_total")).toBeUndefined();
      // The worker process's Worker writes its counts every few seconds (ClaimStatsFlusher), and on stop.
      const w = new Worker(worker.broker, { queues: ["idle"], handlers: new HandlerRegistry() });
      w.start();
      await w.stop();
      expect(line(await conveyorMetrics(serve.conveyor).render(), "conveyor_claims_throttled_total")).toBe("conveyor_claims_throttled_total 1");
    });

    if (backend.name !== "SQLite") {
      it("claims at once: throttled claims and aged claims add up to what one process would count", async () => {
        await claimMetricsAtOnce(await backend.open(4), backend);
      }, 60_000);
    }
  });
}

describe.runIf(TEST_DATABASE_URL)("fairness metrics: PostgreSQL (server), claims from several connections at once", () => {
  const backend = TEST_DATABASE_URL ? serverBackend(TEST_DATABASE_URL) : undefined;
  beforeAll(async () => {
    await backend!.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await backend!.cleanup();
    await backend!.teardown?.();
  });

  it("throttled claims and aged claims add up to what one process would count", async () => {
    await claimMetricsAtOnce(await backend!.open(4), backend!);
  }, 60_000);
});

/**
 * Eight claims at once from four stores ("processes"): on a queue with a rate limit of 3, three
 * jobs are leased and the five other claims are throttled, counted once each across the stores;
 * on a queue with aging, the four aged jobs are taken, and the metrics fold counts four aged claims.
 */
async function claimMetricsAtOnce(stores: Store[], backend: Backend): Promise<void> {
  const t = stores[0]!.forTenant(DEFAULT_TENANT);
  await t.updateQueue("metered", { rateLimitMax: 3, rateLimitIntervalMs: MINUTE }, T);
  await t.updateQueue("aging", { agingMs: MINUTE }, T);
  for (let i = 0; i < 8; i++) await t.insertJob(makeJob({ queue: "metered" }));
  for (let i = 0; i < 4; i++) await t.insertJob(makeJob({ queue: "aging", runAt: T - 2 * MINUTE, createdAt: T - 2 * MINUTE }));
  for (let i = 0; i < 8; i++) await t.insertJob(makeJob({ queue: "aging", priority: 5 }));
  const claimAll = (queue: string) =>
    Promise.all(stores.flatMap((s, i) => [0, 1].map((k) => s.forTenant(DEFAULT_TENANT).claimNext({ queues: [queue], workerId: `w${i}`, leaseToken: `${queue}-${i}-${k}`, leaseExpiresAt: T + MINUTE, now: T }))));
  const metered = await claimAll("metered");
  const throttled = stores.reduce((n, s) => n + (s.claimStats.get(DEFAULT_TENANT)?.throttled ?? 0), 0);
  expect({ leased: metered.filter(Boolean).length, throttled }).toEqual({ leased: 3, throttled: 5 });
  await claimAll("aging");
  // Each "process" writes its counts (as its flusher does); any one of them shows the total.
  for (const s of stores) await flushClaimStats(s);
  if (!stores[0]!.positionsOnInsert) await stores[0]!.sequenceEvents(10_000);
  const { conveyor } = conveyorOn(stores[3]!);
  const text = await conveyorMetrics(conveyor).render();
  expect({ backend: backend.name, aged: line(text, "conveyor_jobs_claimed_aged_total"), throttled: line(text, "conveyor_claims_throttled_total") }).toEqual({
    backend: backend.name,
    aged: "conveyor_jobs_claimed_aged_total 4",
    throttled: "conveyor_claims_throttled_total 5",
  });
}
