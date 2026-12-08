// The worker registry's metrics, on SQLite and PostgreSQL (PGlite), as /metrics renders them for
// a tenant: workers by state, unroutable jobs (bounded), and jobs the worker sweep took from their
// workers by reason. No worker's id, name or label is ever a label value.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { UNROUTABLE_SCAN } from "../../src/storage/shared.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`worker metrics: ${spec.name}`, () => {
    let h: StoreHarness;
    let conveyor: Conveyor;
    let clock: ManualClock;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      clock = new ManualClock(T);
      conveyor = new Conveyor({ store: h.store, clock, config: { leaseMs: 60_000, heartbeatMs: 100 } });
      await conveyor.init();
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** /metrics for the tenant, the event log sequenced first (PostgreSQL) so it folds everything. */
    async function scrape(): Promise<string> {
      await h.store.sequenceEvents(10_000);
      return conveyorMetrics(conveyor).render();
    }
    const series = (text: string, name: string) => text.split("\n").filter((l) => l.startsWith(`${name}{`) || l.startsWith(`${name} `));

    it("conveyor_workers: registered workers by state, every state listed", async () => {
      expect(series(await scrape(), "conveyor_workers")).toEqual([
        'conveyor_workers{state="active"} 0',
        'conveyor_workers{state="draining"} 0',
        'conveyor_workers{state="stale"} 0',
        'conveyor_workers{state="left"} 0',
      ]);
      for (const id of ["w1", "w2", "w3", "w4"]) await conveyor.registerWorker({ id, labels: [], queues: ["q"] });
      await conveyor.drainWorker("w2");
      await conveyor.drainWorker("w3");
      clock.advance(1);
      await conveyor.heartbeatWorker("w1");
      await conveyor.heartbeatWorker("w3");
      await new Maintenance(conveyor).sweepWorkers(); // w3 has left (heard of its drain, running nothing)
      clock.advance(conveyor.config.workerTimeoutMs);
      await conveyor.heartbeatWorker("w1");
      await new Maintenance(conveyor).sweepWorkers(); // w2 (no heartbeat since) and w4 are stale
      expect(series(await scrape(), "conveyor_workers")).toEqual([
        'conveyor_workers{state="active"} 1',
        'conveyor_workers{state="draining"} 0',
        'conveyor_workers{state="stale"} 2',
        'conveyor_workers{state="left"} 1',
      ]);
    });

    it(`conveyor_unroutable_jobs: waiting jobs no active worker can run, among the ${UNROUTABLE_SCAN} newest that require labels`, async () => {
      expect(series(await scrape(), "conveyor_unroutable_jobs")).toEqual(["conveyor_unroutable_jobs 0"]);
      await conveyor.registerWorker({ id: "w-gpu", labels: ["gpu"], queues: ["q"] });
      await conveyor.enqueue({ queue: "q", name: "x", requiredLabels: ["gpu"] });
      await conveyor.enqueue({ queue: "q", name: "x", requiredLabels: ["arm"] });
      await conveyor.enqueue({ queue: "q", name: "x", requiredLabels: ["gpu", "arm"] });
      await conveyor.enqueue({ queue: "q", name: "x" });
      expect(series(await scrape(), "conveyor_unroutable_jobs")).toEqual(["conveyor_unroutable_jobs 2"]);
      await conveyor.registerWorker({ id: "w-arm", labels: ["arm", "gpu"], queues: ["q"] });
      expect(series(await scrape(), "conveyor_unroutable_jobs")).toEqual(["conveyor_unroutable_jobs 0"]);
      // Bounded: only the newest labelled waiting jobs are looked at (and never the jobs table itself).
      expect(await conveyor.store.countUnroutableJobs(1)).toBe(0);
      await conveyor.drainWorker("w-arm");
      expect(await conveyor.store.countUnroutableJobs(1)).toBe(1);
      expect(await conveyor.store.countUnroutableJobs(10)).toBe(2);
    });

    it("conveyor_worker_jobs_released_total: jobs the sweep took from stale or drained workers, by queue and reason", async () => {
      const broker = new Broker(conveyor, { random: () => 0.5 });
      await conveyor.registerWorker({ id: "w-stale", labels: [], queues: ["a"] });
      await conveyor.registerWorker({ id: "w-drained", labels: [], queues: ["b"] });
      await conveyor.enqueue({ queue: "a", name: "x" });
      await conveyor.enqueue({ queue: "a", name: "x", maxAttempts: 1 }); // out of attempts: dead, still counted
      await conveyor.enqueue({ queue: "b", name: "x" });
      await broker.claim(["a"], "w-stale");
      await broker.claim(["a"], "w-stale");
      await broker.claim(["b"], "w-drained");
      await conveyor.drainWorker("w-drained", { timeoutMs: 10 });
      clock.advance(11);
      await conveyor.heartbeatWorker("w-drained");
      await new Maintenance(conveyor).sweepWorkers(); // the drain deadline passed
      clock.advance(conveyor.config.workerTimeoutMs + 1);
      await new Maintenance(conveyor).sweepWorkers(); // w-stale is stale
      // A worker's own hand-back (a release without a reason) isn't counted.
      await conveyor.registerWorker({ id: "w-ok", labels: [], queues: ["c"] });
      await conveyor.enqueue({ queue: "c", name: "x" });
      const lease = (await broker.claim(["c"], "w-ok"))!;
      await broker.release(lease.job.id, lease.token);
      expect(series(await scrape(), "conveyor_worker_jobs_released_total").sort()).toEqual([
        'conveyor_worker_jobs_released_total{queue="a",reason="worker_stale"} 2',
        'conveyor_worker_jobs_released_total{queue="b",reason="drain_deadline"} 1',
      ]);
    });

    it("no worker's id, name or label is ever a label value", async () => {
      const secret = { id: "worker-id-7f3a", name: "Name-Of-Worker-9c2", label: "label-value-b41=x" };
      const broker = new Broker(conveyor, { random: () => 0.5 });
      await conveyor.registerWorker({ id: secret.id, labels: [secret.label], queues: ["q"], name: secret.name, host: "host-d00d" });
      await conveyor.enqueue({ queue: "q", name: "x", requiredLabels: [secret.label] });
      await conveyor.enqueue({ queue: "q", name: "x", requiredLabels: ["other-label-55"] });
      await broker.claim(["q"], secret.id);
      await conveyor.drainWorker(secret.id, { timeoutMs: 1 });
      clock.advance(2);
      await new Maintenance(conveyor).sweepWorkers();
      const text = await scrape();
      expect(series(text, "conveyor_worker_jobs_released_total")).toHaveLength(1);
      for (const value of [secret.id, secret.name, secret.label, "label-value", "other-label-55", "host-d00d"]) expect(text).not.toContain(value);
      // And the worker metrics' labels are only these.
      const labelNames = new Set<string>();
      for (const line of text.split("\n").filter((l) => /^conveyor_(workers|unroutable_jobs|worker_jobs_released_total)\b/.test(l))) {
        for (const m of line.matchAll(/(\w+)="/g)) labelNames.add(m[1]!);
      }
      expect([...labelNames].sort()).toEqual(["queue", "reason", "state"]);
    });
  });
}
