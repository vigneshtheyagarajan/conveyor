// The built-in Worker and the worker registry, on SQLite and PostgreSQL (PGlite), with real time
// and short intervals: it registers when it starts, heartbeats, claims the jobs its labels allow,
// and when an operator drains it, takes no new job, finishes those it runs and stops. It registers
// again when it finds it was marked stale; without a name or labels it doesn't register at all.
import { hostname } from "node:os";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";

async function until(check: () => boolean | Promise<boolean>, what: string, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`the built-in Worker and the registry: ${spec.name}`, () => {
    let h: StoreHarness;
    let conveyor: Conveyor;
    let broker: Broker;
    const workers: Worker[] = [];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      conveyor = new Conveyor({ store: h.store, config: { heartbeatMs: 20, leaseMs: 5_000 } });
      await conveyor.init();
      broker = new Broker(conveyor);
    });
    afterEach(async () => {
      for (const w of workers.splice(0)) await w.stop();
      await h.cleanup();
    });

    /** A worker whose "slow" jobs run until `release()`; "quick" jobs return at once. */
    function worker(options: Partial<ConstructorParameters<typeof Worker>[1]> = {}) {
      let release!: () => void;
      const gate = new Promise<void>((r) => (release = r));
      const handlers = new HandlerRegistry()
        .register("slow", async () => {
          await gate;
          return "done";
        })
        .register("quick", async () => "quick");
      const w = new Worker(broker, { queues: ["q"], handlers, concurrency: 2, pollMs: 10, maxPollMs: 20, registryHeartbeatMs: 20, ...options });
      workers.push(w);
      return { w, release };
    }

    it("registers when it starts, heartbeats, and when drained takes no new job, finishes its jobs and stops", async () => {
      const gpu = await conveyor.enqueue({ queue: "q", name: "slow", requiredLabels: ["gpu"] });
      const plain = await conveyor.enqueue({ queue: "q", name: "slow" });
      const { w, release } = worker({ id: "w-test", name: "render box", labels: ["gpu"], version: "9.9.9" });
      w.start();
      await until(async () => (await conveyor.listWorkers()).items.length === 1 && w.status.running.length === 2, "registration and both claims");
      const registered = await conveyor.getWorker("w-test");
      expect(registered).toMatchObject({ state: "active", name: "render box", labels: ["gpu"], version: "9.9.9", host: hostname(), concurrency: 2, queues: ["q"] });
      expect((await conveyor.workerJobs("w-test")).map((j) => j.id).sort()).toEqual([gpu.id, plain.id].sort());
      // Heartbeats.
      await until(async () => (await conveyor.getWorker("w-test")).lastHeartbeatAt > registered.lastHeartbeatAt, "a heartbeat");

      await conveyor.drainWorker("w-test", { timeoutMs: 60_000 });
      await until(() => w.status.state === "draining", "the worker to hear it is draining");
      // No new job, while the two it runs go on.
      const later = await conveyor.enqueue({ queue: "q", name: "quick" });
      await new Promise((r) => setTimeout(r, 100));
      expect((await conveyor.getJob(later.id)).state).toBe("waiting");
      expect(w.status.running).toHaveLength(2);
      release();
      await w.done;
      expect(w.status.state).toBe("stopped");
      for (const id of [gpu.id, plain.id]) expect(await conveyor.getJob(id)).toMatchObject({ state: "completed", result: "done", workerId: "w-test" });
      expect((await conveyor.getJob(later.id)).state).toBe("waiting");
      // It heard of the drain and runs nothing: the sweep finds it has left.
      expect(await new Maintenance(conveyor).sweepWorkers()).toMatchObject({ left: 1, released: 0 });
      expect((await conveyor.getWorker("w-test")).state).toBe("left");
      await w.stop(); // stopping a drained worker is a no-op
    });

    it("registers again when it finds it was marked stale, and goes on claiming", async () => {
      const { w } = worker({ id: "w-test", labels: [] });
      w.start();
      await until(async () => (await conveyor.listWorkers()).items.length === 1, "registration");
      const first = await conveyor.getWorker("w-test");
      // Marked stale (as if its heartbeats had stopped for a while).
      await h.store.forTenant(conveyor.tenant).sweepWorkers({ now: Date.now() + 600_000, timeoutMs: 1_000, limit: 100 });
      expect((await conveyor.getWorker("w-test")).state).toBe("stale");
      await until(async () => {
        const now = await conveyor.getWorker("w-test");
        return now.state === "active" && now.registeredAt > first.registeredAt;
      }, "registering again");
      const job = await conveyor.enqueue({ queue: "q", name: "quick" });
      await until(async () => (await conveyor.getJob(job.id)).state === "completed", "a claim after registering again");
      expect(w.status.state).toBe("running");
    });

    it("refused at start (its tenant at maxWorkers), it claims only jobs requiring no labels, and registers once there is room", async () => {
      const { logger, records } = memoryLogger("warn");
      conveyor = new Conveyor({ store: h.store, logger, config: { heartbeatMs: 20, leaseMs: 5_000, maxWorkers: 1 } });
      broker = new Broker(conveyor);
      await conveyor.registerWorker({ id: "w-other", labels: [], queues: ["other"] });
      const labelled = await conveyor.enqueue({ queue: "q", name: "quick", requiredLabels: ["gpu"] });
      const plain = await conveyor.enqueue({ queue: "q", name: "quick" });
      const { w } = worker({ id: "w-test", labels: ["gpu"] });
      w.start();
      await until(async () => (await conveyor.getJob(plain.id)).state === "completed", "the job requiring no labels");
      await until(() => records.some((r) => r.msg === "could not register; trying again at the next heartbeat"), "the refusal logged");
      expect(records.find((r) => r.msg === "could not register; trying again at the next heartbeat")).toMatchObject({ level: "error", workerId: "w-test", err: { name: "QuotaExceededError" } });
      // Unregistered, it has no labels: the labelled job waits.
      await new Promise((r) => setTimeout(r, 60));
      expect((await conveyor.getJob(labelled.id)).state).toBe("waiting");
      expect((await conveyor.listWorkers()).items.map((w) => w.id)).toEqual(["w-other"]);
      // The other worker goes stale (it holds no slot then): the next heartbeat registers, and the job runs.
      await h.store.forTenant(conveyor.tenant).sweepWorkers({ now: Date.now() + 600_000, timeoutMs: 1_000, limit: 100 });
      await until(async () => (await conveyor.getJob(labelled.id)).state === "completed", "the labelled job, once registered");
      expect(await conveyor.getWorker("w-test")).toMatchObject({ state: "active", labels: ["gpu"] });
      expect(w.status.state).toBe("running");
    });

    it("a registry heartbeat that fails for another reason (the database) is logged, and the next one goes on: it doesn't register again", async () => {
      const { logger, records } = memoryLogger("warn");
      conveyor = new Conveyor({ store: h.store, logger, config: { heartbeatMs: 20, leaseMs: 5_000 } });
      broker = new Broker(conveyor);
      const { w } = worker({ id: "w-test", labels: ["gpu"] });
      w.start();
      await until(async () => (await conveyor.listWorkers()).items.length === 1, "registration");
      const first = await conveyor.getWorker("w-test");
      const spy = vi.spyOn(conveyor, "heartbeatWorker").mockRejectedValueOnce(new Error("connection lost"));
      await until(() => records.some((r) => r.msg === "registry heartbeat failed"), "the failure logged");
      expect(records.find((r) => r.msg === "registry heartbeat failed")).toMatchObject({ level: "error", err: { message: "connection lost" } });
      const failedAt = Date.now();
      await until(async () => (await conveyor.getWorker("w-test")).lastHeartbeatAt >= failedAt, "a heartbeat after the failure");
      spy.mockRestore();
      // The same registration: not registered again, and nothing warned about registering.
      expect((await conveyor.getWorker("w-test")).registeredAt).toBe(first.registeredAt);
      expect(records.filter((r) => String(r.msg).includes("registering again"))).toEqual([]);
      expect(w.status.state).toBe("running");
    });

    it("refuses at construction what the registry would refuse: a bad label, a name too long, a bad registry heartbeat", () => {
      expect(() => worker({ labels: ["GPU"] })).toThrow('invalid label "GPU" in labels');
      expect(() => worker({ name: "n".repeat(201) })).toThrow("worker name must be 1-200 characters");
      expect(() => worker({ name: "box", registryHeartbeatMs: 0 })).toThrow("registryHeartbeatMs must be an integer from 1 to");
      // Without a name or labels nothing is checked against the registry (it doesn't register).
      expect(worker({ registryHeartbeatMs: 0 }).w.status.registered).toBe(false);
    });

    it("without a name or labels, doesn't register, and works as before (an unregistered worker's claims)", async () => {
      const { w } = worker({ id: "w-plain" });
      const job = await conveyor.enqueue({ queue: "q", name: "quick" });
      const labelled = await conveyor.enqueue({ queue: "q", name: "quick", requiredLabels: ["gpu"] });
      w.start();
      await until(async () => (await conveyor.getJob(job.id)).state === "completed", "the job");
      expect(w.status.registered).toBe(false);
      expect((await conveyor.listWorkers()).items).toEqual([]);
      // It has no labels: a job that requires some is not for it.
      await new Promise((r) => setTimeout(r, 60));
      expect((await conveyor.getJob(labelled.id)).state).toBe("waiting");
      await w.stop();
      expect(w.status.state).toBe("stopped");
      await w.done;
    });
  });
}
