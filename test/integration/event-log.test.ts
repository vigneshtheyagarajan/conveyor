// The EventBus and the event log can't disagree: Conveyor, Broker, Maintenance and Scheduler
// publish exactly the events each store call recorded (and returned), after it returned. One
// scenario goes through every path that changes jobs or queues, on each backend, and the bus
// must have carried exactly what the log holds, in the same order.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ALL_EVENTS, type EventName } from "../../src/core/events.js";
import type { BatchFinish, BatchRetried, FlowOutcome, GroupLimit, Job, WorkerRecord } from "../../src/core/types.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { Store, StoredEvent } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, sqliteFileSpec, type StoreSpec } from "../store-specs.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

/** [event, the job / queue / flow it is about (schedule.fired: schedule and job)] */
type Entry = [string, ...string[]];

function fromBus(event: EventName, args: unknown[]): Entry {
  if (event.startsWith("queue.")) return [event, args[0] as string];
  if (event === "schedule.fired") return [event, args[0] as string, args[1] as string];
  if (event === "flow.completed" || event === "flow.failed") return [event, (args[0] as FlowOutcome).flowId];
  if (event === "batch.completed" || event === "batch.failed" || event === "batch.cancelled" || event === "batch.retried") return [event, (args[0] as BatchFinish | BatchRetried).batchId];
  if (event.startsWith("worker.")) return [event, (args[0] as WorkerRecord).id];
  if (event === "group.limit_set" || event === "group.limit_removed") {
    const l = args[0] as GroupLimit;
    return [event, l.queue, l.concurrencyKey, String(l.limit), String(args[1] ?? "")];
  }
  if (event === "tenant.log_caps") return [event, args[0] as string];
  return [event, (args[0] as Job).id];
}

function fromLog(e: StoredEvent): Entry {
  if (e.type.startsWith("queue.")) return [e.type, e.queue!];
  if (e.type === "schedule.fired") return [e.type, (e.data as { scheduleId: string }).scheduleId, e.jobId!];
  if (e.type.startsWith("flow.")) return [e.type, e.flowId!];
  if (e.type.startsWith("batch.")) return [e.type, (e.data as { batchId: string }).batchId];
  if (e.type.startsWith("worker.")) return [e.type, (e.data as { workerId: string }).workerId];
  if (e.type.startsWith("group.")) {
    const d = e.data as { queue: string; concurrencyKey: string; limit: number | null; previousLimit: number | null };
    // Removed: the bus has the limit removed; the log has it as the previous one.
    return e.type === "group.limit_removed"
      ? [e.type, d.queue, d.concurrencyKey, String(d.previousLimit), ""]
      : [e.type, d.queue, d.concurrencyKey, String(d.limit), String(d.previousLimit ?? "")];
  }
  if (e.type === "tenant.log_caps") return [e.type, (e.data as { tenantId: string }).tenantId];
  return [e.type, e.jobId!];
}

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`the EventBus carries exactly what the event log holds: ${spec.name}`, () => {
    let store: Store;
    let cleanup: () => Promise<void>;

    beforeAll(async () => {
      await spec.prepare?.();
      ({ store, cleanup } = await spec.create());
    }, 120_000);
    afterAll(async () => {
      await cleanup();
      await spec.teardown?.();
    });

    it("through every path: enqueue, flows, claims, completion, failure, retry, dead, cancel, the reaper, release, promotion, schedules, queues, circuit breakers, verdicts, tags, the sweep, the worker registry, a tenant's job log caps", async () => {
      const clock = new ManualClock(T);
      const conveyor = new Conveyor({ store, clock, config: { leaseMs: 1000, heartbeatMs: 100 } });
      await conveyor.init();
      const broker = new Broker(conveyor, { random: () => 0.5 });
      const maintenance = new Maintenance(conveyor, { random: () => 0.5 });
      const scheduler = new Scheduler(conveyor);
      const bus: Entry[] = [];
      let progress = 0;
      conveyor.events.onAny((event, ...args) => {
        if (event === "job.progress") progress++;
        else bus.push(fromBus(event, args));
      });
      const claim = async (queue: string) => (await broker.claim([queue], "w"))!;

      // Queues.
      await conveyor.pause("paused");
      await conveyor.updateQueue("paused", { concurrency: 2 });
      await conveyor.resume("paused");
      // A change of hours that closes the queue now, and one that opens it again.
      await conveyor.updateQueue("timed", { hours: { blackouts: [{ start: conveyor.clock.now() - 60_000, end: conveyor.clock.now() + 3_600_000 }] } });
      await conveyor.updateQueue("timed", { hours: null });

      // Enqueue, a dependent, completion releasing it; progress stays off the log.
      const a = await conveyor.enqueue({ queue: "q", name: "a" });
      const b = await conveyor.enqueue({ queue: "q", name: "b", dependsOn: [a.id] });
      let lease = await claim("q");
      await broker.progress(a.id, lease.token, 0.5);
      await broker.complete(a.id, lease.token, { ok: 1 });

      // A failed attempt, promotion, a release, completion.
      lease = await claim("q");
      await broker.fail(b.id, lease.token, "once", { retryInMs: 10 });
      clock.advance(10);
      await maintenance.promote();
      lease = await claim("q");
      await broker.release(b.id, lease.token);
      lease = await claim("q");
      await broker.complete(b.id, lease.token);

      // Dead with a cascade, retried (bringing the dependent back), then cancelled with it.
      const c = await conveyor.enqueue({ queue: "c", name: "c", maxAttempts: 1 });
      const c2 = await conveyor.enqueue({ queue: "c", name: "c2", dependsOn: [c.id] });
      lease = await claim("c");
      await broker.fail(c.id, lease.token, "boom");
      await conveyor.retry(c.id);
      await conveyor.cancel(c.id);
      expect((await conveyor.getJob(c2.id)).state).toBe("cancelled");

      // The reaper: once retried, then dead.
      const r = await conveyor.enqueue({ queue: "r", name: "r", maxAttempts: 2, backoff: { type: "fixed", delayMs: 0 } });
      await claim("r");
      clock.advance(1001);
      expect(await maintenance.reap()).toBe(1);
      await maintenance.promote();
      await claim("r");
      clock.advance(1001);
      expect(await maintenance.reap()).toBe(1);
      expect((await conveyor.getJob(r.id)).state).toBe("dead");

      // Concurrency groups: a limit set, raised, and removed.
      await conveyor.setGroupLimit("grp", "k", 1);
      await conveyor.setGroupLimit("grp", "k", 2);
      await conveyor.deleteGroupLimit("grp", "k");

      // Schedules: a tick and a manual trigger.
      const s = await scheduler.create({ name: "every-minute", queue: "s", jobName: "tick", cron: "* * * * *" });
      clock.advance(s.nextRunAt - clock.now());
      expect(await scheduler.tick()).toHaveLength(1);
      await scheduler.trigger(s.id);

      // Flows: one completed, one cancelled (with its verdict).
      const done = await conveyor.enqueueFlow({ jobs: [{ key: "only", queue: "f", name: "x" }] });
      lease = await claim("f");
      await broker.complete(lease.job.id, lease.token);
      expect((await conveyor.getFlow(done.id)).outcome?.event).toBe("flow.completed");
      const cancelled = await conveyor.enqueueFlow({
        jobs: [
          { key: "first", queue: "g", name: "x" },
          { key: "second", queue: "g", name: "y", dependsOn: ["first"] },
        ],
      });
      await conveyor.cancelFlow(cancelled.id);

      // Batches: one completed by its last job (enqueueing its callback), one failed by a dead
      // job, and one cancelled: its job cancelled while open, then finished by the close.
      await conveyor.createBatch({ name: "ok", jobs: [{ queue: "bq", name: "x" }], callback: { queue: "bcb", name: "done" } });
      lease = await claim("bq");
      await broker.complete(lease.job.id, lease.token);
      await conveyor.createBatch({ name: "bad", jobs: [{ queue: "bq2", name: "x", maxAttempts: 1 }] });
      lease = await claim("bq2");
      await broker.fail(lease.job.id, lease.token, "boom");
      const off = await conveyor.createBatch({ name: "off", open: true, jobs: [{ queue: "bq3", name: "x" }] });
      await conveyor.cancel(off.jobs[0]!.id);
      expect((await conveyor.closeBatch(off.batch.id)).state).toBe("cancelled");
      // A whole-batch cancel (one running job, one waiting), then a whole-batch retry of it.
      const stop = await conveyor.createBatch({ name: "stop", jobs: [{ queue: "bq4", name: "x" }, { queue: "bq4", name: "y" }] });
      await claim("bq4");
      expect((await conveyor.cancelBatch(stop.batch.id)).state).toBe("cancelled");
      expect((await conveyor.retryBatch(stop.batch.id)).state).toBe("running");
      // Bulk actions: the same events as the single ones, one batch at a time.
      for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "bulk", name: "x", tags: ["bulk"] });
      await conveyor.bulk("cancel", { tags: ["bulk"] }, { limit: 2 });
      await conveyor.bulk("cancel", { tags: ["bulk"] });
      await conveyor.bulk("retry", { tags: ["bulk"] });
      await conveyor.bulk("cancel", { tags: ["bulk"] });
      await conveyor.bulk("delete", { tags: ["bulk"] });

      // Tags changed on a finished job; adding a tag it has records nothing.
      await conveyor.addTags(a.id, ["customer:42", "vip"]);
      await conveyor.addTags(a.id, ["vip"]);
      await conveyor.removeTags(a.id, ["vip", "not-there"]);
      // A circuit breaker: opened by a failure (threshold), closed by its probe, then forced open
      // and reset by an operator.
      await conveyor.setBreaker("guarded", { minCalls: 1, cooldownMs: 1000, probes: 1 });
      const g = await conveyor.enqueue({ queue: "guarded", name: "g", maxAttempts: 3 });
      lease = await claim("guarded");
      await broker.fail(g.id, lease.token, "down", { retryInMs: 0 });
      clock.advance(1000);
      await maintenance.promote();
      lease = await claim("guarded");
      await broker.complete(g.id, lease.token);
      await conveyor.forceOpenBreaker("guarded");
      await conveyor.resetBreaker("guarded");

      // The sweep: a blocked job with nothing to wait for, stored behind Conveyor's back (its
      // caller publishes what the store recorded, as Conveyor does).
      const stuck: Job = { ...(await conveyor.getJob(a.id)), id: "stuck-job", state: "blocked", queue: "sweep", finishedAt: null, result: null };
      conveyor.publish(await store.forTenant(DEFAULT_TENANT).insertJob(stuck));
      expect(await maintenance.reconcile()).toBe(1);

      // The worker registry: registered, drained, resumed, drained again and left (once it has
      // heard of the drain, running nothing); another one gone stale, its running job taken back.
      await conveyor.registerWorker({ id: "wr", labels: [], queues: ["wq"] });
      await conveyor.drainWorker("wr");
      await conveyor.resumeWorker("wr");
      await conveyor.drainWorker("wr");
      clock.advance(1);
      await conveyor.heartbeatWorker("wr");
      expect(await maintenance.sweepWorkers()).toMatchObject({ left: 1 });
      await conveyor.registerWorker({ id: "ws", labels: [], queues: ["wq"] });
      await conveyor.enqueue({ queue: "wq", name: "x" });
      expect(await broker.claim(["wq"], "ws")).toBeDefined();
      clock.advance(conveyor.config.workerTimeoutMs + 1);
      expect(await maintenance.sweepWorkers()).toEqual({ stale: 1, left: 0, released: 1 });
      // A deadline that passed before the job started: the expiry sweep.
      const late = await conveyor.enqueue({ queue: "late", name: "x", expireAfterMs: 10 });
      clock.advance(10);
      expect(await maintenance.expireOverdue()).toBe(1);
      expect((await conveyor.getJob(late.id)).state).toBe("expired");
      // A tenant's own job log caps (its caller publishes what the store recorded, as the API does).
      conveyor.publish((await store.setTenantJobLogCaps(DEFAULT_TENANT, { jobBytes: 100_000 }, clock.now()))!.events);

      await store.sequenceEvents(100_000);
      const log = (await store.listEvents()).map(fromLog);
      expect(bus).toEqual(log);
      expect(progress).toBe(1);
      // The scenario went through every recorded event type.
      expect(new Set(log.map(([type]) => type))).toEqual(new Set(ALL_EVENTS.filter((e) => e !== "job.progress")));
    });
  });
}
