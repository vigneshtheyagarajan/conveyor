// The layers above the store, per tenant: every event carries its tenant and a tenant's listeners
// see only its own, a worker belongs to one tenant (it claims, runs and wakes for that tenant's
// jobs only), and Conveyor.forTenant refuses a tenant that isn't there.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { TenantUnavailableError } from "../../src/core/errors.js";
import { ALL_EVENTS, eventTenant, type EventName } from "../../src/core/events.js";
import { tenantId } from "../../src/core/tenant.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const A = tenantId("acme");
const B = tenantId("bravo");

let store: SqliteStore;
let clock: ManualClock;
let base: Conveyor;

beforeEach(async () => {
  store = new SqliteStore();
  clock = new ManualClock(T);
  base = new Conveyor({ store, clock, config: { leaseMs: 1000, heartbeatMs: 100 } });
  await base.init();
  for (const id of [A, B]) await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
});

afterEach(async () => {
  vi.useRealTimers();
  await store.close();
});

describe("events", () => {
  it("every event names its tenant, and a tenant's listeners see none of another's", async () => {
    const a = await base.forTenant(A);
    const b = await base.forTenant(B);
    const seen = new Map<EventName, unknown[][]>();
    base.events.onAny((event, ...args) => seen.set(event, [...(seen.get(event) ?? []), args]));
    const forA = vi.fn();
    for (const e of ALL_EVENTS) a.events.forTenant(A).on(e, forA);

    // Every kind of event, all in B.
    const broker = new Broker(b, { random: () => 0.5 });
    await b.pause("q");
    await b.resume("q");
    await b.updateQueue("q", { hours: { blackouts: [{ start: clock.now() - 60_000, end: clock.now() + 3_600_000 }] } }); // queue.closed
    await b.updateQueue("q", { hours: null }); // queue.opened
    const first = await b.enqueue({ queue: "q", name: "x", maxAttempts: 2 });
    const dependent = await b.enqueue({ queue: "q", name: "x", dependsOn: [first.id] });
    let lease = (await broker.claim(["q"], "w"))!;
    await broker.progress(first.id, lease.token, 0.5);
    await broker.fail(first.id, lease.token, "retry me"); // failed, retrying
    clock.advance(120_000);
    await new Maintenance(b).promote();
    lease = (await broker.claim(["q"], "w"))!;
    clock.advance(5000);
    await new Maintenance(b).reap(); // reaped, failed, dead; the dependent is cancelled
    await b.retry(first.id); // the dependent comes back
    lease = (await broker.claim(["q"], "w"))!;
    await broker.complete(first.id, lease.token, null); // completed; the dependent unblocked
    await b.enqueue({ queue: "r", name: "x" });
    const held = (await broker.claim(["r"], "w"))!;
    await broker.release(held.job.id, held.token); // released
    await b.cancel(dependent.id);
    await b.enqueueFlow({ jobs: [{ key: "k", queue: "f", name: "x" }] });
    const fl = (await broker.claim(["f"], "w"))!;
    await broker.complete(fl.job.id, fl.token, null); // flow.completed
    const doomed = await b.enqueueFlow({ jobs: [{ key: "k", queue: "f", name: "x" }] });
    await b.cancelFlow(doomed.id); // flow.failed
    const schedule = await new Scheduler(b).create({ name: "s", queue: "q", jobName: "x", cron: "* * * * *" });
    await new Scheduler(b).trigger(schedule.id); // schedule.fired
    await b.createBatch({ name: "ok", jobs: [{ queue: "bq", name: "x" }], callback: { queue: "bcb", name: "done" } });
    let batchLease = (await broker.claim(["bq"], "w"))!;
    await broker.complete(batchLease.job.id, batchLease.token, null); // batch.completed (and its callback's job.enqueued)
    await b.createBatch({ name: "bad", jobs: [{ queue: "bq", name: "x", maxAttempts: 1 }] });
    batchLease = (await broker.claim(["bq"], "w"))!;
    await broker.fail(batchLease.job.id, batchLease.token, "boom"); // batch.failed
    const off = await b.createBatch({ name: "off", open: true, jobs: [{ queue: "bq", name: "x" }] });
    await b.cancel(off.jobs[0]!.id);
    await b.closeBatch(off.batch.id); // batch.cancelled
    await b.retryBatch(off.batch.id); // batch.retried
    // The worker registry: registered, draining, resumed, left (drained again, heard of it, running nothing), stale.
    await b.registerWorker({ id: "wb", labels: [], queues: ["q"] });
    await b.drainWorker("wb");
    await b.resumeWorker("wb");
    await b.drainWorker("wb");
    clock.advance(1);
    await b.heartbeatWorker("wb");
    await new Maintenance(b).sweepWorkers();
    await b.registerWorker({ id: "wb2", labels: [], queues: ["q"] });
    clock.advance(b.config.workerTimeoutMs + 1);
    await new Maintenance(b).sweepWorkers();
    await b.enqueue({ queue: "e", name: "x", expireAfterMs: 10 });
    clock.advance(10);
    expect(await new Maintenance(b).expireOverdue()).toBe(1); // expired
    await b.setGroupLimit("q", "k", 1); // group.limit_set
    await b.deleteGroupLimit("q", "k"); // group.limit_removed
    await b.addTags(first.id, ["customer:1"]); // job.tags_changed
    const caps = await store.setTenantJobLogCaps(B, { lineBytes: 512 }, clock.now());
    base.publish(caps!.events); // tenant.log_caps
    await b.setBreaker("q", {});
    await b.forceOpenBreaker("q"); // queue.breaker_opened
    await b.resetBreaker("q"); // queue.breaker_closed

    expect([...seen.keys()].sort()).toEqual([...ALL_EVENTS].sort());
    for (const [event, calls] of seen) for (const args of calls) expect(eventTenant(event, args as never), event).toBe(B);
    expect(forA).not.toHaveBeenCalled();
  });
});

describe("a worker belongs to one tenant", () => {
  it("claims and runs only its tenant's jobs, and isn't woken by another tenant's queue of the same name", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"] });
    const a = await base.forTenant(A);
    const b = await base.forTenant(B);
    const ran: string[] = [];
    const handlers = new HandlerRegistry().register("x", async ({ job }) => void ran.push(`${job.tenantId}:${job.id}`));
    const brokerA = new Broker(a);
    const claims = vi.spyOn(brokerA, "claim");
    const worker = new Worker(brokerA, { queues: ["emails"], handlers, pollMs: 60_000, maxPollMs: 60_000 });
    expect(worker.tenantId).toBe(A);
    expect(worker.status.tenantId).toBe(A);
    worker.start();
    await vi.advanceTimersByTimeAsync(10); // first claim: nothing, then idle for a minute
    expect(claims).toHaveBeenCalledTimes(1);
    const theirs = await b.enqueue({ queue: "emails", name: "x" });
    await vi.advanceTimersByTimeAsync(10);
    expect(claims).toHaveBeenCalledTimes(1); // B's enqueue is not a reason for A's worker to look
    const mine = await a.enqueue({ queue: "emails", name: "x" });
    await vi.advanceTimersByTimeAsync(10);
    // A's own enqueue wakes it: it claims (and runs) the job, then looks once more and finds nothing.
    expect(claims.mock.calls.length).toBeGreaterThanOrEqual(2);
    expect(ran).toEqual([`${A}:${mine.id}`]);
    await worker.stop();
    expect(ran).toEqual([`${A}:${mine.id}`]);
    expect((await b.getJob(theirs.id)).state).toBe("waiting");
  });
});

describe("Conveyor.forTenant", () => {
  it("refuses, up front, a tenant that doesn't exist or is suspended", async () => {
    await expect(base.forTenant(tenantId("ghost"))).rejects.toThrow(new TenantUnavailableError("ghost", "not_found"));
    await store.setTenantStatus(B, "suspended", T);
    await expect(base.forTenant(B)).rejects.toThrow(new TenantUnavailableError(B, "suspended"));
    const a = await base.forTenant(A);
    expect(a.tenant).toBe(A);
    expect(await base.forTenant(A)).toBe(a); // one Conveyor per tenant
    expect(a.events).toBe(base.events);
  });
});
