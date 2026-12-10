// The circuit breaker's storage, on every backend (breaker.test.ts runs it): its settings through
// updateQueue, its state, and which outcomes count (docs/circuit-breaker.md, "Which outcomes count"):
//
//   complete                                     a success
//   a failure with attempts left, or the last    a failure
//   a timeout                                    a failure
//   unrecoverable                                not counted
//   lease expired (the reaper)                   not counted
//   release, cancel, manual retry, dependents    not counted
//   lease lost                                   not counted (the transition didn't happen)
//
// The decisions themselves (window, trip, probes, doubling) are unit-tested in
// test/unit/breaker.test.ts; here they are checked end to end through a store, with claims that
// set each attempt's claim time.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { DEFAULT_BREAKER } from "../../src/core/breaker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { UnrecoverableError, ValidationError } from "../../src/core/errors.js";
import type { BreakerSettings, BreakerState, Job } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { closedBreaker, forcedOpenBreaker } from "../../src/storage/shared.js";
import type { Store, TenantStore } from "../../src/storage/store.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { JobTimeoutError, Worker } from "../../src/worker/worker.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { failEventsOf, rawExec, rawRows, stopFailing } from "./outbox-contract.js";
import { makeJob, T } from "./store-contract.js";

const Q = "guarded";

export function describeBreakerContract(spec: StoreSpec): void {
  describe(`Circuit breaker contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let store: TenantStore;
    /** The time every store call below is made at; tests move it. */
    let now: number;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      system = h.store;
      store = system.forTenant(DEFAULT_TENANT);
      await system.migrate();
      now = T;
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** Turn the queue's breaker on (at `now`), with these settings over the defaults. */
    async function guard(settings: Partial<BreakerSettings> = {}, queue = Q): Promise<void> {
      await store.updateQueue(queue, { breaker: settings }, now);
    }

    /** A job of `queue`, claimed now: active, with `startedAt` = now and its lease token `lease-<id>`. */
    async function running(over: Partial<Job> = {}): Promise<Job> {
      const job = makeJob({ queue: Q, runAt: now, createdAt: now, updatedAt: now, ...over });
      await store.insertJob(job);
      const claimed = await store.claimNext({ queues: [job.queue], workerId: "w1", leaseToken: `lease-${job.id}`, leaseExpiresAt: now + 30_000, now });
      expect(claimed?.job.id, "the job just inserted is the one claimed").toBe(job.id);
      return claimed!.job;
    }

    const complete = (j: Job) => store.completeJob(j.id, j.leaseToken!, null, now);
    const retry = (j: Job, error = "boom") => store.scheduleRetry(j.id, j.leaseToken!, error, now + 1000, now);
    const dead = (j: Job, error = "boom", unrecoverable?: boolean) => store.markDead(j.id, j.leaseToken!, error, now, unrecoverable === undefined ? undefined : { unrecoverable });

    /** The breaker's stored counts in its window. */
    async function counted(queue = Q): Promise<{ calls: number; failures: number } | undefined> {
      const b = await store.getBreaker(queue);
      return b && { calls: b.calls, failures: b.failures };
    }

    async function breakerRows(): Promise<number> {
      return Number((await rawRows(system, (t) => `SELECT count(*) AS n FROM ${t("queue_breakers")}`))[0]!.n);
    }

    describe("settings and state through updateQueue", () => {
      it("a queue has no breaker until one is set, and its outcomes write no state", async () => {
        await store.updateQueue(Q, { concurrency: 2 }, now);
        expect((await store.getQueue(Q))?.breaker).toBeNull();
        await complete(await running());
        await retry(await running());
        expect(await store.getBreaker(Q)).toBeUndefined();
        expect(await breakerRows()).toBe(0);
      });

      it("turning one on stores its settings (read back exactly, by getQueue and listQueues) and a closed state from now", async () => {
        const settings = { failureRate: 0.35, minCalls: 7, windowMs: 90_000, cooldownMs: 2_000, maxCooldownMs: 50_000, probes: 2 };
        const { after } = await store.updateQueue(Q, { breaker: settings }, now);
        expect(after.breaker).toEqual(settings);
        expect((await store.getQueue(Q))?.breaker).toEqual(settings);
        expect((await store.listQueues()).find((q) => q.name === Q)?.breaker).toEqual(settings);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
        // A queue row created by it has the defaults for the rest; one only seen through its jobs has no breaker.
        expect(after).toMatchObject({ paused: false, concurrency: 0 });
        await store.insertJob(makeJob({ queue: "implicit" }));
        expect((await store.listQueues()).find((q) => q.name === "implicit")?.breaker).toBeNull();
      });

      it("on an existing queue, only the breaker changes; its other settings are kept", async () => {
        await store.updateQueue(Q, { concurrency: 4, paused: true }, now);
        await store.updateQueue(Q, { breaker: {} }, now + 1);
        expect(await store.getQueue(Q)).toMatchObject({ concurrency: 4, paused: true, breaker: DEFAULT_BREAKER, updatedAt: now + 1 });
        await store.updateQueue(Q, { concurrency: 5 }, now + 2);
        expect(await store.getQueue(Q)).toMatchObject({ concurrency: 5, breaker: DEFAULT_BREAKER });
      });

      it("changing a breaker's settings keeps its state; turning it off deletes both; turning it on again starts afresh", async () => {
        await guard({ minCalls: 1 });
        await retry(await running());
        const open = await store.getBreaker(Q);
        expect(open?.state).toBe("open");
        await store.updateQueue(Q, { breaker: { probes: 1, cooldownMs: 5_000 } }, now + 1);
        expect(await store.getBreaker(Q)).toEqual(open);
        expect((await store.getQueue(Q))?.breaker).toEqual({ ...DEFAULT_BREAKER, minCalls: 1, probes: 1, cooldownMs: 5_000 });
        await store.updateQueue(Q, { breaker: null }, now + 2);
        expect((await store.getQueue(Q))?.breaker).toBeNull();
        expect(await store.getBreaker(Q)).toBeUndefined();
        // Off: nothing is counted.
        await retry(await running());
        expect(await breakerRows()).toBe(0);
        now += 10;
        await guard();
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
        expect((await store.getQueue(Q))?.breaker).toEqual(DEFAULT_BREAKER);
      });

      it("force_open holds it open and counts nothing; reset closes it with an empty window", async () => {
        await guard({ minCalls: 100 });
        await retry(await running());
        expect(await counted()).toEqual({ calls: 1, failures: 1 });
        // Running when it is forced open (a forced open breaker hands out no more: see "claims").
        const running1 = await running();
        const running2 = await running();
        now += 5;
        await store.updateQueue(Q, { breakerControl: "force_open" }, now);
        expect(await store.getBreaker(Q)).toEqual(forcedOpenBreaker(Q, now));
        now += 24 * 60 * 60 * 1000;
        await complete(running1);
        await retry(running2);
        expect(await store.getBreaker(Q)).toEqual(forcedOpenBreaker(Q, now - 24 * 60 * 60 * 1000));
        await store.updateQueue(Q, { breakerControl: "reset" }, now);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
      });

      it("reset also closes an open breaker, and brings the cool-down back to its start", async () => {
        await guard({ minCalls: 1, cooldownMs: 1_000 });
        await retry(await running());
        now += 1_000;
        await retry(await running()); // a failed probe: 2 s now
        expect(await store.getBreaker(Q)).toMatchObject({ state: "open", cooldownMs: 2_000 });
        await store.updateQueue(Q, { breakerControl: "reset" }, now);
        now += 1;
        await retry(await running());
        expect(await store.getBreaker(Q)).toMatchObject({ state: "open", cooldownMs: 1_000 });
      });

      it("an operator's action on a queue without a breaker, or an invalid setting, is refused and changes nothing", async () => {
        await store.updateQueue(Q, { concurrency: 2 }, now);
        const before = await store.getQueue(Q);
        for (const patch of [{ breakerControl: "force_open" as const }, { breakerControl: "reset" as const }, { breaker: { probes: 0 } }, { concurrency: 3, breaker: { failureRate: 2 } }]) {
          await expect(store.updateQueue(Q, patch, now + 1)).rejects.toThrow(ValidationError);
        }
        await expect(store.updateQueue("new-queue", { breakerControl: "reset" }, now)).rejects.toThrow(ValidationError);
        expect(await store.getQueue(Q)).toEqual(before);
        expect(await store.getQueue("new-queue")).toBeUndefined();
        expect(await breakerRows()).toBe(0);
      });

      it("turned on and forced open in one change", async () => {
        await store.updateQueue(Q, { breaker: {}, breakerControl: "force_open" }, now);
        expect(await store.getBreaker(Q)).toEqual(forcedOpenBreaker(Q, now));
      });
    });

    describe("which outcomes count", () => {
      beforeEach(async () => {
        await guard();
      });

      it("complete: a success", async () => {
        await complete(await running());
        expect(await counted()).toEqual({ calls: 1, failures: 0 });
      });

      it("a failure with attempts left (retry), and one on the last attempt (dead): a failure each", async () => {
        await retry(await running());
        expect(await counted()).toEqual({ calls: 1, failures: 1 });
        await dead(await running());
        expect(await counted()).toEqual({ calls: 2, failures: 2 });
        // markDead with unrecoverable: false is the same as without it.
        await dead(await running(), "boom", false);
        expect(await counted()).toEqual({ calls: 3, failures: 3 });
      });

      it("a timed-out attempt, recorded like any failure (retry or dead): a failure", async () => {
        const timeout = new JobTimeoutError(100).message;
        await retry(await running(), timeout);
        await dead(await running(), timeout);
        expect(await counted()).toEqual({ calls: 2, failures: 2 });
      });

      it("unrecoverable: not counted", async () => {
        const job = await running();
        expect((await dead(job, "bad payload", true))?.job.state).toBe("dead");
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
      });

      it("lease expired (the reaper), with attempts left or not: not counted", async () => {
        for (const retryAt of [now + 1000, null]) {
          const job = await running();
          const res = await store.expireLease({ id: job.id, leaseToken: job.leaseToken, leaseExpiresAt: job.leaseExpiresAt!, now, error: "lease expired", retryAt, event: null });
          expect(res?.job.state).toBe(retryAt === null ? "dead" : "delayed");
        }
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
      });

      it("release, cancel of a running job, manual retry of a dead one: not counted", async () => {
        const released = await running();
        expect((await store.releaseLease(released.id, released.leaseToken!, now))?.job.state).toBe("waiting");
        await store.cancelJob(released.id, now);
        const cancelled = await running();
        expect((await store.cancelJob(cancelled.id, now))?.job.state).toBe("cancelled");
        const died = await running();
        await dead(died, "boom", true);
        expect((await store.retryJob(died.id, now))?.job.state).toBe("waiting");
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
      });

      it("dependents cancelled by a job's death: only the job's own failure counts", async () => {
        const parent = await running();
        const child = makeJob({ queue: Q, state: "blocked" });
        await store.insertJobs([child], [], [{ childId: child.id, parentId: parent.id, onFailure: "fail" }]);
        const res = await dead(parent);
        expect(res?.dependents.map((d) => d.job.state)).toEqual(["cancelled"]);
        expect(await counted()).toEqual({ calls: 1, failures: 1 });
      });

      it("lease lost (another worker's lease, or the job already finished): nothing happens, nothing is counted", async () => {
        const job = await running();
        for (const call of [
          () => store.completeJob(job.id, "stale", null, now),
          () => store.scheduleRetry(job.id, "stale", "boom", now + 1, now),
          () => store.markDead(job.id, "stale", "boom", now),
        ]) {
          expect(await call()).toBeUndefined();
        }
        await complete(job);
        expect(await complete(job)).toBeUndefined();
        expect(await retry(job)).toBeUndefined();
        expect(await counted()).toEqual({ calls: 1, failures: 0 });
      });

      it("is counted in the transition's own transaction: a transition that fails counts nothing", async () => {
        const job = await running();
        await failEventsOf(system, "job.failed");
        try {
          await expect(retry(job)).rejects.toThrow("forced event failure");
        } finally {
          await stopFailing(system);
        }
        expect((await store.getJob(job.id))?.state).toBe("active");
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
      });

      it("only the job's own queue's breaker counts it", async () => {
        await guard({}, "other");
        await retry(await running({ queue: "other" }));
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
        expect(await counted("other")).toEqual({ calls: 1, failures: 1 });
      });
    });

    describe("periods: an outcome counts only for the period in which its job was claimed", () => {
      it("jobs claimed before the breaker was turned on are not counted", async () => {
        const early = await running();
        now += 1;
        await guard();
        await retry(early);
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
        await retry(await running());
        expect(await counted()).toEqual({ calls: 1, failures: 1 });
      });

      it("trips, ignores what was claimed before the cool-down ended, and closes after its probes", async () => {
        await guard({ minCalls: 4, failureRate: 0.5, cooldownMs: 10_000, probes: 2 });
        const straggler = await running();
        await complete(await running());
        await retry(await running());
        await retry(await running());
        expect(await store.getBreaker(Q)).toMatchObject({ state: "closed", calls: 3, failures: 2 });
        now += 100;
        await retry(await running()); // 4 calls, 3 failures
        const opened: BreakerState = { ...closedBreaker(Q, now), state: "open", openUntil: now + 10_000, cooldownMs: 10_000 };
        expect(await store.getBreaker(Q)).toEqual(opened);
        // In the cool-down: a job running when it opened, and one claimed while open, fail: nothing
        // changes. (Claims hand out nothing while it is open; a claim that read it closed just
        // before it opened can still take one, as here.)
        now += 1_000;
        const duringCooldown = makeJob({ queue: Q, state: "active", leaseToken: "racing-claim", leaseExpiresAt: now + 30_000, workerId: "w9", attempts: 1, startedAt: now });
        await store.insertJob(duringCooldown);
        await retry(straggler);
        await retry(duringCooldown);
        expect(await store.getBreaker(Q)).toEqual(opened);
        // Half-open: probes claimed from openUntil on.
        now = opened.openUntil!;
        const probes = [await running(), await running()];
        now += 50;
        await complete(probes[0]!);
        expect(await store.getBreaker(Q)).toMatchObject({ state: "open", probeSuccesses: 1 });
        await complete(probes[1]!);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
      });

      it("a failed probe opens it again for twice the cool-down, capped at maxCooldownMs; the state is what the next transition sees", async () => {
        await guard({ minCalls: 1, cooldownMs: 1_000, maxCooldownMs: 3_000 });
        await retry(await running());
        const cooldowns: (number | null)[] = [];
        for (let i = 0; i < 3; i++) {
          now = (await store.getBreaker(Q))!.openUntil!;
          await retry(await running());
          const b = (await store.getBreaker(Q))!;
          expect(b).toMatchObject({ state: "open", openUntil: now + b.cooldownMs! });
          cooldowns.push(b.cooldownMs);
        }
        expect(cooldowns).toEqual([2_000, 3_000, 3_000]);
      });

      it("a breaker with no stored state (as after an import) is closed and counts every job", async () => {
        await guard({ minCalls: 2 });
        const early = await running();
        await rawExec(system, (t) => `DELETE FROM ${t("queue_breakers")}`);
        expect(await store.getBreaker(Q)).toBeUndefined();
        now += 1;
        await retry(early);
        expect(await store.getBreaker(Q)).toEqual({ ...closedBreaker(Q, now, 0), windowStart: now, calls: 1, failures: 1 });
        await retry(await running());
        expect((await store.getBreaker(Q))?.state).toBe("open");
      });
    });

    describe("claims", () => {
      let tokens = 0;
      /** One claim at `now` over `queues`: the job leased, or undefined. */
      async function claim(queues: string[] = [Q]): Promise<Job | undefined> {
        return (await store.claimNext({ queues, workerId: "w2", leaseToken: `claim-${++tokens}`, leaseExpiresAt: now + 30_000, now }))?.job;
      }
      /** Insert waiting jobs (enqueued now) and return them. */
      async function waiting(n: number, over: Partial<Job> = {}): Promise<Job[]> {
        const jobs = Array.from({ length: n }, () => makeJob({ queue: Q, runAt: now, createdAt: now, updatedAt: now, ...over }));
        for (const j of jobs) await store.insertJob(j);
        return jobs;
      }
      /** Trip the breaker (minCalls must be 1): one running job fails. Returns its state. */
      async function trip(): Promise<BreakerState> {
        await retry(await running());
        const b = (await store.getBreaker(Q))!;
        expect(b.state).toBe("open");
        return b;
      }
      const state = async (id: string) => (await store.getJob(id))!;

      it("a closed breaker doesn't limit claims: as many jobs as are waiting, probes or not", async () => {
        await guard({ probes: 1 });
        const jobs = await waiting(4);
        for (const j of jobs) expect((await claim())?.id).toBe(j.id);
        expect(await store.countActive(Q)).toBe(4);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, T));
      });

      it("an open breaker hands out nothing: its jobs stay waiting or delayed and use no attempts, and enqueues are still accepted", async () => {
        await guard({ minCalls: 1, cooldownMs: 10_000 });
        const opened = await trip();
        // Enqueued while open, through the producer API too.
        const conveyor = new Conveyor({ store: system, clock: new ManualClock(now) });
        const enqueued = await conveyor.enqueue({ queue: Q, name: "x" });
        const later = await conveyor.enqueue({ queue: Q, name: "x", delayMs: 1_000 });
        expect([enqueued.state, later.state]).toEqual(["waiting", "delayed"]);
        const [w] = await waiting(1, { priority: 100 });
        now += 1_000;
        // (The job that tripped it is delayed for its retry too, and promoted with it.)
        expect((await system.promoteDelayed(now, 10)).jobs.map((j) => j.id)).toContain(later.id);
        for (let i = 0; i < 3; i++) expect(await claim()).toBeUndefined();
        now = opened.openUntil! - 1;
        expect(await claim()).toBeUndefined();
        for (const id of [enqueued.id, later.id, w!.id]) expect(await state(id)).toMatchObject({ state: "waiting", attempts: 0, startedAt: null });
        // Claims wrote nothing to the breaker.
        expect(await store.getBreaker(Q)).toEqual(opened);
      });

      it("forced open hands out nothing, however long it has been, until it is reset", async () => {
        await guard();
        const [j] = await waiting(1);
        await store.updateQueue(Q, { breakerControl: "force_open" }, now);
        const enqueued = await new Conveyor({ store: system, clock: new ManualClock(now) }).enqueue({ queue: Q, name: "x" });
        now += 7 * 24 * 60 * 60 * 1000;
        expect(await claim()).toBeUndefined();
        for (const id of [j!.id, enqueued.id]) expect(await state(id)).toMatchObject({ state: "waiting", attempts: 0 });
        await store.updateQueue(Q, { breakerControl: "reset" }, now);
        expect([(await claim())?.id, (await claim())?.id].sort()).toEqual([j!.id, enqueued.id].sort());
      });

      it("half-open once the cool-down has passed, with no write: at most `probes` jobs at once, counting jobs already active", async () => {
        await guard({ minCalls: 1, cooldownMs: 10_000, probes: 2 });
        const straggler = await running(); // claimed before the breaker opened, still running
        const opened = await trip();
        const jobs = await waiting(5);
        now = opened.openUntil!;
        // Active: the straggler. One probe fits.
        const first = await claim();
        expect(first?.id).toBe(jobs[0]!.id);
        expect(await claim()).toBeUndefined();
        expect(await store.countActive(Q)).toBe(2);
        expect(await store.getBreaker(Q)).toEqual(opened);
        // The straggler finishes (not a probe: claimed before openUntil, not counted): room for another.
        now += 10;
        await complete(straggler);
        expect(await store.getBreaker(Q)).toEqual(opened);
        const second = await claim();
        expect(second?.id).toBe(jobs[1]!.id);
        expect(await claim()).toBeUndefined();
        // The first probe succeeds: still half-open, with one probe active, so one more fits.
        now += 10;
        await complete(first!);
        expect(await store.getBreaker(Q)).toMatchObject({ state: "open", probeSuccesses: 1 });
        const third = await claim();
        expect(third?.id).toBe(jobs[2]!.id);
        expect(await claim()).toBeUndefined();
        // The second succeeds: closed, and claims are no longer limited (three active, over probes).
        now += 10;
        await complete(second!);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
        expect((await claim())?.id).toBe(jobs[3]!.id);
        expect((await claim())?.id).toBe(jobs[4]!.id);
        expect(await store.countActive(Q)).toBe(3);
      });

      it("a failed probe opens it again for twice the cool-down: nothing is handed out until that one has passed", async () => {
        await guard({ minCalls: 1, cooldownMs: 1_000, probes: 1 });
        const opened = await trip();
        await waiting(4);
        now = opened.openUntil!;
        const probe = (await claim())!;
        expect(await claim()).toBeUndefined();
        now += 5;
        await retry(probe);
        const reopened = (await store.getBreaker(Q))!;
        expect(reopened).toMatchObject({ state: "open", cooldownMs: 2_000, openUntil: now + 2_000 });
        now = reopened.openUntil! - 1;
        expect(await claim()).toBeUndefined();
        now += 1;
        const next = await claim();
        expect(next).toBeDefined();
        // This probe succeeds: closed, and the rest are handed out freely.
        now += 5;
        await complete(next!);
        expect(await store.getBreaker(Q)).toEqual(closedBreaker(Q, now));
        expect(await claim()).toBeDefined();
        expect(await claim()).toBeDefined();
      });

      it("half-open with a concurrency limit lower than its probes: the lower one holds", async () => {
        await guard({ minCalls: 1, cooldownMs: 1_000, probes: 3 });
        await store.updateQueue(Q, { concurrency: 1 }, now);
        const opened = await trip();
        await waiting(3);
        now = opened.openUntil!;
        expect(await claim()).toBeDefined();
        expect(await claim()).toBeUndefined();
      });

      it("other queues in the same claim are not affected by one whose breaker holds it", async () => {
        await guard({ minCalls: 1, cooldownMs: 10_000, probes: 1 });
        const opened = await trip();
        await waiting(2, { priority: 100 });
        const others = [makeJob({ queue: "other", runAt: now }), makeJob({ queue: "other", runAt: now })];
        for (const j of others) await store.insertJob(j);
        // Open: the other queue's job, although the held queue's are of higher priority.
        expect((await claim([Q, "other"]))?.id).toBe(others[0]!.id);
        // Half-open with its one probe running: again the other queue's.
        now = opened.openUntil!;
        expect((await claim([Q, "other"]))?.queue).toBe(Q);
        expect((await claim([Q, "other"]))?.id).toBe(others[1]!.id);
        expect(await claim([Q, "other"])).toBeUndefined();
      });

      it("an open (or forced open) breaker never stops a job already running: its lease, progress and completion go on", async () => {
        await guard({ minCalls: 1 });
        const job = await running();
        now += 10;
        await trip();
        await store.updateQueue(Q, { breakerControl: "force_open" }, now);
        now += 10;
        expect(await store.extendLease(job.id, job.leaseToken!, now + 60_000, now)).toBe(true);
        expect(await store.updateProgress(job.id, job.leaseToken!, 0.5, now)).toBe(true);
        expect((await complete(job))?.job.state).toBe("completed");
      });

      it("a worker's handler already running finishes and completes while the breaker is forced open", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store: system, clock, config: { leaseMs: 60_000, heartbeatMs: 20 } });
        await conveyor.updateQueue(Q, { breaker: {} });
        let release!: () => void;
        const gate = new Promise<void>((r) => (release = r));
        let started!: () => void;
        const running = new Promise<void>((r) => (started = r));
        const handlers = new HandlerRegistry().register("long", async () => {
          started();
          await gate;
          return "done";
        });
        const job = await conveyor.enqueue({ queue: Q, name: "long" });
        const worker = new Worker(new Broker(conveyor), { queues: [Q], handlers, pollMs: 5, maxPollMs: 5 });
        worker.start();
        try {
          await running;
          await conveyor.updateQueue(Q, { breakerControl: "force_open" });
          await new Promise((r) => setTimeout(r, 60)); // heartbeats go on meanwhile
          release();
          for (let i = 0; i < 200 && (await store.getJob(job.id))!.state !== "completed"; i++) await new Promise((r) => setTimeout(r, 10));
        } finally {
          await worker.stop();
        }
        expect(await store.getJob(job.id)).toMatchObject({ state: "completed", result: "done" });
        expect((await store.getBreaker(Q))?.state).toBe("forced_open");
      }, 20_000);

      describe.runIf(spec.backend === "postgres")("PostgreSQL: the look before the transaction", () => {
        /**
         * A store on the same database whose Db counts transactions (and statements run outside
         * them), and runs `hook` once, after the look and right before the first transaction starts.
         */
        function watched(hook?: () => Promise<void>) {
          const pg = system as PostgresStore;
          const db = pg.db;
          const counts = { transactions: 0, outside: 0 };
          let hooked = false;
          const intercepted: Db = {
            ...db,
            transaction: async (fn) => {
              if (hook && !hooked) {
                hooked = true;
                await hook();
              }
              counts.transactions++;
              return db.transaction(fn);
            },
            query: (sql, params) => (counts.outside++, db.query(sql, params)),
          };
          return { counts, store: new PostgresStore({ db: intercepted, schema: pg.schema }).forTenant(DEFAULT_TENANT) };
        }
        const claimThrough = (s: TenantStore, queues = [Q]) => s.claimNext({ queues, workerId: "w3", leaseToken: `look-${++tokens}`, leaseExpiresAt: now + 30_000, now });

        it("idle workers polling a queue whose breaker is open or forced open open no transaction", async () => {
          await guard({ minCalls: 1, cooldownMs: 10_000 });
          const opened = await trip();
          await waiting(2);
          const w = watched();
          expect(await claimThrough(w.store)).toBeUndefined();
          await store.updateQueue(Q, { breakerControl: "force_open" }, now);
          now = opened.openUntil! + 1;
          expect(await claimThrough(w.store)).toBeUndefined();
          expect(w.counts.transactions).toBe(0);
          // Reset, opened again, and its cool-down over: half-open, it claims in a transaction.
          await store.updateQueue(Q, { breakerControl: "reset" }, now);
          now += 1;
          await retry((await claim())!); // one of the waiting jobs fails: open again
          const reopened = (await store.getBreaker(Q))!;
          expect(reopened.state).toBe("open");
          now = reopened.openUntil!;
          expect(await claimThrough(w.store)).toBeDefined();
          expect(w.counts.transactions).toBe(1);
        });

        it("a breaker that opens between the look and the transaction: its queue is left out, like a pause", async () => {
          await guard({ minCalls: 1 });
          const [j] = await waiting(1);
          const w = watched(async () => void (await store.updateQueue(Q, { breakerControl: "force_open" }, now)));
          expect(await claimThrough(w.store)).toBeUndefined();
          expect(w.counts.transactions).toBe(1);
          expect(await state(j!.id)).toMatchObject({ state: "waiting", attempts: 0 });
        });

        it("a breaker that turns half-open between the look and the transaction: the claim starts again under the exclusive lock and respects its probes", async () => {
          await guard({ minCalls: 100, probes: 1 });
          await running(); // one active job: a half-open breaker with one probe has no room
          const [j] = await waiting(1);
          // The look sees the breaker closed; before the transaction it is opened with a cool-down already over.
          const w = watched(() =>
            rawExec(system, (t) => `UPDATE ${t("queue_breakers")} SET state = 'open', open_until = ${now}, cooldown_ms = 1000, since = ${now} WHERE queue = '${Q}'`),
          );
          expect(await claimThrough(w.store)).toBeUndefined();
          expect(w.counts.transactions).toBe(2); // the first saw a half-open breaker under a shared lock and ended
          expect(await state(j!.id)).toMatchObject({ state: "waiting", attempts: 0 });
          expect(await store.countActive(Q)).toBe(1);
        });
      });
    });

    describe("through the broker and a worker", () => {
      async function setup() {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store: system, clock, config: { leaseMs: 60_000, heartbeatMs: 1_000 } });
        await conveyor.updateQueue(Q, { breaker: { minCalls: 100 } });
        return { clock, conveyor, broker: new Broker(conveyor, { random: () => 0.5 }) };
      }

      it("Broker.fail: an UnrecoverableError or `unrecoverable` isn't counted, on any attempt; other errors are", async () => {
        const { conveyor, broker } = await setup();
        for (let i = 0; i < 5; i++) await conveyor.enqueue({ queue: Q, name: "x", maxAttempts: i === 4 ? 1 : 3 });
        const fail = async (error: unknown, opts?: { unrecoverable?: boolean }) => {
          const lease = (await broker.claim([Q], "w1"))!;
          return broker.fail(lease.job.id, lease.token, error, opts);
        };
        expect((await fail(new UnrecoverableError("bad payload"))).state).toBe("dead");
        expect((await fail("bad payload", { unrecoverable: true })).state).toBe("dead");
        expect(await counted()).toEqual({ calls: 0, failures: 0 });
        expect((await fail(new JobTimeoutError(100))).state).toBe("delayed");
        expect((await fail(new Error("down"))).state).toBe("delayed");
        expect((await fail(new Error("down on the last attempt"))).state).toBe("dead");
        expect(await counted()).toEqual({ calls: 3, failures: 3 });
      });

      it("a worker: a handler that times out counts as a failure; a job with no handler (unrecoverable) doesn't; a success counts", async () => {
        const { conveyor, broker } = await setup();
        const handlers = new HandlerRegistry()
          .register("slow", async ({ signal }) => {
            await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
          })
          .register("fine", async () => "ok");
        await conveyor.enqueue({ queue: Q, name: "slow", timeoutMs: 20, maxAttempts: 3 });
        await conveyor.enqueue({ queue: Q, name: "unknown" });
        await conveyor.enqueue({ queue: Q, name: "fine" });
        const worker = new Worker(broker, { queues: [Q], handlers, pollMs: 5, maxPollMs: 5 });
        worker.start();
        try {
          for (let i = 0; i < 400; i++) {
            const c = await store.countJobs(Q);
            if (c.waiting === 0 && c.active === 0) break;
            await new Promise((r) => setTimeout(r, 10));
          }
        } finally {
          await worker.stop();
        }
        expect(await store.countJobs(Q)).toMatchObject({ delayed: 1, dead: 1, completed: 1, waiting: 0, active: 0 });
        expect(await counted()).toEqual({ calls: 2, failures: 1 });
      }, 20_000);
    });
  });
}
