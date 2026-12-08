// The expiry contract: job deadlines (Job.expiresAt) on every backend. Run it with
// describeExpiryContract(spec) from a *.test.ts file (see expiry.test.ts): SQLite, PostgreSQL on
// PGlite, and a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set, with the same test
// names on each.
//
// - A job past its deadline is never claimed: the claim's own statements check it, whether or
//   not the sweep has run.
// - The sweep (TenantStore.expireOverdue, SystemStore.expireOverdue) marks overdue waiting and
//   delayed jobs expired, in bounded batches, earliest deadline first, with one job.expired per
//   job and their dependents settled, all in one transaction.
// - A job claimed before its deadline is never touched, and a job without a deadline behaves as
//   before.
// - A failure anywhere in the sweep's transaction leaves nothing behind.
// - The sweep finds overdue jobs through idx_jobs_expiring, not by scanning jobs.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import type { AuditActor } from "../../src/core/types.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ConflictError, QuotaExceededError, TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { retryDeadlinePassed, retryFailedDependency, retryKeyHeld, retryMissingDependencies } from "../../src/storage/shared.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { Job } from "../../src/core/types.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { ExpireResult, Store, StoredEvent, TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const A = tenantId("acme");
const B = tenantId("bravo");

/** Every table a sweep writes to, as stored, to compare before and after. */
async function dump(store: Store): Promise<unknown> {
  const tables: [string, string][] = [
    ["jobs", "id"],
    ["job_events", "id"],
    ["job_dependencies", "child_id, parent_id"],
    ["flow_events", "flow_id"],
    ["events", "id"],
    ["event_sequence", "id"],
  ];
  const out: Record<string, unknown> = {};
  for (const [table, key] of tables) out[table] = await raw(store, `SELECT * FROM {${table}} ORDER BY ${key}`);
  return out;
}

/** Make the database itself refuse inserts into `table` of rows whose `type` is `type`. */
async function failInserts(store: Store, table: "events" | "job_events", type: string): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(`CREATE TRIGGER forced_failure BEFORE INSERT ON ${table} WHEN NEW.type = '${type}' BEGIN SELECT RAISE(ABORT, 'forced failure'); END`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.forced_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced failure'; END $$;
      CREATE TRIGGER forced_failure BEFORE INSERT ON ${s}.${table} FOR EACH ROW WHEN (NEW.type = '${type}') EXECUTE FUNCTION ${s}.forced_failure();`);
  } else throw new Error("unknown store");
}

/** Make the database refuse every new audit entry. */
async function failAuditInserts(store: Store): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec("CREATE TRIGGER forced_failure BEFORE INSERT ON audit_log BEGIN SELECT RAISE(ABORT, 'forced failure'); END");
  else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.forced_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced failure'; END $$;
      CREATE TRIGGER forced_failure BEFORE INSERT ON ${s}.audit_log FOR EACH ROW EXECUTE FUNCTION ${s}.forced_failure();`);
  } else throw new Error("unknown store");
}

async function stopFailing(store: Store): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec("DROP TRIGGER IF EXISTS forced_failure");
  else if (store instanceof PostgresStore) await store.db.exec(`DROP FUNCTION IF EXISTS "${store.schema}".forced_failure() CASCADE`);
}

/** [type, job id, cause] of each event (flow verdicts: [type, flow id]). */
function shape(events: StoredEvent[]): unknown[] {
  return events.map((e) => (e.type.startsWith("flow.") ? [e.type, e.flowId] : [e.type, e.jobId, (e.data as { cause?: string | null }).cause ?? null]));
}

const ids = (r: ExpireResult) => r.jobs.map((t) => [t.job.id, t.from]);

export function describeExpiryContract(spec: StoreSpec): void {
  describe(`Expiry contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let v: TenantStore;
    /** The last position read by logged(). */
    let seen = 0;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      await store.migrate();
      v = store.forTenant(DEFAULT_TENANT);
      seen = 0;
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** Events recorded since the last call, in log order (sequenced first, for PostgreSQL). */
    async function logged(): Promise<StoredEvent[]> {
      await store.sequenceEvents(100_000);
      const events = await store.listEvents({ after: seen });
      if (events.length > 0) seen = events.at(-1)!.position!;
      return events;
    }

    async function insert(...jobs: Job[]): Promise<Job[]> {
      for (const j of jobs) await v.insertJob(j);
      await logged();
      return jobs;
    }

    const claim = (now: number, view: TenantStore = v) =>
      view.claimNext({ queues: ["q"], workerId: "w", leaseToken: `tok-${now}-${Math.random()}`, leaseExpiresAt: now + 30_000, now });
    const stateOf = async (id: string, view: TenantStore = v) => (await view.getJob(id))?.state;

    describe("enqueue", () => {
      it("stores the deadline: expireAfterMs as a duration with the deadline it gives, expiresAt as given, and none as null", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const relative = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 5_000 });
        const absolute = await conveyor.enqueue({ queue: "q", name: "x", delayMs: 100, expiresAt: T + 60_000 });
        const none = await conveyor.enqueue({ queue: "q", name: "x" });
        expect([relative, absolute, none].map((j) => [j.expireAfterMs, j.expiresAt])).toEqual([
          [5_000, T + 5_000],
          [null, T + 60_000],
          [null, null],
        ]);
        expect(await v.getJob(relative.id)).toMatchObject({ expireAfterMs: 5_000, expiresAt: T + 5_000 });
        expect(await v.getJob(absolute.id)).toMatchObject({ state: "delayed", runAt: T + 100, expireAfterMs: null, expiresAt: T + 60_000 });
        expect(await v.getJob(none.id)).toMatchObject({ expireAfterMs: null, expiresAt: null });
      });
    });

    /**
     * The rule every transition keeps (set in the statement that makes the job runnable): no
     * waiting or delayed job with a relative deadline lacks its expires_at, and no blocked one has it.
     */
    async function expectDeadlinesInPlace(): Promise<void> {
      expect(await raw(store, "SELECT id FROM {jobs} WHERE state IN ('waiting', 'delayed') AND expire_after_ms IS NOT NULL AND expires_at IS NULL"), "runnable without its deadline").toEqual([]);
      expect(await raw(store, "SELECT id FROM {jobs} WHERE state = 'blocked' AND expire_after_ms IS NOT NULL AND expires_at IS NOT NULL"), "blocked with a deadline").toEqual([]);
    }

    describe("timing: expireAfterMs counts from when the job becomes runnable", () => {
      let clock: ManualClock;
      let conveyor: Conveyor;
      beforeEach(() => {
        clock = new ManualClock(T);
        conveyor = new Conveyor({ store, clock });
      });
      const lease = async (id: string, now: number) => {
        const l = await claim(now);
        expect(l?.job.id).toBe(id);
        return l!.job.leaseToken!;
      };

      it("a waiting job: from its enqueue (a run time in the past doesn't count)", async () => {
        const now = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
        const past = await conveyor.enqueue({ queue: "q", name: "x", runAt: T - 60_000, expireAfterMs: 1_000 });
        expect([now.expiresAt, past.expiresAt]).toEqual([T + 1_000, T + 1_000]);
        expect((await v.getJob(past.id))?.expiresAt).toBe(T + 1_000);
        await expectDeadlinesInPlace();
      });

      it("a delayed job: from its run time, not its enqueue", async () => {
        const a = await conveyor.enqueue({ queue: "q", name: "x", delayMs: 10_000, expireAfterMs: 1_000 });
        const b = await conveyor.enqueue({ queue: "q", name: "x", delayMs: 10_000, expireAfterMs: 1_000 });
        expect([a.expiresAt, b.expiresAt]).toEqual([T + 11_000, T + 11_000]);
        // Long past enqueue + 1 s, not yet past run time + 1 s.
        expect((await store.expireOverdue(T + 10_999, 10)).jobs).toEqual([]);
        await store.promoteDelayed(T + 10_000, 10);
        expect((await v.getJob(a.id))?.expiresAt).toBe(T + 11_000);
        expect((await claim(T + 10_999))?.job.id).toBe(a.id);
        expect(await claim(T + 11_000)).toBeUndefined();
        expect(ids(await store.expireOverdue(T + 11_000, 10))).toEqual([[b.id, "waiting"]]);
        await expectDeadlinesInPlace();
      });

      it("a blocked job: no deadline while blocked, then from the moment its last dependency settles (or its later run time)", async () => {
        const [p1, p2] = await insert(makeJob(), makeJob());
        const child = await conveyor.enqueue({ queue: "kids", name: "x", dependsOn: [p1!.id, p2!.id], expireAfterMs: 1_000 });
        const later = await conveyor.enqueue({ queue: "kids", name: "x", dependsOn: [p2!.id], runAt: T + 20_000, expireAfterMs: 1_000 });
        expect([child, later].map((j) => [j.state, j.expireAfterMs, j.expiresAt])).toEqual([
          ["blocked", 1_000, null],
          ["blocked", 1_000, null],
        ]);
        await v.completeJob(p1!.id, await lease(p1!.id, T), null, T + 5_000);
        expect(await v.getJob(child.id)).toMatchObject({ state: "blocked", expiresAt: null });
        await expectDeadlinesInPlace();
        const done = await v.completeJob(p2!.id, await lease(p2!.id, T + 5_000), null, T + 8_000);
        // The transaction that released them set their deadlines: the jobs it returns have them.
        expect(done!.dependents.map((t) => [t.job.id, t.job.state, t.job.expiresAt])).toEqual([
          [child.id, "waiting", T + 9_000],
          [later.id, "delayed", T + 21_000],
        ]);
        expect((await v.getJob(child.id))?.expiresAt).toBe(T + 9_000);
        await expectDeadlinesInPlace();
      });

      it("a blocked job whose dependencies never finish has no deadline, so it never expires by itself", async () => {
        const [parent] = await insert(makeJob({ queue: "never" }));
        const child = await conveyor.enqueue({ queue: "kids", name: "x", dependsOn: [parent!.id], expireAfterMs: 1 });
        expect((await store.expireOverdue(Date.UTC(9999, 0, 1), 100)).jobs).toEqual([]);
        expect(await v.getJob(child.id)).toMatchObject({ state: "blocked", expireAfterMs: 1, expiresAt: null });
      });

      it("a retry: from when it comes due; the attempt that was running is never expired or cut short", async () => {
        const job = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
        const token = await lease(job.id, T + 900);
        // Running past its first deadline: untouched.
        expect((await store.expireOverdue(T + 5_000, 10)).jobs).toEqual([]);
        expect(await v.extendLease(job.id, token, T + 60_000, T + 5_000)).toBe(true);
        const retry = await v.scheduleRetry(job.id, token, "boom", T + 6_000, T + 5_000);
        expect(retry!.job).toMatchObject({ state: "delayed", runAt: T + 6_000, expiresAt: T + 7_000 });
        await store.promoteDelayed(T + 6_000, 10);
        expect((await claim(T + 6_999))?.job.id).toBe(job.id);
        // The reaper's retry the same way: from the retry's run time.
        const reaped = await conveyor.enqueue({ queue: "r", name: "x", expireAfterMs: 1_000 });
        const l = (await v.claimNext({ queues: ["r"], workerId: "w", leaseToken: "r1", leaseExpiresAt: T + 100, now: T }))!;
        const res = await v.expireLease({ id: reaped.id, leaseToken: "r1", leaseExpiresAt: l.job.leaseExpiresAt!, now: T + 10_000, error: "lease expired", retryAt: T + 20_000, event: null });
        expect(res!.job).toMatchObject({ state: "delayed", expiresAt: T + 21_000 });
        await expectDeadlinesInPlace();
      });

      it("a released lease or a manual retry: from then", async () => {
        const released = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
        const token = await lease(released.id, T + 500);
        expect((await v.releaseLease(released.id, token, T + 3_000))!.job).toMatchObject({ state: "waiting", expiresAt: T + 4_000 });
        const dead = await conveyor.enqueue({ queue: "d", name: "x", expireAfterMs: 1_000 });
        await v.claimNext({ queues: ["d"], workerId: "w", leaseToken: "d1", leaseExpiresAt: T + 100, now: T });
        await v.markDead(dead.id, "d1", "boom", T + 100);
        expect((await v.retryJob(dead.id, T + 9_000))!.job).toMatchObject({ state: "waiting", expiresAt: T + 10_000 });
        await expectDeadlinesInPlace();
      });

      it("an absolute expiresAt never moves: not on a retry, a release, or a release from blocked", async () => {
        const job = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 50_000 });
        const token = await lease(job.id, T);
        expect((await v.scheduleRetry(job.id, token, "boom", T + 1_000, T + 1))!.job.expiresAt).toBe(T + 50_000);
        await store.promoteDelayed(T + 1_000, 10);
        const again = await lease(job.id, T + 1_000);
        expect((await v.releaseLease(job.id, again, T + 2_000))!.job.expiresAt).toBe(T + 50_000);
        const [parent] = await insert(makeJob({ queue: "p" }));
        const child = await conveyor.enqueue({ queue: "kids", name: "x", dependsOn: [parent!.id], expiresAt: T + 60_000 });
        expect(child.expiresAt).toBe(T + 60_000);
        const l = (await v.claimNext({ queues: ["p"], workerId: "w", leaseToken: "p1", leaseExpiresAt: T + 100, now: T }))!;
        expect((await v.completeJob(l.job.id, "p1", null, T + 3_000))!.dependents[0]!.job).toMatchObject({ state: "waiting", expiresAt: T + 60_000, expireAfterMs: null });
      });
    });

    describe("a queue's default deadline", () => {
      let clock: ManualClock;
      let conveyor: Conveyor;
      beforeEach(() => {
        clock = new ManualClock(T);
        conveyor = new Conveyor({ store, clock });
      });

      it("applies to jobs without their own; expireAfterMs overrides it, 0 turns it off, and an absolute expiresAt replaces it", async () => {
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 5_000 });
        const plain = await conveyor.enqueue({ queue: "q", name: "x" });
        const own = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
        const off = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 0 });
        const absolute = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 60_000 });
        const elsewhere = await conveyor.enqueue({ queue: "other", name: "x" });
        const stored = await Promise.all([plain, own, off, absolute, elsewhere].map(async (j) => (await v.getJob(j.id))!));
        expect(stored.map((j) => [j.expireAfterMs, j.expiresAt])).toEqual([
          [5_000, T + 5_000],
          [1_000, T + 1_000],
          [null, null],
          [null, T + 60_000],
          [null, null],
        ]);
        expect(ids(await store.expireOverdue(T + 5_000, 10))).toEqual([
          [own.id, "waiting"],
          [plain.id, "waiting"],
        ]);
      });

      it("changing it leaves queued jobs as they are, blocked ones included; new jobs get the new one", async () => {
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 5_000 });
        const [parent] = await insert(makeJob({ queue: "p" }));
        const waiting = await conveyor.enqueue({ queue: "q", name: "x" });
        const delayed = await conveyor.enqueue({ queue: "q", name: "x", delayMs: 1_000 });
        const blocked = await conveyor.enqueue({ queue: "q", name: "x", dependsOn: [parent!.id] });
        const before = await Promise.all([waiting, delayed, blocked].map(async (j) => (await v.getJob(j.id))!));
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 60_000 });
        expect(await Promise.all([waiting, delayed, blocked].map(async (j) => (await v.getJob(j.id))!))).toEqual(before);
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 0 });
        expect(await Promise.all([waiting, delayed, blocked].map(async (j) => (await v.getJob(j.id))!))).toEqual(before);
        // Released later, the blocked job counts its own 5 s, not the queue's current setting.
        const l = (await v.claimNext({ queues: ["p"], workerId: "w", leaseToken: "p1", leaseExpiresAt: T + 100, now: T }))!;
        await v.completeJob(l.job.id, "p1", null, T + 2_000);
        expect(await v.getJob(blocked.id)).toMatchObject({ state: "waiting", expireAfterMs: 5_000, expiresAt: T + 7_000 });
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 60_000 });
        expect((await conveyor.enqueue({ queue: "q", name: "x" })).expiresAt).toBe(T + 60_000);
      });

      it("is stored and read back, absent for a queue that has none (never set, or cleared with 0), and refused unless a whole number of ms from 0 to 100 years", async () => {
        await v.insertJob(makeJob({ queue: "implicit" }));
        expect((await v.updateQueue("q", { defaultExpireAfterMs: 2_500 }, T)).after.defaultExpireAfterMs).toBe(2_500);
        expect((await v.getQueue("q"))?.defaultExpireAfterMs).toBe(2_500);
        expect((await v.listQueues()).map((q) => [q.name, q.defaultExpireAfterMs])).toEqual([
          ["implicit", undefined],
          ["q", 2_500],
        ]);
        expect(await v.listQueues()).toEqual([expect.not.objectContaining({ defaultExpireAfterMs: expect.anything() }), expect.objectContaining({ name: "q" })]);
        const max = 100 * 365.25 * 24 * 60 * 60 * 1000;
        for (const bad of [-1, 1.5, max + 1, Number.NaN]) {
          await expect(v.updateQueue("q", { defaultExpireAfterMs: bad }, T + 1)).rejects.toThrow(`defaultExpireAfterMs must be an integer from 0 to ${max}`);
        }
        expect((await v.getQueue("q"))?.defaultExpireAfterMs).toBe(2_500);
        const cleared = (await v.updateQueue("q", { defaultExpireAfterMs: 0 }, T + 2)).after;
        expect(cleared).not.toHaveProperty("defaultExpireAfterMs");
        expect(await v.getQueue("q")).not.toHaveProperty("defaultExpireAfterMs");
      });
    });

    describe("flows", () => {
      it("a flow job that expires fails the flow as cancelled, naming the expired job; its dependents in the flow are cancelled", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const flow = await conveyor.enqueueFlow({
          jobs: [
            { key: "first", queue: "f", name: "x", expireAfterMs: 1_000 },
            { key: "second", queue: "f", name: "y", dependsOn: ["first"], expireAfterMs: 1_000 },
          ],
        });
        const [first, second] = flow.jobs;
        expect([first, second].map((j) => [j!.state, j!.expiresAt])).toEqual([
          ["waiting", T + 1_000],
          ["blocked", null],
        ]);
        await logged();
        clock.advance(1_000);
        expect(await new Maintenance(conveyor).expireOverdue()).toBe(1);
        const after = await conveyor.getFlow(flow.id);
        expect(after.status).toBe("cancelled");
        expect(after.outcome).toMatchObject({ event: "flow.failed", reason: "cancelled", jobId: first!.id });
        expect(after.jobs.map((j) => [j.id, j.state, j.terminatedBy])).toEqual([
          [first!.id, "expired", null],
          [second!.id, "cancelled", first!.id],
        ]);
        expect(shape(await logged())).toEqual([
          ["job.expired", first!.id, null],
          ["job.cancelled", second!.id, first!.id],
          ["flow.failed", flow.id],
        ]);
      });

      it("a flow job waiting for its dependency gets its deadline when the dependency completes, and can expire then", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const flow = await conveyor.enqueueFlow({
          jobs: [
            { key: "first", queue: "f", name: "x" },
            { key: "second", queue: "g", name: "y", dependsOn: ["first"], expireAfterMs: 1_000 },
          ],
        });
        const [first, second] = flow.jobs;
        const l = (await v.claimNext({ queues: ["f"], workerId: "w", leaseToken: "f1", leaseExpiresAt: T + 60_000, now: T }))!;
        expect(l.job.id).toBe(first!.id);
        await v.completeJob(first!.id, "f1", null, T + 5_000);
        expect(await v.getJob(second!.id)).toMatchObject({ state: "waiting", expiresAt: T + 6_000 });
        expect(ids(await store.expireOverdue(T + 6_000, 10))).toEqual([[second!.id, "waiting"]]);
        expect((await conveyor.getFlow(flow.id)).outcome).toMatchObject({ event: "flow.failed", reason: "cancelled", jobId: second!.id });
      });
    });

    describe("after a job has expired", () => {
      let clock: ManualClock;
      let conveyor: Conveyor;
      beforeEach(() => {
        clock = new ManualClock(T);
        conveyor = new Conveyor({ store, clock });
      });
      /** Move the clock to `t`. */
      const at = (t: number) => clock.advance(t - clock.now());
      /** Expire `id` at `now` through the sweep, checking that it did. */
      const expire = async (id: string, now: number) => {
        expect((await store.expireOverdue(now, 100)).jobs.map((t) => t.job.id)).toContain(id);
        await logged();
      };
      /** A refused call: it throws `error`, and nothing in the database changes or is recorded. */
      const refusedChangingNothing = async (call: () => Promise<unknown>, error: Error) => {
        const before = await dump(store);
        await expect(call()).rejects.toThrow(error);
        expect(await dump(store)).toEqual(before);
        expect(await logged()).toEqual([]);
      };

      describe("retrying it", () => {
        it("with a relative deadline: back to waiting with attempts reset, and the deadline counts again from now", async () => {
          const job = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
          const l = (await claim(T + 100))!;
          await v.scheduleRetry(job.id, l.job.leaseToken!, "boom", T + 5_000, T + 200);
          await expire(job.id, T + 6_000);
          expect(await v.getJob(job.id)).toMatchObject({ state: "expired", attempts: 1 });
          at(T + 10_000);
          const back = await conveyor.retry(job.id);
          expect(back).toMatchObject({ state: "waiting", attempts: 0, finishedAt: null, lastError: "boom", expireAfterMs: 1_000, expiresAt: T + 11_000 });
          expect((await v.listJobEvents(job.id)).at(-1)).toMatchObject({ type: "retried", data: { previousState: "expired", state: "waiting" } });
          const events = await logged();
          expect(shape(events)).toEqual([["job.enqueued", job.id, null]]);
          expect((events[0]!.data as { from: string }).from).toBe("expired");
          expect((await claim(T + 10_999))?.job.id).toBe(job.id);
        });

        it("while a dependency is unfinished: back to blocked, with no deadline until the dependency settles", async () => {
          const [parent] = await insert(makeJob({ queue: "p", state: "active", leaseToken: "p1", attempts: 1 }));
          const child = await conveyor.enqueue({ queue: "q", name: "x", dependsOn: [{ jobId: parent!.id, onFailure: "ignore" }], expireAfterMs: 1_000 });
          await v.markDead(parent!.id, "p1", "boom", T + 1); // ignore: the child is released
          await expire(child.id, T + 1_001);
          at(T + 2_000);
          await conveyor.retry(parent!.id); // unfinished again
          expect(await conveyor.retry(child.id)).toMatchObject({ state: "blocked", attempts: 0, expireAfterMs: 1_000, expiresAt: null });
          const l = (await v.claimNext({ queues: ["p"], workerId: "w", leaseToken: "p2", leaseExpiresAt: T + 60_000, now: T + 2_000 }))!;
          expect(l.job.id).toBe(parent!.id);
          expect((await v.completeJob(parent!.id, "p2", null, T + 3_000))!.dependents.map((t) => [t.job.id, t.job.state, t.job.expiresAt])).toEqual([[child.id, "waiting", T + 4_000]]);
          await expectDeadlinesInPlace();
        });

        it("with only an absolute deadline that has passed: refused, changing nothing, unless a new deadline is given", async () => {
          const job = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 1_000 });
          await expire(job.id, T + 1_000);
          at(T + 2_000);
          const passed = new ConflictError(retryDeadlinePassed(job.id, T + 1_000));
          await refusedChangingNothing(() => conveyor.retry(job.id), passed);
          // The store method itself refuses it the same way.
          await refusedChangingNothing(() => v.retryJob(job.id, T + 2_000), passed);
          // A new deadline that has passed too, or two of them, are refused as well.
          await refusedChangingNothing(() => conveyor.retry(job.id, { expiresAt: T + 2_000 }), new ValidationError("expiresAt must be later than now"));
          await refusedChangingNothing(() => v.retryJob(job.id, T + 2_000, { expireAfterMs: null, expiresAt: T + 1_500 }), new ValidationError("expiresAt must be later than now"));
          await refusedChangingNothing(() => conveyor.retry(job.id, { expireAfterMs: 5, expiresAt: T + 9_000 }), new ValidationError("give expireAfterMs or expiresAt, not both"));
          // With a new absolute one it comes back, and it can expire again.
          expect(await conveyor.retry(job.id, { expiresAt: T + 60_000 })).toMatchObject({ state: "waiting", expireAfterMs: null, expiresAt: T + 60_000 });
          await expire(job.id, T + 60_000);
          // With a relative one, or none (0).
          at(T + 70_000);
          expect(await conveyor.retry(job.id, { expireAfterMs: 5_000 })).toMatchObject({ expireAfterMs: 5_000, expiresAt: T + 75_000 });
          await expire(job.id, T + 75_000);
          expect(await conveyor.retry(job.id, { expireAfterMs: 0 })).toMatchObject({ state: "waiting", expireAfterMs: null, expiresAt: null });
        });

        it("the same rule for every retry: a job retried before its absolute deadline keeps it", async () => {
          // (An expired job's absolute deadline has passed by definition; a dead one's may not have.)
          const job = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 60_000 });
          const l = (await claim(T))!;
          await v.markDead(job.id, l.job.leaseToken!, "boom", T + 1);
          at(T + 10_000);
          expect(await conveyor.retry(job.id)).toMatchObject({ state: "waiting", expiresAt: T + 60_000, expireAfterMs: null });
        });

        it("brings back, blocked, the dependents cancelled because it expired; and a dependent can't be retried before it", async () => {
          const parent = await conveyor.enqueue({ queue: "q", name: "p", expireAfterMs: 10 });
          const kid = await conveyor.enqueue({ queue: "k", name: "k", dependsOn: [parent.id] });
          const grandkid = await conveyor.enqueue({ queue: "k", name: "g", dependsOn: [kid.id] });
          await expire(parent.id, T + 10);
          expect([await stateOf(kid.id), await stateOf(grandkid.id)]).toEqual(["cancelled", "cancelled"]);
          // The dependent's own fail dependency is expired: refused, as for a dead one.
          await refusedChangingNothing(() => conveyor.retry(kid.id), new ConflictError(retryFailedDependency({ id: parent.id, state: "expired" })));
          at(T + 1_000);
          const res = (await v.retryJob(parent.id, T + 1_000))!;
          expect(res.dependents.map((t) => [t.job.id, t.job.state, t.from, t.cause])).toEqual([
            [kid.id, "blocked", "cancelled", parent.id],
            [grandkid.id, "blocked", "cancelled", kid.id],
          ]);
          expect(await v.getJob(kid.id)).toMatchObject({ state: "blocked", terminatedBy: null, lastError: null });
          expect(shape(await logged())).toEqual([
            ["job.enqueued", parent.id, null],
            ["job.enqueued", kid.id, parent.id],
            ["job.enqueued", grandkid.id, kid.id],
          ]);
        });

        it("is refused, changing nothing, when a dependency it was created with no longer exists", async () => {
          const [parent] = await insert(makeJob({ queue: "p", state: "active", leaseToken: "p1", attempts: 1 }));
          const job = await conveyor.enqueue({ queue: "q", name: "x", dependsOn: [parent!.id], expireAfterMs: 10 });
          await v.completeJob(parent!.id, "p1", null, T + 1);
          await expire(job.id, T + 11);
          // Retention may delete the parent now: its only dependent has finished. (A cutoff after the
          // parent finished, T + 1, and before the job expired, T + 11: expired jobs are deleted too.)
          expect(await store.deleteFinishedBefore(T + 5, 10)).toBe(1);
          await refusedChangingNothing(() => conveyor.retry(job.id), new ConflictError(retryMissingDependencies(job.id, [parent!.id])));
        });
      });

      it("frees its unique key; retrying it is refused, changing nothing, while a newer unfinished job holds the key", async () => {
        const first = await conveyor.enqueue({ queue: "q", name: "x", uniqueKey: "k", expireAfterMs: 10 });
        await expire(first.id, T + 10);
        const second = await conveyor.enqueue({ queue: "q", name: "x", uniqueKey: "k" });
        expect(second.id).not.toBe(first.id);
        await logged();
        await refusedChangingNothing(() => conveyor.retry(first.id), new ConflictError(retryKeyHeld(first.id, second.id, "k")));
        await conveyor.cancel(second.id);
        expect((await conveyor.retry(first.id)).state).toBe("waiting");
        // Now the first holds it again.
        expect((await conveyor.enqueue({ queue: "q", name: "x", uniqueKey: "k" })).id).toBe(first.id);
      });

      it("stops counting toward maxUnfinishedJobs; retrying it counts again, and over the limit is refused, changing nothing", async () => {
        await store.insertTenant({ id: A, name: "acme", status: "active", createdAt: T, updatedAt: T, quotas: { maxUnfinishedJobs: 1 } });
        const a = await conveyor.forTenant(A);
        const first = await a.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        expect((await store.tenantUsage(A, T)).unfinishedJobs).toBe(1);
        await expect(a.enqueue({ queue: "q", name: "x" })).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 1));
        await expire(first.id, T + 10);
        expect((await store.tenantUsage(A, T + 10)).unfinishedJobs).toBe(0);
        const second = await a.enqueue({ queue: "q", name: "x" });
        await logged();
        await refusedChangingNothing(() => a.retry(first.id), new QuotaExceededError("maxUnfinishedJobs", 1));
        await a.cancel(second.id);
        expect((await a.retry(first.id)).state).toBe("waiting");
        expect((await store.tenantUsage(A, T + 10)).unfinishedJobs).toBe(1);
      });

      it("bulk retry (retryDead) applies the same rules: a dead job whose absolute deadline has passed is skipped with the reason", async () => {
        const relative = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000, maxAttempts: 1 });
        const absolute = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 1_000, maxAttempts: 1 });
        for (const id of [relative.id, absolute.id]) {
          const l = (await claim(T))!;
          expect(l.job.id).toBe(id);
          await v.markDead(id, l.job.leaseToken!, "boom", T + 1);
        }
        at(T + 5_000);
        expect(await conveyor.retryDead("q")).toEqual({ retried: 1, skipped: [{ jobId: absolute.id, error: retryDeadlinePassed(absolute.id, T + 1_000) }] });
        expect(await v.getJob(relative.id)).toMatchObject({ state: "waiting", expiresAt: T + 6_000 });
        expect(await v.getJob(absolute.id)).toMatchObject({ state: "dead", expiresAt: T + 1_000 });
      });

      describe("its dependents, by policy, name it as the cause", () => {
        it("fail: cancelled, terminated by it, with its expiry as the error", async () => {
          const parent = await conveyor.enqueue({ queue: "q", name: "p", expireAfterMs: 10 });
          const kid = await conveyor.enqueue({ queue: "k", name: "k", dependsOn: [{ jobId: parent.id, onFailure: "fail" }] });
          await logged();
          const res = await store.expireOverdue(T + 10, 10);
          expect(res.dependents.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([[kid.id, "cancelled", parent.id]]);
          expect(await v.getJob(kid.id)).toMatchObject({ terminatedBy: parent.id, lastError: `dependency ${parent.id} expired before it started` });
          expect((await v.listJobEvents(kid.id)).at(-1)).toMatchObject({ type: "cancelled", data: { previousState: "blocked", dependencyId: parent.id, dependencyState: "expired" } });
          expect(shape(await logged())).toEqual([
            ["job.expired", parent.id, null],
            ["job.cancelled", kid.id, parent.id],
          ]);
        });

        it("ignore: released, and the expired job is left out of what it sees", async () => {
          const parent = await conveyor.enqueue({ queue: "q", name: "p", expireAfterMs: 10 });
          const kid = await conveyor.enqueue({ queue: "k", name: "k", dependsOn: [{ jobId: parent.id, onFailure: "ignore" }] });
          await logged();
          const res = await store.expireOverdue(T + 10, 10);
          expect(res.dependents.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([[kid.id, "waiting", parent.id]]);
          expect(shape(await logged())).toEqual([
            ["job.expired", parent.id, null],
            ["job.unblocked", kid.id, parent.id],
          ]);
          expect(await v.listDependencyJobs(kid.id, { visibleOnly: true })).toEqual([]);
          expect((await conveyor.dependencyResults(await conveyor.getJob(kid.id))).map((d) => [d.id, d.state])).toEqual([[parent.id, "expired"]]);
        });

        it("continue: released, and it sees the expired job with its state", async () => {
          const parent = await conveyor.enqueue({ queue: "q", name: "p", expireAfterMs: 10 });
          const kid = await conveyor.enqueue({ queue: "k", name: "k", dependsOn: [{ jobId: parent.id, onFailure: "continue" }] });
          await logged();
          const res = await store.expireOverdue(T + 10, 10);
          expect(res.dependents.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([[kid.id, "waiting", parent.id]]);
          expect(shape(await logged())).toEqual([
            ["job.expired", parent.id, null],
            ["job.unblocked", kid.id, parent.id],
          ]);
          expect((await v.listDependencyJobs(kid.id, { visibleOnly: true })).map((l) => [l.job.id, l.job.state])).toEqual([[parent.id, "expired"]]);
          expect(await conveyor.dependencyResults(await conveyor.getJob(kid.id))).toEqual([
            { id: parent.id, key: null, name: "p", queue: "q", state: "expired", onFailure: "continue", result: null, error: null },
          ]);
        });
      });
    });

    describe("quotas and usage", () => {
      it("expired jobs count toward no quota; usage shows them and the jobs that can still expire; a retry counts again and is refused at a full maxUnfinishedJobs, changing nothing", async () => {
        await store.insertTenant({ id: A, name: "acme", status: "active", createdAt: T, updatedAt: T, quotas: { maxUnfinishedJobs: 2 } });
        const clock = new ManualClock(T);
        const a = await new Conveyor({ store, clock }).forTenant(A);
        const usage = () => store.tenantUsage(A, clock.now());
        const e1 = await a.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        await a.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        expect(await usage()).toEqual({ unfinishedJobs: 2, schedules: 0, webhooks: 0, tokens: 0, enqueuesLastMinute: 2, openBatches: 0, largestOpenBatch: 0, workers: 0, jobsWithDeadline: 2 });
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        // Expired: not open, so room for two more.
        expect(await usage()).toEqual({ unfinishedJobs: 0, schedules: 0, webhooks: 0, tokens: 0, enqueuesLastMinute: 2, openBatches: 0, largestOpenBatch: 0, workers: 0, expiredJobs: 2 });
        const w1 = await a.enqueue({ queue: "q", name: "w" });
        await a.enqueue({ queue: "q", name: "w" });
        const before = await dump(store);
        await expect(a.retry(e1.id, { expireAfterMs: 1_000 })).rejects.toThrow(new QuotaExceededError("maxUnfinishedJobs", 2));
        expect(await dump(store)).toEqual(before);
        expect((await a.getJob(e1.id)).state).toBe("expired");
        await a.cancel(w1.id);
        expect((await a.retry(e1.id, { expireAfterMs: 1_000 })).state).toBe("waiting");
        expect(await usage()).toMatchObject({ unfinishedJobs: 2, expiredJobs: 1, jobsWithDeadline: 1 });
      });

      it("a retry is not an enqueue: maxEnqueuePerMinute doesn't count it", async () => {
        await store.insertTenant({ id: A, name: "acme", status: "active", createdAt: T, updatedAt: T, quotas: { maxEnqueuePerMinute: 1 } });
        const clock = new ManualClock(T);
        const a = await new Conveyor({ store, clock }).forTenant(A);
        const job = await a.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        expect((await a.retry(job.id, { expireAfterMs: 1_000 })).state).toBe("waiting");
        await expect(a.enqueue({ queue: "q", name: "y" })).rejects.toThrow(new QuotaExceededError("maxEnqueuePerMinute", 1));
      });
    });

    describe("audit", () => {
      const ACTOR: AuditActor = { kind: "tenant", tokenId: "tok-1", requestId: "req-1" };
      const entries = async () => (await v.listAudit({ limit: 100 })).items.map(({ id: _id, tenantId: _t, ...e }) => e).reverse();

      it("setting or clearing a queue's default deadline writes one entry with the old and new value and the actor; a no-op or a refused change writes none", async () => {
        const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 5_000 }, ACTOR);
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 5_000 }, ACTOR); // no-op: an update with no changes
        await expect(conveyor.updateQueue("q", { defaultExpireAfterMs: -1 }, ACTOR)).rejects.toThrow("defaultExpireAfterMs must be");
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 0 }); // cleared, by the library
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 0 }); // no-op
        await conveyor.updateQueue("q", { concurrency: 2, defaultExpireAfterMs: 9_000 }, ACTOR); // with something else: both in the changes
        await conveyor.updateQueue("q", { concurrency: 3 }, ACTOR); // not about the deadline: its own change only
        // The default deadline is one setting among the queue's: its old and new value are in the update's `changes`.
        expect((await entries()).map((e) => [e.action, e.actor.kind, e.changes])).toEqual([
          ["queue.update", "tenant", { defaultExpireAfterMs: { from: 0, to: 5_000 } }],
          ["queue.update", "tenant", undefined],
          ["queue.update", "library", { defaultExpireAfterMs: { from: 5_000, to: 0 } }],
          ["queue.update", "library", undefined],
          ["queue.update", "tenant", { concurrency: { from: 0, to: 2 }, defaultExpireAfterMs: { from: 0, to: 9_000 } }],
          ["queue.update", "tenant", { concurrency: { from: 2, to: 3 } }],
        ]);
      });

      it("retrying with a new deadline writes job.deadline with the old and new deadline; a retry without one, a refused one and the sweep write none", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const job = await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 10 });
        clock.advance(10);
        await new Maintenance(conveyor).expireOverdue(); // the sweep: events only
        await expect(conveyor.retry(job.id, {}, ACTOR)).rejects.toThrow(ConflictError); // its deadline has passed
        await expect(conveyor.retry(job.id, { expiresAt: T }, ACTOR)).rejects.toThrow(ValidationError);
        expect(await entries()).toEqual([]);
        await conveyor.retry(job.id, { expireAfterMs: 1_000 }, ACTOR);
        await conveyor.cancel(job.id);
        await conveyor.retry(job.id); // its own relative deadline again: nothing new to record
        expect(await entries()).toEqual([
          {
            actor: { kind: "tenant", tokenId: "tok-1" },
            requestId: "req-1",
            action: "job.deadline",
            targetId: job.id,
            at: T + 10,
            details: { from: { expireAfterMs: null, expiresAt: T + 10 }, to: { expireAfterMs: 1_000, expiresAt: T + 1_010 } },
          },
        ]);
      });

      it("a failing audit write undoes the change: the queue keeps its default, the job stays expired", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        await conveyor.updateQueue("q", { defaultExpireAfterMs: 5_000 });
        const job = await conveyor.enqueue({ queue: "other", name: "x", expiresAt: T + 10 });
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        await logged();
        const before = await dump(store);
        const audits = await entries();
        await failAuditInserts(store);
        await expect(conveyor.updateQueue("q", { defaultExpireAfterMs: 0 }, ACTOR)).rejects.toThrow("forced failure");
        await expect(conveyor.retry(job.id, { expireAfterMs: 1_000 }, ACTOR)).rejects.toThrow("forced failure");
        expect(await dump(store)).toEqual(before);
        expect((await v.getQueue("q"))?.defaultExpireAfterMs).toBe(5_000);
        expect(await logged()).toEqual([]);
        await stopFailing(store);
        expect(await entries()).toEqual(audits);
      });
    });

    describe("metrics", () => {
      it("conveyor_jobs_expired_total{queue} is folded from job.expired (a new registry, as after a restart, shows the same); conveyor_jobs_overdue{queue} counts the overdue not swept yet; labels are queue only", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const jobs = [];
        for (let i = 0; i < 2; i++) jobs.push(await conveyor.enqueue({ queue: "late", name: "x", payload: { secret: "payload-secret-xyz" }, expireAfterMs: 10 }));
        const keep = await conveyor.enqueue({ queue: "late", name: "x", expireAfterMs: 60_000 });
        clock.advance(10);
        const scrape = async () => {
          await store.sequenceEvents(10_000); // PostgreSQL: the folder reads sequenced events
          return conveyorMetrics(conveyor).render();
        };
        let text = await scrape();
        expect(text).toContain('conveyor_jobs_overdue{queue="late"} 2');
        expect(text).not.toContain("conveyor_jobs_expired_total{");
        await new Maintenance(conveyor).expireOverdue();
        text = await scrape();
        expect(text).toContain('conveyor_jobs_expired_total{queue="late"} 2');
        expect(text).not.toContain("conveyor_jobs_overdue{");
        // Again from a new registry and folder: the count is stored, not kept in memory.
        text = await scrape();
        expect(text).toContain('conveyor_jobs_expired_total{queue="late"} 2');
        for (const id of [...jobs, keep].map((j) => j.id)) expect(text).not.toContain(id);
        expect(text).not.toContain("payload-secret-xyz");
        for (const line of text.split("\n").filter((l) => /^conveyor_jobs_(expired_total|overdue)\{/.test(l))) expect(line).toMatch(/^[a-z_]+\{queue="[^"]*"\} \d+$/);
      });
    });

    describe("retention", () => {
      it("the janitor deletes expired jobs after the retention, like completed ones, recording no event; job.expired stays in the log, and the history goes with the job as for any deleted job", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock, config: { retentionMs: 1_000 } });
        const expired = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        const [done, dead, open] = await insert(
          makeJob({ state: "completed", finishedAt: T + 10 }),
          makeJob({ state: "dead", finishedAt: T + 10 }),
          makeJob({ queue: "idle" }),
        );
        clock.advance(10);
        await new Maintenance(conveyor).expireOverdue();
        expect((await v.listJobEvents(expired.id)).map((e) => e.type)).toEqual(["enqueued", "expired"]);
        await logged();
        const janitor = new Maintenance(conveyor);
        clock.advance(1_000); // exactly the retention: not older yet
        expect(await janitor.cleanup()).toBe(0);
        clock.advance(1);
        expect(await janitor.cleanup()).toBe(2);
        expect([await v.getJob(expired.id), await v.getJob(done!.id)]).toEqual([undefined, undefined]);
        expect([await stateOf(dead!.id), await stateOf(open!.id)]).toEqual(["dead", "waiting"]);
        expect(await logged()).toEqual([]);
        expect((await store.listEvents()).filter((e) => e.jobId === expired.id).map((e) => e.type)).toEqual(["job.enqueued", "job.expired"]);
        expect([await v.listJobEvents(expired.id), await v.listJobEvents(done!.id)]).toEqual([[], []]);
        expect((await v.countJobs()).expired).toBe(0);
      });

      it("a retried expired job is open again and is not deleted as expired", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const job = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        await conveyor.retry(job.id);
        expect(await store.deleteFinishedBefore(T + 1_000_000, 100)).toBe(0);
        expect(await v.getJob(job.id)).toMatchObject({ state: "waiting", finishedAt: null });
      });

      it("an expired job is kept while a dependent is unfinished; a flow's verdict goes once the flow has no jobs left", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const flow = await conveyor.enqueueFlow({
          jobs: [
            { key: "first", queue: "f", name: "x", expireAfterMs: 10 },
            { key: "after", queue: "g", name: "y", dependsOn: [{ key: "first", onFailure: "continue" }] },
          ],
        });
        const [first, after] = flow.jobs;
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        expect((await v.getJob(after!.id))?.state).toBe("waiting"); // continue: released, unfinished
        expect(await v.getFlowOutcome(flow.id)).toMatchObject({ event: "flow.failed", reason: "cancelled", jobId: first!.id });
        const far = T + 1_000_000;
        expect(await store.deleteFinishedBefore(far, 100)).toBe(0);
        expect((await v.getJob(first!.id))?.state).toBe("expired");
        const l = (await v.claimNext({ queues: ["g"], workerId: "w", leaseToken: "g1", leaseExpiresAt: far, now: T + 20 }))!;
        await v.completeJob(l.job.id, "g1", null, T + 20);
        expect(await store.deleteFinishedBefore(far, 100)).toBe(2);
        expect(await v.listFlowJobs(flow.id)).toEqual([]);
        expect(await v.getFlowOutcome(flow.id)).toBeUndefined();
      });
    });

    describe("suspended tenants", () => {
      it("the sweep, the janitor and every deadline change leave a suspended tenant alone (tenant_unavailable), changing nothing", async () => {
        await store.insertTenant({ id: A, name: "acme", status: "active", createdAt: T, updatedAt: T });
        const clock = new ManualClock(T);
        const a = await new Conveyor({ store, clock }).forTenant(A);
        const expired = await a.enqueue({ queue: "q", name: "x", expiresAt: T + 10 });
        const overdue = await a.enqueue({ queue: "q", name: "y", expiresAt: T + 20 });
        clock.advance(10);
        await store.expireOverdue(clock.now(), 10);
        clock.advance(10);
        await store.setTenantStatus(A, "suspended", T);
        const before = await dump(store);
        const refused = new TenantUnavailableError(A, "suspended");
        await expect(store.forTenant(A).expireOverdue(clock.now(), 10)).rejects.toThrow(refused);
        await expect(a.enqueue({ queue: "q", name: "z", expireAfterMs: 1_000 })).rejects.toThrow(refused);
        await expect(a.retry(expired.id, { expiresAt: T + 60_000 })).rejects.toThrow(refused);
        await expect(a.updateQueue("q", { defaultExpireAfterMs: 5_000 })).rejects.toThrow(refused);
        expect((await store.expireOverdue(clock.now(), 10)).jobs).toEqual([]);
        expect(await store.deleteFinishedBefore(T + 1_000_000, 100)).toBe(0);
        expect(await dump(store)).toEqual(before);
        await store.setTenantStatus(A, "active", T);
        expect((await store.expireOverdue(clock.now(), 10)).jobs.map((t) => t.job.id)).toEqual([overdue.id]);
      });
    });

    describe("the claim", () => {
      it("never takes a job whose deadline has come, even before any sweep: it takes the next one", async () => {
        const [urgent, plain] = await insert(makeJob({ priority: 10, expiresAt: T + 100 }), makeJob({ priority: 0 }));
        // At the deadline itself the job is already too late (a job may start only before it).
        const got = await claim(T + 100);
        expect(got?.job.id).toBe(plain!.id);
        expect(await claim(T + 100)).toBeUndefined();
        // Refused, not expired: only the sweep changes its state.
        expect(await stateOf(urgent!.id)).toBe("waiting");
        expect(shape(await logged())).toEqual([["job.claimed", plain!.id, null]]);
      });

      it("takes a job one millisecond before its deadline", async () => {
        const [j] = await insert(makeJob({ expiresAt: T + 100 }));
        expect((await claim(T + 99))?.job).toMatchObject({ id: j!.id, state: "active", expiresAt: T + 100, attempts: 1 });
      });
    });

    describe("the sweep", () => {
      it("expires overdue waiting and delayed jobs: state, finish time, history, and one job.expired each, earliest deadline first", async () => {
        const [w, d, later, none, running] = await insert(
          makeJob({ expiresAt: T + 50 }),
          makeJob({ state: "delayed", runAt: T + 200, expiresAt: T + 20 }),
          makeJob({ expiresAt: T + 10_000 }),
          makeJob(),
          makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 30_000, workerId: "w", attempts: 1, startedAt: T, expiresAt: T + 10 }),
        );
        const res = await store.expireOverdue(T + 60, 100);
        expect(ids(res)).toEqual([
          [d!.id, "delayed"],
          [w!.id, "waiting"],
        ]);
        expect(res.dependents).toEqual([]);
        for (const j of [d!, w!]) {
          expect(await v.getJob(j.id)).toMatchObject({ state: "expired", finishedAt: T + 60, updatedAt: T + 60, attempts: 0, startedAt: null, expiresAt: j.expiresAt });
        }
        expect((await v.listJobEvents(w!.id)).map((e) => [e.type, e.data, e.at]).at(-1)).toEqual(["expired", { previousState: "waiting", expiresAt: T + 50 }, T + 60]);
        expect((await v.listJobEvents(d!.id)).map((e) => [e.type, e.data]).at(-1)).toEqual(["expired", { previousState: "delayed", expiresAt: T + 20 }]);
        const events = await logged();
        expect(shape(events)).toEqual([
          ["job.expired", d!.id, null],
          ["job.expired", w!.id, null],
        ]);
        expect(events.map((e) => (e.data as { from: string }).from)).toEqual(["delayed", "waiting"]);
        expect(res.events.map((e) => e.uid)).toEqual(events.map((e) => e.uid));
        // Not yet due, no deadline, and running: untouched.
        expect([await stateOf(later!.id), await stateOf(none!.id), await stateOf(running!.id)]).toEqual(["waiting", "waiting", "active"]);
        expect((await v.countJobs("q")).expired).toBe(2);
        // Nothing left to do: a second pass changes and records nothing.
        expect(await store.expireOverdue(T + 60, 100)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect(await logged()).toEqual([]);
      });

      it("a tenant's view expires only that tenant's jobs, the same way", async () => {
        const [j] = await insert(makeJob({ expiresAt: T + 1 }));
        const res = await v.expireOverdue(T + 1, 10);
        expect(ids(res)).toEqual([[j!.id, "waiting"]]);
        expect(shape(await logged())).toEqual([["job.expired", j!.id, null]]);
        expect(await stateOf(j!.id)).toBe("expired");
      });

      it("works in bounded batches, earliest deadline first", async () => {
        const jobs = await insert(...[5, 1, 4, 2, 3].map((n) => makeJob({ expiresAt: T + n })));
        const byDeadline = [...jobs].sort((a, b) => a.expiresAt! - b.expiresAt!).map((j) => j.id);
        const batches: string[][] = [];
        for (let i = 0; i < 4; i++) batches.push((await store.expireOverdue(T + 10, 2)).jobs.map((t) => t.job.id));
        expect(batches).toEqual([byDeadline.slice(0, 2), byDeadline.slice(2, 4), byDeadline.slice(4), []]);
        expect(shape(await logged()).map((e) => (e as unknown[])[1])).toEqual(byDeadline);
      });

      it("settles an expired job's dependents (fail: cancelled, ignore: released), decides their flows' verdicts, and frees its unique key", async () => {
        const [parent] = await insert(makeJob({ expiresAt: T + 10, uniqueKey: "k" }));
        const onFail = makeJob({ state: "blocked" });
        const onIgnore = makeJob({ state: "blocked" });
        await v.insertJobs([onFail, onIgnore], [], [
          { childId: onFail.id, parentId: parent!.id, onFailure: "fail" },
          { childId: onIgnore.id, parentId: parent!.id, onFailure: "ignore" },
        ]);
        // A flow job that depends on the parent (outside the flow), and one after it in the flow.
        const f1 = makeJob({ state: "blocked", flowId: "f", flowKey: "one" });
        const f2 = makeJob({ state: "blocked", flowId: "f", flowKey: "two" });
        await v.insertFlow({
          id: "f",
          jobs: [f1, f2],
          dependencies: [
            { childId: f1.id, parentId: parent!.id, onFailure: "fail" },
            { childId: f2.id, parentId: f1.id, onFailure: "fail" },
          ],
          events: [],
        });
        await logged();

        const res = await store.expireOverdue(T + 10, 10);
        expect(ids(res)).toEqual([[parent!.id, "waiting"]]);
        expect(res.dependents.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([
          [onFail.id, "cancelled", parent!.id],
          [onIgnore.id, "waiting", parent!.id],
          [f1.id, "cancelled", parent!.id],
          [f2.id, "cancelled", f1.id],
        ]);
        expect(await v.getJob(onFail.id)).toMatchObject({ state: "cancelled", terminatedBy: parent!.id, lastError: `dependency ${parent!.id} expired before it started` });
        expect(res.flowOutcomes.map((o) => [o.flowId, o.event, o.reason, o.jobId])).toEqual([["f", "flow.failed", "cancelled", f1.id]]);
        expect(shape(await logged())).toEqual([
          ["job.expired", parent!.id, null],
          ["job.cancelled", onFail.id, parent!.id],
          ["job.unblocked", onIgnore.id, parent!.id],
          ["job.cancelled", f1.id, parent!.id],
          ["job.cancelled", f2.id, f1.id],
          ["flow.failed", "f"],
        ]);
        // The ignore dependent doesn't see the expired dependency; a continue one would.
        expect(await v.listDependencyJobs(onIgnore.id, { visibleOnly: true })).toEqual([]);
        // Expired is finished: its unique key is free for a new job.
        const again = makeJob({ uniqueKey: "k" });
        expect((await v.insertJobs([again], [])).jobs.map((j) => j.id)).toEqual([again.id]);
      });

      it("is fair between tenants, and leaves a suspended tenant's jobs alone", async () => {
        for (const id of [A, B]) await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const va = store.forTenant(A);
        const vb = store.forTenant(B);
        // A: ten jobs overdue long ago; B: one, due later than all of them.
        await va.insertJobs(Array.from({ length: 10 }, (_, i) => makeJob({ tenantId: A, id: `a-${i}`, expiresAt: T - 1000 + i })), []);
        await vb.insertJob(makeJob({ tenantId: B, id: "b-1", expiresAt: T }));
        const first = await store.expireOverdue(T, 4);
        // Two tenants with overdue jobs: a share of 2 each (B has only one).
        expect(first.jobs.map((t) => t.job.id).sort()).toEqual(["a-0", "a-1", "b-1"]);
        expect(first.jobs.map((t) => t.job.tenantId).sort()).toEqual([A, A, B]);
        expect(first.events.map((e) => [e.type, e.tenantId, "job" in e ? e.job.id : null])).toEqual([
          ["job.expired", A, "a-0"],
          ["job.expired", A, "a-1"],
          ["job.expired", B, "b-1"],
        ]);
        // A tenant's view never reaches another's jobs.
        expect((await vb.expireOverdue(T, 100)).jobs).toEqual([]);
        expect((await va.countJobs()).waiting).toBe(8);
        await store.setTenantStatus(A, "suspended", T);
        expect(await store.expireOverdue(T + 1, 100)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        await expect(va.expireOverdue(T + 1, 100)).rejects.toThrow(TenantUnavailableError);
        await store.setTenantStatus(A, "active", T);
        expect((await store.expireOverdue(T + 1, 100)).jobs).toHaveLength(8);
      });

      it("leaves a job claimed before its deadline alone: it runs to the end and completes", async () => {
        const [j] = await insert(makeJob({ expiresAt: T + 10 }));
        const lease = (await claim(T + 5))!;
        expect(await store.expireOverdue(T + 1_000, 100)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect(await stateOf(j!.id)).toBe("active");
        expect(await v.extendLease(j!.id, lease.job.leaseToken!, T + 60_000, T + 1_000)).toBe(true);
        expect((await v.completeJob(j!.id, lease.job.leaseToken!, { ok: true }, T + 2_000))?.job).toMatchObject({ state: "completed", expiresAt: T + 10 });
        expect(await store.expireOverdue(T + 3_000, 100)).toMatchObject({ jobs: [] });
        expect(shape(await logged()).map((e) => (e as unknown[])[0])).toEqual(["job.claimed", "job.completed"]);
      });

      it("an absolute deadline bounds every attempt: a retry due after it is expired instead of run", async () => {
        const [j] = await insert(makeJob({ expiresAt: T + 10 }));
        const lease = (await claim(T))!;
        await v.scheduleRetry(j!.id, lease.job.leaseToken!, "boom", T + 20, T + 1);
        await store.promoteDelayed(T + 20, 10);
        expect(await claim(T + 20)).toBeUndefined();
        expect(ids(await store.expireOverdue(T + 20, 10))).toEqual([[j!.id, "waiting"]]);
        // Its last attempt's error is kept.
        expect(await v.getJob(j!.id)).toMatchObject({ state: "expired", attempts: 1, lastError: "boom" });
      });

      it("a blocked job released after its absolute deadline never runs", async () => {
        const [parent] = await insert(makeJob());
        const child = makeJob({ state: "blocked", expiresAt: T + 10 });
        await v.insertJobs([child], [], [{ childId: child.id, parentId: parent!.id, onFailure: "fail" }]);
        const lease = (await claim(T))!;
        // Blocked jobs are not the sweep's: the deadline is checked once the job could run.
        expect((await store.expireOverdue(T + 15, 10)).jobs).toEqual([]);
        await v.completeJob(parent!.id, lease.job.leaseToken!, null, T + 20);
        expect(await stateOf(child.id)).toBe("waiting");
        expect(await claim(T + 20)).toBeUndefined();
        expect(ids(await store.expireOverdue(T + 20, 10))).toEqual([[child.id, "waiting"]]);
      });

      it("a job without a deadline behaves as before: never expired, claimed whenever it is due", async () => {
        const [w, d] = await insert(makeJob(), makeJob({ state: "delayed", runAt: T + 1_000 }));
        const far = Date.UTC(9999, 11, 31);
        expect(await store.expireOverdue(far, 100)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect((await claim(far))?.job.id).toBe(w!.id);
        await store.promoteDelayed(far, 10);
        expect((await claim(far))?.job.id).toBe(d!.id);
        expect(shape(await logged()).map((e) => (e as unknown[])[0])).toEqual(["job.claimed", "job.promoted", "job.claimed"]);
      });

      it("an expired job can't be cancelled", async () => {
        const [j] = await insert(makeJob({ expiresAt: T + 1 }));
        await store.expireOverdue(T + 1, 10);
        expect(await v.cancelJob(j!.id, T + 2)).toBeUndefined();
        const conveyor = new Conveyor({ store, clock: new ManualClock(T + 2) });
        await expect(conveyor.cancel(j!.id)).rejects.toThrow(new ConflictError(`job ${j!.id} is already expired`));
        expect(await stateOf(j!.id)).toBe("expired");
      });

      it("Maintenance runs it and publishes job.expired for each job on the bus", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store, clock });
        const job = await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000 });
        const heard: string[] = [];
        conveyor.events.on("job.expired", (j) => heard.push(j.id));
        const maintenance = new Maintenance(conveyor);
        expect(await maintenance.expireOverdue()).toBe(0);
        clock.advance(1_000);
        expect(await maintenance.expireOverdue()).toBe(1);
        expect(heard).toEqual([job.id]);
        expect((await conveyor.getJob(job.id)).state).toBe("expired");
      });

      describe("an injected failure leaves nothing behind", () => {
        const points = [
          { at: "writing a job.expired event", table: "events", type: "job.expired" },
          { at: "writing a history entry", table: "job_events", type: "expired" },
          { at: "settling a dependent", table: "events", type: "job.cancelled" },
        ] as const;
        const sweeps = [
          { name: "the sweep across tenants", run: (s: Store, now: number) => s.expireOverdue(now, 10) },
          { name: "a tenant's view", run: (s: Store, now: number) => s.forTenant(DEFAULT_TENANT).expireOverdue(now, 10) },
        ];
        for (const point of points) {
          for (const sweep of sweeps) {
            it(`${sweep.name}: when ${point.at} fails, nothing changes; once it works, everything does`, async () => {
              const [a, b] = await insert(makeJob({ expiresAt: T + 1 }), makeJob({ state: "delayed", runAt: T + 5, expiresAt: T + 2 }));
              const child = makeJob({ state: "blocked" });
              await v.insertJobs([child], [], [{ childId: child.id, parentId: a!.id, onFailure: "fail" }]);
              await logged();
              const before = await dump(store);
              await failInserts(store, point.table, point.type);
              await expect(sweep.run(store, T + 10)).rejects.toThrow("forced failure");
              expect(await dump(store)).toEqual(before);
              expect(await logged()).toEqual([]);
              await stopFailing(store);
              const res = await sweep.run(store, T + 10);
              expect(ids(res)).toEqual([
                [a!.id, "waiting"],
                [b!.id, "delayed"],
              ]);
              expect(shape(await logged())).toEqual([
                ["job.expired", a!.id, null],
                ["job.expired", b!.id, null],
                ["job.cancelled", child.id, a!.id],
              ]);
            });
          }
        }
      });

      it("racing a claim for the same job: exactly one of them gets it", async () => {
        const rounds = 20;
        let claimed = 0;
        let expired = 0;
        for (let r = 0; r < rounds; r++) {
          const deadline = T + 1_000 * (r + 1);
          const [j] = await insert(makeJob({ expiresAt: deadline }));
          // The claim is in time (by its clock), the sweep is not: both are right to try.
          const [lease, swept] = await Promise.all([claim(deadline - 1), store.expireOverdue(deadline, 10)]);
          const won = swept.jobs.some((t) => t.job.id === j!.id);
          expect(lease !== undefined && won, `round ${r}: claimed and expired`).toBe(false);
          expect(lease !== undefined || won, `round ${r}: neither`).toBe(true);
          expect(await stateOf(j!.id)).toBe(won ? "expired" : "active");
          // The log agrees: this round's job was claimed or expired, not both.
          expect(shape(await logged()), `round ${r}`).toEqual([[won ? "job.expired" : "job.claimed", j!.id, null]]);
          if (won) expired++;
          else claimed++;
        }
        expect(claimed + expired).toBe(rounds);
      });

      it("finds overdue jobs through idx_jobs_expiring, not by scanning jobs", async () => {
        // Many jobs without a deadline, and a few with one: the index holds only the latter.
        await v.insertJobs(Array.from({ length: 2_000 }, () => makeJob()), []);
        await v.insertJobs(Array.from({ length: 5 }, (_, i) => makeJob({ expiresAt: T + i })), []);
        // The sweep's pick (TenantStore.expireDue), as the stores write it.
        const pick = (jobs: string, tenants: string, p: (n: number) => string) =>
          `SELECT j.id, j.state FROM ${jobs} j WHERE j.tenant_id = ${p(1)} AND j.state IN ('waiting', 'delayed') AND j.expires_at <= ${p(2)}
             AND EXISTS (SELECT 1 FROM ${tenants} t WHERE t.id = j.tenant_id AND t.status = 'active') ORDER BY j.expires_at, j.id LIMIT ${p(3)}`;
        let plan: string;
        if (store instanceof SqliteStore) {
          store.db.exec("ANALYZE");
          const rows = store.db.prepare(`EXPLAIN QUERY PLAN ${pick("jobs", "tenants", () => "?")}`).all(DEFAULT_TENANT, T + 10, 100) as { detail: string }[];
          plan = rows.map((r) => r.detail).join("\n");
          expect(plan).toMatch(/SEARCH j USING INDEX idx_jobs_expiring \(tenant_id=\? AND expires_at<\?\)/);
          expect(plan).not.toMatch(/SCAN j\b/);
        } else if (store instanceof PostgresStore) {
          const s = `"${store.schema}"`;
          await store.db.exec(`ANALYZE ${s}.jobs`);
          const sql = pick(`${s}.jobs`, `${s}.tenants`, (n) => `$${n}`);
          plan = (await store.db.query<{ "QUERY PLAN": string }>(`EXPLAIN ${sql}`, [DEFAULT_TENANT, T + 10, 100])).rows.map((r) => r["QUERY PLAN"]).join("\n");
          expect(plan).toMatch(/Index Scan using idx_jobs_expiring on jobs j/);
          expect(plan).not.toMatch(/Seq Scan on jobs/);
        } else throw new Error("unknown store");
        expect((await store.expireOverdue(T + 10, 100)).jobs).toHaveLength(5);
      });
    });
  });
}
