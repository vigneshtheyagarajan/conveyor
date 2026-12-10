// The event log (outbox) contract every Store must meet. Run it with describeOutboxContract(spec)
// from a *.test.ts file (see outbox.test.ts), against every backend.
//
// - Every method that changes jobs or queues records exactly the events eventsFor decides, and
//   returns exactly what it recorded (same uids, same rows, same order).
// - A call that changes nothing records nothing: refused, rolled back, or without the lease.
// - The events are written in the change's own transaction: when writing them fails (forced with
//   a trigger), the change is rolled back with them. If a store wrote its events after committing
//   the change, these tests would find the change made and no events.
// - The helper that writes events refuses to run outside the change's transaction.
// - Positions are given in order and never reused, even after every event row was deleted.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { ConflictError, NotFoundError, ValidationError } from "../../src/core/errors.js";
import type { RecordedEvent } from "../../src/core/events.js";
import type { AuditAction, AuditInput, Job, Schedule } from "../../src/core/types.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { EventOutsideTransactionError, eventRow } from "../../src/storage/shared.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { DependencyEdge } from "../../src/core/types.js";
import type { Store, StoredEvent } from "../../src/storage/store.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeDelivery, makeJob, makeSchedule, makeWebhook, T } from "./store-contract.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

/** Run SQL written with `t(name)` for each table name, in the store's own schema. */
export async function rawExec(store: Store, sql: (t: (table: string) => string) => string): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec(sql((n) => n));
  else if (store instanceof PostgresStore) await store.db.exec(sql((n) => `"${store.schema}".${n}`));
  else throw new Error("unknown store");
}

export async function rawRows(store: Store, sql: (t: (table: string) => string) => string): Promise<Record<string, unknown>[]> {
  if (store instanceof SqliteStore) return store.db.prepare(sql((n) => n)).all() as Record<string, unknown>[];
  if (store instanceof PostgresStore) return (await store.db.query(sql((n) => `"${store.schema}".${n}`))).rows;
  throw new Error("unknown store");
}

/** An audit entry for a group limit change, as Conveyor writes it. */
const groupAudit = (action: AuditAction): AuditInput => ({ actor: { kind: "cli", tokenId: null, requestId: null }, action, targetId: "q", at: T + 1 });

/** Everything a change can touch, to compare before and after. */
async function dump(store: Store): Promise<unknown> {
  const tables: [string, string][] = [
    ["jobs", "id"],
    ["job_events", "id"],
    ["job_dependencies", "child_id, parent_id"],
    ["queues", "name"],
    ["schedules", "id"],
    ["flow_events", "flow_id"],
    ["batches", "id"],
    ["tenants", "id"],
    ["events", "id"],
    ["event_sequence", "id"],
    ["group_limits", "tenant_id, queue, concurrency_key"],
    // A change's audit entry rolls back with it too.
    ["audit_log", "id"],
  ];
  const out: Record<string, unknown> = {};
  for (const [table, key] of tables) out[table] = await rawRows(store, (t) => `SELECT * FROM ${t(table)} ORDER BY ${key}`);
  return out;
}

/** Make every insert of an event of `type` fail, in the database itself. */
export async function failEventsOf(store: Store, type: string): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(`CREATE TRIGGER fail_event BEFORE INSERT ON events WHEN NEW.type = '${type}' BEGIN SELECT RAISE(ABORT, 'forced event failure'); END`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.fail_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced event failure'; END $$;
      CREATE TRIGGER fail_event BEFORE INSERT ON ${s}.events FOR EACH ROW WHEN (NEW.type = '${type}') EXECUTE FUNCTION ${s}.fail_event();`);
  }
}

export async function stopFailing(store: Store): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec("DROP TRIGGER IF EXISTS fail_event");
  else if (store instanceof PostgresStore) await store.db.exec(`DROP FUNCTION IF EXISTS "${store.schema}".fail_event() CASCADE`);
}

const running = (over: Partial<Job> = {}) => makeJob({ state: "active", leaseToken: "tok", leaseExpiresAt: T + 1000, workerId: "w1", attempts: 1, startedAt: T, ...over });

/** [type, job id | queue | flow id, cause] of each event: what the tests compare. */
function shape(events: (RecordedEvent | StoredEvent)[]): unknown[] {
  return events.map((e) => {
    if ("data" in e) {
      const data = e.data as { cause?: string | null; scheduleId?: string };
      if (e.type.startsWith("queue.")) return [e.type, e.queue];
      if (e.type.startsWith("flow.")) return [e.type, e.flowId];
      if (e.type.startsWith("batch.")) return [e.type, (e.data as { batchId: string }).batchId];
      if (e.type === "schedule.fired") return [e.type, e.jobId, data.scheduleId];
      if (e.type === "tenant.log_caps") return [e.type, (e.data as { tenantId: string }).tenantId];
      return [e.type, e.jobId, data.cause ?? null];
    }
    if (e.type === "queue.paused" || e.type === "queue.resumed") return [e.type, e.queue];
    if (e.type === "flow.completed" || e.type === "flow.failed") return [e.type, e.outcome.flowId];
    if (e.type === "batch.completed" || e.type === "batch.failed" || e.type === "batch.cancelled") return [e.type, e.batch.batchId];
    if (e.type === "schedule.fired") return [e.type, e.job.id, e.scheduleId];
    if (e.type === "tenant.log_caps") return [e.type, e.tenantId];
    if (!("from" in e)) throw new Error(`unexpected event ${e.type}`);
    return [e.type, e.job.id, e.cause];
  });
}

export function describeOutboxContract(spec: StoreSpec): void {
  describe(`Outbox contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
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
      for (const j of jobs) await store.forTenant(DEFAULT_TENANT).insertJob(j);
      await logged();
      return jobs;
    }

    /** A blocked job depending on `parents`, inserted with its edges (settled at once if they allow). */
    async function child(parents: Job[], over: Partial<Job> = {}): Promise<Job> {
      const kid = makeJob({ state: "blocked", ...over });
      await store.forTenant(DEFAULT_TENANT).insertJobs([kid], [], parents.map((p): DependencyEdge => ({ childId: kid.id, parentId: p.id, onFailure: "fail" })));
      await logged();
      return kid;
    }

    /**
     * The call recorded exactly `expected`, returned exactly what it recorded, and the log holds
     * nothing else since the last check.
     */
    async function expectRecorded(returned: RecordedEvent[], expected: unknown[]): Promise<void> {
      const stored = await logged();
      expect(shape(returned)).toEqual(expected);
      expect(stored.map((e) => e.uid)).toEqual(returned.map((e) => e.uid));
      // The rows are what eventRow makes of the returned events, in the same order.
      expect(stored.map((e) => ({ type: e.type, jobId: e.jobId, queue: e.queue, flowId: e.flowId, orderKey: e.orderKey, data: e.data, traceparent: e.traceparent, at: e.at }))).toEqual(
        returned.map((e) => {
          const row = eventRow(e);
          return { ...row, data: JSON.parse(row.data) };
        }),
      );
      // SQLite gives positions on insert; PostgreSQL when sequenced.
      if (spec.backend === "sqlite") expect(returned.map((e) => e.position)).toEqual(stored.map((e) => e.position));
      else expect(returned.every((e) => e.position === null)).toBe(true);
      expect(new Set(returned.map((e) => e.uid)).size).toBe(returned.length);
    }

    async function expectNothingRecorded(): Promise<void> {
      expect(shape(await logged())).toEqual([]);
    }

    describe("every change records exactly its events, and returns them", () => {
      it("insertJob", async () => {
        const j = makeJob();
        await expectRecorded(await store.forTenant(DEFAULT_TENANT).insertJob(j), [["job.enqueued", j.id, null]]);
      });

      it("insertJobs: each inserted job, then those settled at once; a job refused for its unique key records nothing", async () => {
        const [done, holder] = await insert(makeJob({ state: "completed" }), makeJob({ uniqueKey: "k" }));
        const plain = makeJob();
        const dup = makeJob({ uniqueKey: "k" });
        const released = makeJob({ state: "blocked" });
        const res = await store.forTenant(DEFAULT_TENANT).insertJobs([plain, dup, released], [], [{ childId: released.id, parentId: done!.id, onFailure: "fail" }]);
        expect(res.jobs.map((j) => j.id)).toEqual([plain.id, holder!.id, released.id]);
        await expectRecorded(res.events, [
          ["job.enqueued", plain.id, null],
          ["job.enqueued", released.id, null],
          ["job.unblocked", released.id, null],
        ]);
      });

      it("insertJobs for a schedule's manual run: schedule.fired in the same transaction", async () => {
        const j = makeJob({ scheduleId: "s1" });
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).insertJobs([j], [], [], { firedSchedule: "s1" })).events, [
          ["job.enqueued", j.id, null],
          ["schedule.fired", j.id, "s1"],
        ]);
      });

      it("insertFlow", async () => {
        const a = makeJob({ flowId: "f", flowKey: "a" });
        const b = makeJob({ flowId: "f", flowKey: "b", state: "blocked" });
        const res = await store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: [a, b], dependencies: [{ childId: b.id, parentId: a.id, onFailure: "fail" }], events: [] });
        await expectRecorded(res.events, [
          ["job.enqueued", a.id, null],
          ["job.enqueued", b.id, null],
        ]);
      });

      it("createBatch and addBatchJobs: each job inserted, then those settled at once", async () => {
        const [done] = await insert(makeJob({ state: "completed" }));
        const a = makeJob({ batchId: "b1" });
        const released = makeJob({ batchId: "b1", state: "blocked" });
        const created = await store.forTenant(DEFAULT_TENANT).createBatch({
          id: "b1",
          name: "b",
          metadata: null,
          open: true,
          createdAt: T,
          jobs: [a, released],
          events: [],
          dependencies: [{ childId: released.id, parentId: done!.id, onFailure: "fail" }],
        });
        await expectRecorded(created.events, [
          ["job.enqueued", a.id, null],
          ["job.enqueued", released.id, null],
          ["job.unblocked", released.id, null],
        ]);
        const later = makeJob({ batchId: "b1" });
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).addBatchJobs("b1", [later], [])).events, [["job.enqueued", later.id, null]]);
        // Creating an empty open batch, or closing one with jobs unfinished, changes no job: nothing is recorded.
        await store.forTenant(DEFAULT_TENANT).createBatch({ id: "b2", name: "b", metadata: null, open: true, createdAt: T, jobs: [], events: [] });
        await store.forTenant(DEFAULT_TENANT).closeBatch("b1", T + 1);
        await expectNothingRecorded();
      });

      it("a batch's finish: after the finishing transition's own events, the batch's event and its callback job's job.enqueued (a close that finishes too)", async () => {
        const a = running({ batchId: "b1" });
        const callback = { queue: "done", name: "cb", data: {}, maxAttempts: 3, backoff: null };
        const v = store.forTenant(DEFAULT_TENANT);
        await v.createBatch({ id: "b1", name: "b", metadata: null, open: false, callback, createdAt: T, jobs: [a], events: [] });
        await logged();
        const done = await v.completeJob(a.id, "tok", null, T + 1);
        const cb = (await v.listJobs({ queue: "done" })).items[0]!;
        await expectRecorded(done!.events, [
          ["job.completed", a.id, null],
          ["batch.completed", "b1"],
          ["job.enqueued", cb.id, null],
        ]);
        await v.createBatch({ id: "b2", name: "b", metadata: null, open: true, callback, createdAt: T, jobs: [], events: [] });
        await logged();
        const closed = await v.closeBatch("b2", T + 2);
        const cb2 = (await v.listJobs({ queue: "done" })).items[0]!;
        await expectRecorded(closed!.events, [
          ["batch.completed", "b2"],
          ["job.enqueued", cb2.id, null],
        ]);
      });

      it("claimNext", async () => {
        const [j] = await insert(makeJob());
        const res = await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w9", leaseToken: "t", leaseExpiresAt: T + 1000, now: T + 1 });
        await expectRecorded(res!.events, [["job.claimed", j!.id, null]]);
        expect(res!.events[0]).toMatchObject({ workerId: "w9", at: T + 1, from: "waiting" });
      });

      it("completeJob: the job, the dependents it released, and the verdict of the flow it finished", async () => {
        const [p] = await insert(running({ flowId: "f", flowKey: "only" }));
        const kid = await child([p!]);
        const res = await store.forTenant(DEFAULT_TENANT).completeJob(p!.id, "tok", { ok: 1 }, T + 2);
        await expectRecorded(res!.events, [
          ["job.completed", p!.id, null],
          ["job.unblocked", kid.id, p!.id],
          ["flow.completed", "f"],
        ]);
      });

      it("scheduleRetry", async () => {
        const [j] = await insert(running());
        const res = await store.forTenant(DEFAULT_TENANT).scheduleRetry(j!.id, "tok", "boom", T + 500, T);
        await expectRecorded(res!.events, [
          ["job.failed", j!.id, null],
          ["job.retrying", j!.id, null],
        ]);
        expect(res!.events[1]).toMatchObject({ error: "boom", delayMs: 500 });
      });

      it("markDead: the job, then the cascade of dependents it cancelled, then the verdict", async () => {
        const [p] = await insert(running({ flowId: "f", flowKey: "p" }));
        const kid = await child([p!]);
        const grandkid = await child([kid]);
        const res = await store.forTenant(DEFAULT_TENANT).markDead(p!.id, "tok", "boom", T + 1);
        await expectRecorded(res!.events, [
          ["job.failed", p!.id, null],
          ["job.dead", p!.id, null],
          ["job.cancelled", kid.id, p!.id],
          ["job.cancelled", grandkid.id, kid.id],
          ["flow.failed", "f"],
        ]);
      });

      it("expireLease: retried, or dead with its consequences", async () => {
        const lease = { leaseToken: "tok", leaseExpiresAt: T + 1000 };
        const [r, d] = await insert(running(), running({ attempts: 3 }));
        const kid = await child([d!]);
        const retried = await store.forTenant(DEFAULT_TENANT).expireLease({ id: r!.id, ...lease, now: T + 2000, error: "lease expired", retryAt: T + 2500, event: null });
        await expectRecorded(retried!.events, [
          ["job.reaped", r!.id, null],
          ["job.failed", r!.id, null],
          ["job.retrying", r!.id, null],
        ]);
        expect(retried!.events[2]).toMatchObject({ delayMs: 500, error: "lease expired" });
        const dead = await store.forTenant(DEFAULT_TENANT).expireLease({ id: d!.id, ...lease, now: T + 2000, error: "lease expired", retryAt: null, event: null });
        await expectRecorded(dead!.events, [
          ["job.reaped", d!.id, null],
          ["job.failed", d!.id, null],
          ["job.dead", d!.id, null],
          ["job.cancelled", kid.id, d!.id],
        ]);
      });

      it("cancelJob, with the cascade", async () => {
        const [j] = await insert(makeJob());
        const kid = await child([j!]);
        const res = await store.forTenant(DEFAULT_TENANT).cancelJob(j!.id, T + 1);
        await expectRecorded(res!.events, [
          ["job.cancelled", j!.id, null],
          ["job.cancelled", kid.id, j!.id],
        ]);
      });

      it("cancelFlow: each unfinished job, dependents outside the flow, the verdict", async () => {
        const a = makeJob({ flowId: "f", flowKey: "a" });
        const b = makeJob({ flowId: "f", flowKey: "b", state: "blocked" });
        await store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: [a, b], dependencies: [{ childId: b.id, parentId: a.id, onFailure: "fail" }], events: [] });
        const outside = await child([b]);
        const res = await store.forTenant(DEFAULT_TENANT).cancelFlow("f", T + 1);
        await expectRecorded(res!.events, [
          ["job.cancelled", a.id, null],
          ["job.cancelled", b.id, null],
          ["job.cancelled", outside.id, b.id],
          ["flow.failed", "f"],
        ]);
      });

      it("retryJob: the job, and the dependents its failure cancelled, brought back", async () => {
        const [p] = await insert(running());
        const kid = await child([p!]);
        await store.forTenant(DEFAULT_TENANT).markDead(p!.id, "tok", "boom", T);
        await logged();
        const res = await store.forTenant(DEFAULT_TENANT).retryJob(p!.id, T + 1);
        await expectRecorded(res!.events, [
          ["job.enqueued", p!.id, null],
          ["job.enqueued", kid.id, p!.id],
        ]);
        expect(res!.events.map((e) => "from" in e && e.from)).toEqual(["dead", "cancelled"]);
      });

      it("releaseLease", async () => {
        const [j] = await insert(running({ workerId: "w7" }));
        const res = await store.forTenant(DEFAULT_TENANT).releaseLease(j!.id, "tok", T + 1);
        await expectRecorded(res!.events, [["job.released", j!.id, null]]);
        expect(res!.events[0]).toMatchObject({ workerId: "w7" });
      });

      it("promoteDelayed: one job.promoted per job, in run_at order", async () => {
        const [later, sooner] = await insert(makeJob({ state: "delayed", runAt: T - 1 }), makeJob({ state: "delayed", runAt: T - 5 }), makeJob({ state: "delayed", runAt: T + 5 }));
        const res = await store.promoteDelayed(T, 10);
        await expectRecorded(res.events, [
          ["job.promoted", sooner!.id, null],
          ["job.promoted", later!.id, null],
        ]);
      });

      it("expireOverdue (the sweep and a tenant's view): one job.expired per job, earliest deadline first, then its dependents", async () => {
        const [later, sooner, notYet] = await insert(makeJob({ expiresAt: T - 1 }), makeJob({ state: "delayed", runAt: T + 5, expiresAt: T - 5 }), makeJob({ expiresAt: T + 5 }));
        const kid = await child([later!]);
        const res = await store.expireOverdue(T, 10);
        await expectRecorded(res.events, [
          ["job.expired", sooner!.id, null],
          ["job.expired", later!.id, null],
          ["job.cancelled", kid.id, later!.id],
        ]);
        const [mine] = await insert(makeJob({ expiresAt: T + 1 }));
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).expireOverdue(T + 5, 10)).events, [
          ["job.expired", mine!.id, null],
          ["job.expired", notYet!.id, null],
        ]);
      });

      it("reconcileBlocked", async () => {
        // Blocked with nothing to wait for: only the sweep can release it.
        const [stuck] = await insert(makeJob({ state: "blocked" }));
        const res = await store.reconcileBlocked(T + 1, 10);
        await expectRecorded(res.events, [["job.unblocked", stuck!.id, null]]);
      });

      it("fireSchedule: job.enqueued and schedule.fired when it fires, nothing when skipped or stale", async () => {
        const s: Schedule = makeSchedule({ nextRunAt: T, overlap: "skip" });
        await store.forTenant(DEFAULT_TENANT).insertSchedule(s);
        const fire = (job: Job, slot: number) => store.forTenant(DEFAULT_TENANT).fireSchedule({ scheduleId: s.id, slot, cron: s.cron, timezone: s.timezone, nextRunAt: slot + 60_000, now: T + 1, job });
        const first = makeJob({ scheduleId: s.id });
        const fired = await fire(first, T);
        expect(fired.outcome).toBe("fired");
        await expectRecorded(fired.events, [
          ["job.enqueued", first.id, null],
          ["schedule.fired", first.id, s.id],
        ]);
        const skipped = await fire(makeJob({ scheduleId: s.id }), T + 60_000); // the first run is unfinished
        expect(skipped).toEqual({ outcome: "skipped", events: [] });
        const stale = await fire(makeJob({ scheduleId: s.id }), T);
        expect(stale).toEqual({ outcome: "stale", events: [] });
        await expectNothingRecorded();
      });

      it("updateQueue: queue.paused and queue.resumed on a change of `paused`, nothing otherwise", async () => {
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: true }, T)).events, [["queue.paused", "q"]]);
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: true }, T + 1)).events, []);
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).updateQueue("q", { concurrency: 3 }, T + 2)).events, []);
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: false, concurrency: 1 }, T + 3)).events, [["queue.resumed", "q"]]);
        await expectRecorded((await store.forTenant(DEFAULT_TENANT).updateQueue("new", { paused: false }, T + 4)).events, []);
      });

      it("setTenantJobLogCaps: tenant.log_caps on a change of the tenant's caps, nothing otherwise", async () => {
        await expectRecorded((await store.setTenantJobLogCaps(DEFAULT_TENANT, { jobBytes: 5000 }, T))!.events, [["tenant.log_caps", DEFAULT_TENANT]]);
        await expectRecorded((await store.setTenantJobLogCaps(DEFAULT_TENANT, { jobBytes: 5000 }, T + 1))!.events, []);
        await expectRecorded((await store.setTenantJobLogCaps(DEFAULT_TENANT, { jobBytes: null }, T + 2))!.events, [["tenant.log_caps", DEFAULT_TENANT]]);
      });

      it("the calls that change neither jobs' states nor queues record nothing", async () => {
        const [j, done] = await insert(running(), makeJob({ state: "completed", finishedAt: T - 10 }));
        expect(await store.forTenant(DEFAULT_TENANT).extendLease(j!.id, "tok", T + 5000, T)).toBe(true);
        expect(await store.forTenant(DEFAULT_TENANT).updateProgress(j!.id, "tok", 0.5, T)).toBe(true); // job.progress is in-process only
        await store.forTenant(DEFAULT_TENANT).appendJobEvent(j!.id, "note", null, T);
        expect(await store.deleteFinishedBefore(T, 10)).toBe(1);
        expect(await store.forTenant(DEFAULT_TENANT).getJob(done!.id)).toBeUndefined();
        await store.forTenant(DEFAULT_TENANT).insertSchedule(makeSchedule());
        await expectNothingRecorded();
      });
    });

    describe("a call that changes nothing records nothing", () => {
      it("without the lease: complete, fail, dead, release, extend, and an expired lease already ended or renewed", async () => {
        const [j] = await insert(running());
        expect(await store.forTenant(DEFAULT_TENANT).completeJob(j!.id, "other", null, T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).scheduleRetry(j!.id, "other", "e", T + 1, T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).markDead(j!.id, "other", "e", T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).releaseLease(j!.id, "other", T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).expireLease({ id: j!.id, leaseToken: "tok", leaseExpiresAt: T + 1, now: T + 2000, error: "e", retryAt: null, event: null })).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).completeJob("nope", "tok", null, T)).toBeUndefined();
        await expectNothingRecorded();
        expect(await store.forTenant(DEFAULT_TENANT).getJob(j!.id)).toMatchObject({ state: "active", leaseToken: "tok" });
      });

      it("nothing to claim, promote, reconcile, expire, cancel or retry", async () => {
        const [done] = await insert(makeJob({ state: "completed" }));
        expect(await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["empty"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1, now: T })).toBeUndefined();
        expect(await store.promoteDelayed(T, 10)).toEqual({ jobs: [], events: [] });
        expect(await store.reconcileBlocked(T, 10)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
        expect(await store.expireOverdue(T, 10)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect(await store.forTenant(DEFAULT_TENANT).expireOverdue(T, 10)).toEqual({ jobs: [], dependents: [], flowOutcomes: [], events: [] });
        expect(await store.forTenant(DEFAULT_TENANT).cancelJob(done!.id, T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).retryJob(done!.id, T)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).cancelFlow("nope", T)).toBeUndefined();
        await expectNothingRecorded();
      });

      it("rolled back: an insert with a missing or failed dependency, a refused retry, refused queue settings", async () => {
        const [deadParent] = await insert(makeJob({ state: "dead" }));
        const a = makeJob({ state: "blocked" });
        await expect(store.forTenant(DEFAULT_TENANT).insertJobs([a], [], [{ childId: a.id, parentId: "missing", onFailure: "fail" }])).rejects.toThrow(ValidationError);
        const b = makeJob({ state: "blocked" });
        await expect(store.forTenant(DEFAULT_TENANT).insertJobs([makeJob(), b], [], [{ childId: b.id, parentId: deadParent!.id, onFailure: "fail" }])).rejects.toThrow(ConflictError);
        const c = makeJob({ flowId: "f", flowKey: "c", state: "blocked" });
        const d = makeJob({ flowId: "f", flowKey: "d" });
        // Not in dependency order: refused before anything is written.
        await expect(store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: [c, d], dependencies: [{ childId: c.id, parentId: d.id, onFailure: "fail" }], events: [] })).rejects.toThrow(ValidationError);
        // A retry refused because its `fail` dependency is still dead.
        const [p] = await insert(running());
        const kid = await child([p!]);
        await store.forTenant(DEFAULT_TENANT).markDead(p!.id, "tok", "boom", T);
        await logged();
        await expect(store.forTenant(DEFAULT_TENANT).retryJob(kid.id, T + 1)).rejects.toThrow(ConflictError);
        await store.forTenant(DEFAULT_TENANT).updateQueue("q", { rateLimitMax: 2, rateLimitIntervalMs: 10 }, T);
        await expect(store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: true, rateLimitIntervalMs: 0 }, T + 1)).rejects.toThrow(ValidationError);
        expect(await store.forTenant(DEFAULT_TENANT).getQueue("q")).toMatchObject({ paused: false, rateLimitIntervalMs: 10 });
        await expectNothingRecorded();
        expect(await store.forTenant(DEFAULT_TENANT).getJob(a.id)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).getJob(b.id)).toBeUndefined();
        expect(await store.forTenant(DEFAULT_TENANT).getJob(c.id)).toBeUndefined();
      });
    });

    describe("the events are written in the change's transaction", () => {
      afterEach(async () => {
        await stopFailing(store);
      });

      // For each kind of change: make writing one of its events fail in the database, and check
      // that nothing at all changed (the job, its history, its dependents, queues, verdicts and
      // the log). Then let it succeed, to show the setup was right.
      const cases: { name: string; fails: string; setup: () => Promise<() => Promise<unknown>> }[] = [
        { name: "insertJob", fails: "job.enqueued", setup: async () => () => store.forTenant(DEFAULT_TENANT).insertJob(makeJob()) },
        {
          name: "insertJobs",
          fails: "job.unblocked",
          setup: async () => {
            const [done] = await insert(makeJob({ state: "completed" }));
            const kid = makeJob({ state: "blocked" });
            return () => store.forTenant(DEFAULT_TENANT).insertJobs([makeJob(), kid], [{ jobId: kid.id, type: "enqueued", data: null, at: T }], [{ childId: kid.id, parentId: done!.id, onFailure: "fail" }]);
          },
        },
        {
          name: "insertFlow",
          fails: "job.enqueued",
          setup: async () => () => store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: [makeJob({ flowId: "f", flowKey: "a" })], dependencies: [], events: [] }),
        },
        {
          name: "createBatch",
          fails: "job.enqueued",
          setup: async () => () =>
            store.forTenant(DEFAULT_TENANT).createBatch({ id: "b1", name: "b", metadata: null, open: false, createdAt: T, jobs: [makeJob({ batchId: "b1" }), makeJob({ batchId: "b1" })], events: [] }),
        },
        {
          name: "addBatchJobs",
          fails: "job.enqueued",
          setup: async () => {
            await store.forTenant(DEFAULT_TENANT).createBatch({ id: "b1", name: "b", metadata: null, open: true, createdAt: T, jobs: [], events: [] });
            return () => store.forTenant(DEFAULT_TENANT).addBatchJobs("b1", [makeJob({ batchId: "b1" })], []);
          },
        },
        {
          name: "closeBatch (finishing)",
          fails: "batch.completed",
          setup: async () => {
            const callback = { queue: "done", name: "cb", data: {}, maxAttempts: 3, backoff: null };
            await store.forTenant(DEFAULT_TENANT).createBatch({ id: "b1", name: "b", metadata: null, open: true, callback, createdAt: T, jobs: [], events: [] });
            return () => store.forTenant(DEFAULT_TENANT).closeBatch("b1", T + 1);
          },
        },
        {
          name: "completeJob (finishing a batch)",
          fails: "batch.completed",
          setup: async () => {
            const callback = { queue: "done", name: "cb", data: {}, maxAttempts: 3, backoff: null };
            const a = running({ batchId: "b2" });
            await store.forTenant(DEFAULT_TENANT).createBatch({ id: "b2", name: "b", metadata: null, open: false, callback, createdAt: T, jobs: [a], events: [] });
            return () => store.forTenant(DEFAULT_TENANT).completeJob(a.id, "tok", null, T + 1);
          },
        },
        {
          name: "claimNext",
          fails: "job.claimed",
          setup: async () => {
            await insert(makeJob());
            return () => store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1, now: T });
          },
        },
        {
          // The failing event is the last one written (a dependent's, then the verdict's): the
          // job's own completion, written earlier in the same transaction, goes too.
          name: "completeJob",
          fails: "flow.completed",
          setup: async () => {
            const [p] = await insert(running({ flowId: "f", flowKey: "p" }));
            await child([p!]);
            return () => store.forTenant(DEFAULT_TENANT).completeJob(p!.id, "tok", { ok: 1 }, T + 1);
          },
        },
        {
          name: "scheduleRetry",
          fails: "job.retrying",
          setup: async () => {
            const [j] = await insert(running());
            return () => store.forTenant(DEFAULT_TENANT).scheduleRetry(j!.id, "tok", "e", T + 100, T);
          },
        },
        {
          name: "markDead",
          fails: "job.cancelled",
          setup: async () => {
            const [p] = await insert(running());
            await child([p!]);
            return () => store.forTenant(DEFAULT_TENANT).markDead(p!.id, "tok", "e", T);
          },
        },
        {
          name: "expireLease",
          fails: "job.dead",
          setup: async () => {
            const [j] = await insert(running({ attempts: 3 }));
            return () => store.forTenant(DEFAULT_TENANT).expireLease({ id: j!.id, leaseToken: "tok", leaseExpiresAt: T + 1000, now: T + 2000, error: "e", retryAt: null, event: { outcome: "dead" } });
          },
        },
        {
          name: "cancelJob",
          fails: "job.cancelled",
          setup: async () => {
            const [j] = await insert(makeJob());
            return () => store.forTenant(DEFAULT_TENANT).cancelJob(j!.id, T);
          },
        },
        {
          name: "cancelFlow",
          fails: "flow.failed",
          setup: async () => {
            await store.forTenant(DEFAULT_TENANT).insertFlow({ id: "f", jobs: [makeJob({ flowId: "f", flowKey: "a" })], dependencies: [], events: [] });
            await logged();
            return () => store.forTenant(DEFAULT_TENANT).cancelFlow("f", T);
          },
        },
        {
          name: "retryJob",
          fails: "job.enqueued",
          setup: async () => {
            const [j] = await insert(makeJob({ state: "dead", finishedAt: T }));
            return () => store.forTenant(DEFAULT_TENANT).retryJob(j!.id, T + 1);
          },
        },
        {
          name: "releaseLease",
          fails: "job.released",
          setup: async () => {
            const [j] = await insert(running());
            return () => store.forTenant(DEFAULT_TENANT).releaseLease(j!.id, "tok", T);
          },
        },
        {
          name: "addJobTags",
          fails: "job.tags_changed",
          setup: async () => {
            const [j] = await insert(makeJob({ state: "completed", finishedAt: T, tags: ["a"] }));
            const audit = { actor: { kind: "cli" as const, tokenId: null, requestId: null }, action: "job.tag" as const, targetId: j!.id, at: T };
            return () => store.forTenant(DEFAULT_TENANT).addJobTags(j!.id, ["b"], T + 1, audit);
          },
        },
        {
          name: "removeJobTags",
          fails: "job.tags_changed",
          setup: async () => {
            const [j] = await insert(running({ tags: ["a", "b"] }));
            return () => store.forTenant(DEFAULT_TENANT).removeJobTags(j!.id, ["a"], T + 1);
          },
        },
        {
          // The whole batch: the jobs cancelled before the failing one, and the call's audit entry.
          name: "applyBulk",
          fails: "job.cancelled",
          setup: async () => {
            await insert(makeJob({ tags: ["b"] }), makeJob({ tags: ["b"] }), running({ tags: ["b"] }));
            const view = store.forTenant(DEFAULT_TENANT);
            return async () => {
              const found = await view.bulkCandidates("cancel", { tags: ["b"] }, undefined, 10);
              const audit = { actor: { kind: "cli" as const, tokenId: null, requestId: null }, action: "jobs.bulk_cancel" as const, targetId: "bulk-1", at: T };
              return view.applyBulk({ action: "cancel", filter: { tags: ["b"] }, candidates: found.jobs, moreMatched: found.more, cap: 10, now: T, audit });
            };
          },
        },
        {
          name: "promoteDelayed",
          fails: "job.promoted",
          setup: async () => {
            await insert(makeJob({ state: "delayed", runAt: T - 1 }));
            return () => store.promoteDelayed(T, 10);
          },
        },
        {
          name: "expireOverdue",
          fails: "job.expired",
          setup: async () => {
            await insert(makeJob({ expiresAt: T - 1 }));
            return () => store.expireOverdue(T, 10);
          },
        },
        {
          name: "expireOverdue (a tenant's view)",
          fails: "job.expired",
          setup: async () => {
            await insert(makeJob({ state: "delayed", runAt: T + 5, expiresAt: T - 1 }));
            return () => store.forTenant(DEFAULT_TENANT).expireOverdue(T, 10);
          },
        },
        {
          name: "reconcileBlocked",
          fails: "job.unblocked",
          setup: async () => {
            await insert(makeJob({ state: "blocked" }));
            return () => store.reconcileBlocked(T, 10);
          },
        },
        {
          name: "fireSchedule",
          fails: "schedule.fired",
          setup: async () => {
            const s = makeSchedule({ nextRunAt: T });
            await store.forTenant(DEFAULT_TENANT).insertSchedule(s);
            return () => store.forTenant(DEFAULT_TENANT).fireSchedule({ scheduleId: s.id, slot: T, cron: s.cron, timezone: s.timezone, nextRunAt: T + 60_000, now: T, job: makeJob({ scheduleId: s.id }) });
          },
        },
        {
          name: "setGroupLimit",
          fails: "group.limit_set",
          setup: async () => {
            await store.forTenant(DEFAULT_TENANT).setGroupLimit("q", "k", 1, T);
            return () => store.forTenant(DEFAULT_TENANT).setGroupLimit("q", "k", 3, T + 1, groupAudit("group_limit.set"));
          },
        },
        {
          name: "deleteGroupLimit",
          fails: "group.limit_removed",
          setup: async () => {
            await store.forTenant(DEFAULT_TENANT).setGroupLimit("q", "k", 1, T);
            return () => store.forTenant(DEFAULT_TENANT).deleteGroupLimit("q", "k", T + 1, groupAudit("group_limit.delete"));
          },
        },
        {
          name: "setTenantJobLogCaps",
          fails: "tenant.log_caps",
          setup: async () => () => store.setTenantJobLogCaps(DEFAULT_TENANT, { attemptBytes: 5000 }, T + 1),
        },
        {
          name: "updateQueue",
          fails: "queue.paused",
          setup: async () => {
            await store.forTenant(DEFAULT_TENANT).updateQueue("q", { concurrency: 1 }, T);
            return () => store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: true, concurrency: 5 }, T + 1);
          },
        },
      ];

      for (const c of cases) {
        it(`${c.name}: when writing ${c.fails} fails, the change is rolled back with it`, async () => {
          const run = await c.setup();
          await logged();
          const before = await dump(store);
          await failEventsOf(store, c.fails);
          await expect(run()).rejects.toThrow("forced event failure");
          expect(await dump(store)).toEqual(before);
          await stopFailing(store);
          await run();
          expect((await logged()).map((e) => e.type)).toContain(c.fails);
        });
      }

      it("the helper that writes events refuses to run outside the change's transaction", async () => {
        // The writer of events: the connection (SQLite) or the event log (PostgreSQL) every tenant view shares.
        const owner = (store as unknown as { c?: { recordEvents: (...args: unknown[]) => unknown }; log?: { recordEvents: (...args: unknown[]) => unknown } });
        const writer = owner.c ?? owner.log!;
        const write = writer.recordEvents.bind(writer);
        const transition = { kind: "queue-update", before: undefined, after: { name: "q", paused: true }, patch: { paused: true }, at: T };
        if (store instanceof SqliteStore) {
          expect(() => write(transition)).toThrow(EventOutsideTransactionError);
        } else if (store instanceof PostgresStore) {
          // On the pool, outside any transaction:
          await expect(write(store.db, transition)).rejects.toThrow(EventOutsideTransactionError);
          // With a transaction's client kept past its end, as code writing after commit would:
          let client: unknown;
          await store.db.transaction(async (tx) => {
            client = tx;
          });
          await expect(write(client, transition)).rejects.toThrow(EventOutsideTransactionError);
        }
        await expectNothingRecorded();
      });
    });

    describe("positions", () => {
      it("are given in order, one per event, and never reused, even after every event row was deleted", async () => {
        for (let i = 0; i < 3; i++) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob());
        const first = await logged();
        expect(first.map((e) => e.position)).toEqual([1, 2, 3]);
        await rawExec(store, (t) => `DELETE FROM ${t("events")}`);
        const j = makeJob();
        await store.forTenant(DEFAULT_TENANT).insertJob(j);
        await store.forTenant(DEFAULT_TENANT).updateQueue("q", { paused: true }, T);
        const next = await logged();
        expect(next.map((e) => [e.position, e.type])).toEqual([
          [4, "job.enqueued"],
          [5, "queue.paused"],
        ]);
        expect(await store.listEvents({ after: 4 })).toEqual([next[1]]);
        expect(await store.listEvents({ after: 0, limit: 1 })).toEqual([next[0]]);
      });

      it("a job's events are in the order they happened", async () => {
        const [j] = await insert(makeJob());
        await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1000, now: T });
        await store.forTenant(DEFAULT_TENANT).scheduleRetry(j!.id, "t", "e", T, T);
        await store.promoteDelayed(T, 10);
        await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t2", leaseExpiresAt: T + 1000, now: T });
        await store.forTenant(DEFAULT_TENANT).completeJob(j!.id, "t2", null, T);
        const events = await logged();
        expect(events.map((e) => e.type)).toEqual(["job.claimed", "job.failed", "job.retrying", "job.promoted", "job.claimed", "job.completed"]);
        expect(events.map((e) => e.position)).toEqual([...events.map((e) => e.position)].sort((a, b) => a! - b!));
      });

      if (spec.backend === "postgres") {
        it("PostgreSQL: events have no position until sequenced; sequenceEvents numbers them in id order, and only once", async () => {
          for (let i = 0; i < 3; i++) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob());
          expect(await store.listEvents()).toEqual([]);
          const raw = await rawRows(store, (t) => `SELECT id, position FROM ${t("events")} ORDER BY id`);
          expect(raw.map((r) => r.position)).toEqual([null, null, null]);
          expect(await store.sequenceEvents(2)).toBe(2);
          expect(await store.sequenceEvents(10)).toBe(1);
          expect(await store.sequenceEvents(10)).toBe(0);
          const after = await rawRows(store, (t) => `SELECT id, position FROM ${t("events")} ORDER BY id`);
          expect(after.map((r) => Number(r.position))).toEqual([1, 2, 3]);
        });
      }
    });

    describe("consumers", () => {
      /** n events: n jobs inserted, each with its job.enqueued. */
      async function produce(n: number, over: Partial<Job> = {}): Promise<Job[]> {
        const jobs = Array.from({ length: n }, () => makeJob(over));
        for (const j of jobs) await store.forTenant(DEFAULT_TENANT).insertJob(j);
        await store.sequenceEvents(100_000);
        return jobs;
      }
      const consume = (name: string, limit: number, handle: (events: StoredEvent[]) => void = () => {}) => store.consumeEvents(name, limit, handle, T);

      it("register: from the start (before the oldest event left) or the end (after the last position given); again, the cursor is kept", async () => {
        await produce(3);
        expect(await store.registerConsumer("from-end", "end", T)).toEqual({ tenantId: "", name: "from-end", position: 3, updatedAt: T });
        expect(await store.registerConsumer("from-start", "start", T)).toEqual({ tenantId: "", name: "from-start", position: 0, updatedAt: T });
        // Registering again changes nothing.
        expect(await store.registerConsumer("from-end", "start", T + 1)).toEqual({ tenantId: "", name: "from-end", position: 3, updatedAt: T });
        // After retention deleted the first two: "start" is before the oldest left.
        await store.deleteConsumer("from-start");
        await store.consumeEvents("from-end", 10, () => {}, T);
        expect((await store.pruneEvents(T + 1, 2, 0)).expired).toBe(2);
        expect(await store.registerConsumer("late", "start", T)).toMatchObject({ position: 2 });
        expect((await store.listConsumers()).map((c) => [c.name, c.position])).toEqual([
          ["from-end", 3],
          ["late", 2],
        ]);
        expect(await store.deleteConsumer("late")).toBe(true);
        expect(await store.deleteConsumer("late")).toBe(false);
        // "end" is after the last position given, even when rows before it were deleted.
        expect(await store.registerConsumer("fresh", "end", T)).toMatchObject({ position: 3 });
      });

      it("consume: the events after the cursor, in position order, a batch at a time, then nothing once caught up", async () => {
        const jobs = await produce(5);
        await store.registerConsumer("c", "start", T);
        const seen: string[] = [];
        const collect = (events: StoredEvent[]) => void seen.push(...events.map((e) => e.jobId!));
        expect(await consume("c", 2, collect)).toMatchObject({ status: "consumed", position: 2 });
        expect(await consume("c", 2, collect)).toMatchObject({ status: "consumed", position: 4 });
        expect(await consume("c", 2, collect)).toMatchObject({ status: "consumed", position: 5 });
        expect(await consume("c", 2, collect)).toEqual({ status: "consumed", events: [], position: 5 });
        expect(seen).toEqual(jobs.map((j) => j.id));
        expect((await store.listConsumers())[0]).toEqual({ tenantId: "", name: "c", position: 5, updatedAt: T });
        // Consumers are independent.
        await store.registerConsumer("other", "start", T);
        expect((await consume("other", 100, () => {})) as { events: StoredEvent[] }).toMatchObject({ position: 5 });
      });

      it("stores the consumer's writes and moves its cursor in one transaction", async () => {
        await produce(2);
        const hook = makeWebhook();
        const view = store.forTenant(DEFAULT_TENANT); // a webhook's consumer is its tenant's: it writes that tenant's deliveries
        await view.insertWebhook(hook);
        await view.registerConsumer("fanout", "start", T);
        const res = await view.consumeEvents("fanout", 10, (events) => ({ deliveries: events.map((e) => makeDelivery(hook.id, { id: `d-${e.uid}`, event: e.type })) }), T);
        expect(res).toMatchObject({ status: "consumed", position: 2 });
        expect((await store.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 10)).map((d) => d.event)).toEqual(["job.enqueued", "job.enqueued"]);
      });

      it("a handler that throws stores nothing and leaves the cursor; so does a failed write; an async handler is refused", async () => {
        await produce(2);
        const hook = makeWebhook();
        const view = store.forTenant(DEFAULT_TENANT); // a webhook's consumer is its tenant's: it writes that tenant's deliveries
        await view.insertWebhook(hook);
        await view.registerConsumer("c", "start", T);
        await expect(
          view.consumeEvents("c", 10, () => {
            throw new Error("handler failed");
          }, T),
        ).rejects.toThrow("handler failed");
        // A delivery for a webhook that doesn't exist: the foreign key refuses it, in the same transaction as the cursor.
        await expect(view.consumeEvents("c", 10, () => ({ deliveries: [makeDelivery(hook.id), makeDelivery("no-such-hook")] }), T)).rejects.toThrow();
        await expect(view.consumeEvents("c", 10, (async () => ({})) as never, T)).rejects.toThrow("must be synchronous");
        expect((await view.listConsumers())[0]!.position).toBe(0);
        expect(await store.forTenant(DEFAULT_TENANT).listDeliveries(hook.id, 10)).toEqual([]);
        expect(await view.consumeEvents("c", 10, () => {}, T)).toMatchObject({ status: "consumed", position: 2 });
      });

      it("refuses a consumer that was never registered", async () => {
        await expect(consume("nobody", 10)).rejects.toThrow(NotFoundError);
      });

      it("two consumptions under one name at the same moment never get the same range", async () => {
        await produce(6);
        await store.registerConsumer("c", "start", T);
        const got: number[][] = [];
        const results = await Promise.all(Array.from({ length: 4 }, () => store.consumeEvents("c", 2, (events) => void got.push(events.map((e) => e.position!)), T)));
        // Each either got a range or found the cursor busy (PostgreSQL); none overlap.
        const all = got.flat();
        expect(new Set(all).size).toBe(all.length);
        expect(results.filter((r) => r.status === "consumed").length).toBeGreaterThan(0);
        // Take the rest, one call at a time, until caught up.
        for (;;) {
          const res = await consume("c", 2, (events) => void got.push(events.map((e) => e.position!)));
          if (res.status === "consumed" && res.events.length === 0) break;
        }
        expect(got.flat().toSorted((a, b) => a - b)).toEqual([1, 2, 3, 4, 5, 6]);
      });

      it("listEvents reads from an explicit position without moving any cursor", async () => {
        await produce(4);
        await store.registerConsumer("c", "start", T);
        expect((await store.listEvents({ after: 1, limit: 2 })).map((e) => e.position)).toEqual([2, 3]);
        expect((await store.listConsumers())[0]!.position).toBe(0);
      });
    });

    describe("retention", () => {
      const OLD = T;
      const NOW = T + 10_000;
      /** Events written at `at` (the jobs' creation time). */
      async function produceAt(at: number, n: number): Promise<void> {
        for (let i = 0; i < n; i++) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob({ createdAt: at, updatedAt: at }));
        await store.sequenceEvents(100_000);
      }
      const positions = async () => (await store.listEvents()).map((e) => e.position);

      it("deletes only events older than the window AND at or below every consumer's cursor", async () => {
        await produceAt(OLD, 6);
        await produceAt(NOW, 2); // positions 7-8: inside the window
        await store.registerConsumer("fast", "start", T);
        await store.registerConsumer("slow", "start", T);
        await store.consumeEvents("fast", 100, () => {}, T);
        await store.consumeEvents("slow", 3, () => {}, T);
        // Old and processed by both: 1-3. 4-6 are old but "slow" hasn't processed them.
        expect(await store.pruneEvents(NOW - 1, 100, 0)).toEqual({ expired: 3, trimmed: 0, rows: 5, overCap: 0 });
        expect(await positions()).toEqual([4, 5, 6, 7, 8]);
        await store.consumeEvents("slow", 100, () => {}, T);
        // Now processed by both, but 7-8 are inside the window.
        expect((await store.pruneEvents(NOW - 1, 100, 0)).expired).toBe(3);
        expect(await positions()).toEqual([7, 8]);
      });

      it("with no consumer registered, only the window applies; a limit deletes in batches, oldest first", async () => {
        await produceAt(OLD, 5);
        expect((await store.pruneEvents(NOW, 2, 0)).expired).toBe(2);
        expect(await positions()).toEqual([3, 4, 5]);
        expect((await store.pruneEvents(NOW, 100, 0)).expired).toBe(3);
        expect(await store.eventLogStats()).toMatchObject({ rows: 0, lastPosition: 5, oldestPosition: null });
      });

      it("the row cap deletes processed events even inside the window, never unprocessed ones, and reports what is over it", async () => {
        await produceAt(NOW, 10);
        await store.registerConsumer("c", "start", T);
        await store.consumeEvents("c", 4, () => {}, T);
        // Cap 3: the 4 processed go (though young); the 6 unprocessed stay, 3 over the cap.
        expect(await store.pruneEvents(NOW - 1, 100, 3)).toEqual({ expired: 0, trimmed: 4, rows: 6, overCap: 3 });
        expect(await positions()).toEqual([5, 6, 7, 8, 9, 10]);
        await store.consumeEvents("c", 100, () => {}, T);
        expect(await store.pruneEvents(NOW - 1, 100, 3)).toEqual({ expired: 0, trimmed: 3, rows: 3, overCap: 0 });
        expect(await positions()).toEqual([8, 9, 10]);
      });

      it("keeps the counter: after everything was pruned, positions go on", async () => {
        await produceAt(OLD, 3);
        expect((await store.pruneEvents(NOW, 100, 0)).expired).toBe(3);
        await produceAt(NOW, 1);
        expect(await positions()).toEqual([4]);
      });

      if (spec.backend === "postgres") {
        it("never deletes an event still waiting for its position, however old", async () => {
          await store.forTenant(DEFAULT_TENANT).insertJob(makeJob({ createdAt: OLD, updatedAt: OLD })); // not sequenced
          expect(await store.pruneEvents(NOW, 100, 1)).toMatchObject({ expired: 0, trimmed: 0, rows: 1 });
          expect(await store.eventLogStats()).toMatchObject({ rows: 1, unsequenced: 1, oldestUnsequencedAt: OLD, lastPosition: 0 });
        });
      }
    });

    describe("eventLogStats", () => {
      it("counts rows and gives each consumer's backlog and the time of its oldest unprocessed event", async () => {
        for (const at of [T, T + 1, T + 2]) await store.forTenant(DEFAULT_TENANT).insertJob(makeJob({ createdAt: at }));
        await store.sequenceEvents(100);
        await store.registerConsumer("behind", "start", T);
        await store.registerConsumer("done", "end", T);
        await store.consumeEvents("behind", 1, () => {}, T);
        expect(await store.eventLogStats()).toEqual({
          rows: 3,
          unsequenced: 0,
          oldestUnsequencedAt: null,
          lastPosition: 3,
          oldestPosition: 1,
          consumers: [
            { tenantId: "", name: "behind", position: 1, updatedAt: T, backlog: 2, oldestUnprocessedAt: T + 1 },
            { tenantId: "", name: "done", position: 3, updatedAt: T, backlog: 0, oldestUnprocessedAt: null },
          ],
        });
        if (spec.backend === "postgres") {
          await store.forTenant(DEFAULT_TENANT).insertJob(makeJob({ createdAt: T + 5 })); // unsequenced: every consumer's backlog
          expect(await store.eventLogStats()).toMatchObject({
            rows: 4,
            unsequenced: 1,
            oldestUnsequencedAt: T + 5,
            consumers: [{ backlog: 3, oldestUnprocessedAt: T + 1 }, { backlog: 1, oldestUnprocessedAt: T + 5 }],
          });
        }
      });
    });
  });
}
