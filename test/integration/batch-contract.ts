// The batch contract every Store must meet. Run it with describeBatchContract(spec) from a
// *.test.ts file (see batches.test.ts), against every backend, with the same test names on each.
//
// - A batch's counts are stored (one row), and after every transition of one of its jobs they
//   equal a scan of its jobs by state: expectCounts checks both, every time.
// - They move in the transition's own transaction: a transition that fails (its events, or the
//   batch row's update, forced to fail) leaves the job, the counts and the state as they were.
// - A batch finishes exactly once however its last jobs finish (a test-only trigger logs every
//   finish the database sees); on a real server, the concurrent tests run in separate connections.
// - Creating a batch with its jobs is all or nothing.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { ConflictError, NotFoundError, QuotaExceededError, TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import type { Batch, Job, JobState } from "../../src/core/types.js";
import { JOB_STATES } from "../../src/core/types.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { emptyCounts, type NewBatch, type Store, type StoredEvent, type TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, makeSchedule, T } from "./store-contract.js";

const FINISHED = "('completed', 'failed', 'cancelled')";

/** Log every finish of a batch (a state change into a finished state), in the database itself. */
async function logFinishes(store: Store): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(`
      CREATE TABLE batch_finish_log (batch_id TEXT NOT NULL, state TEXT NOT NULL);
      CREATE TRIGGER log_batch_finish AFTER UPDATE OF state ON batches
        WHEN NEW.state IN ${FINISHED} AND OLD.state NOT IN ${FINISHED}
        BEGIN INSERT INTO batch_finish_log (batch_id, state) VALUES (NEW.id, NEW.state); END;`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE TABLE ${s}.batch_finish_log (batch_id text NOT NULL, state text NOT NULL);
      CREATE FUNCTION ${s}.log_batch_finish() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO ${s}.batch_finish_log (batch_id, state) VALUES (NEW.id, NEW.state); RETURN NEW; END $$;
      CREATE TRIGGER log_batch_finish AFTER UPDATE OF state ON ${s}.batches FOR EACH ROW
        WHEN (NEW.state IN ${FINISHED} AND OLD.state NOT IN ${FINISHED}) EXECUTE FUNCTION ${s}.log_batch_finish();`);
  } else throw new Error("unknown store");
}

/** Make a write to `table` fail in the database itself (BEFORE `op`, for rows matching `when`). */
async function failWrites(store: Store, table: string, op: "INSERT" | "UPDATE", when: string): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(`CREATE TRIGGER forced_failure BEFORE ${op} ON ${table} WHEN ${when} BEGIN SELECT RAISE(ABORT, 'forced failure'); END`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.forced_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced failure'; END $$;
      CREATE TRIGGER forced_failure BEFORE ${op} ON ${s}.${table} FOR EACH ROW WHEN (${when}) EXECUTE FUNCTION ${s}.forced_failure();`);
  } else throw new Error("unknown store");
}

async function stopFailing(store: Store, table: string): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec("DROP TRIGGER IF EXISTS forced_failure");
  else if (store instanceof PostgresStore) await store.db.exec(`DROP TRIGGER IF EXISTS forced_failure ON "${store.schema}".${table}; DROP FUNCTION IF EXISTS "${store.schema}".forced_failure()`);
}

/** Every table a batch call can write, to compare before and after. */
async function dump(store: Store): Promise<unknown> {
  const out: Record<string, unknown> = {};
  for (const [table, key] of [
    ["batches", "id"],
    ["jobs", "id"],
    ["job_events", "id"],
    ["job_dependencies", "child_id, parent_id"],
    ["events", "id"],
    ["audit_log", "id"],
  ] as const) {
    out[table] = await raw(store, `SELECT * FROM {${table}} ORDER BY ${key}`);
  }
  return JSON.parse(JSON.stringify(out, (_k, v) => (typeof v === "bigint" ? Number(v) : v)));
}

let seq = 0;

export function describeBatchContract(spec: StoreSpec): void {
  describe(`Batch contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let store: TenantStore;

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
      await logFinishes(system);
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** A batch to create: jobs (queue "bq" unless given) with its id, their history, no edges. */
    function newBatch(jobs: Partial<Job>[], over: Partial<NewBatch> = {}): NewBatch {
      const id = over.id ?? `batch-${String(++seq).padStart(6, "0")}`;
      const made = jobs.map((j) => makeJob({ queue: "bq", ...j, batchId: id }));
      return {
        id,
        name: "nightly import",
        metadata: { source: "test", n: [1, 2] },
        open: false,
        createdAt: T,
        jobs: made,
        events: made.map((j) => ({ jobId: j.id, type: "enqueued", data: { state: j.state }, at: T })),
        dependencies: [],
        ...over,
      };
    }

    async function getBatch(id: string): Promise<Batch> {
      const b = await store.getBatch(id);
      expect(b, `batch ${id}`).toBeDefined();
      return b!;
    }

    /** The batch's jobs counted by state, by a scan: what the stored counts must always equal. */
    async function scanned(id: string): Promise<Record<JobState, number>> {
      const counts = emptyCounts();
      for (const r of await raw(system, `SELECT state, count(*) AS n FROM {jobs} WHERE batch_id = '${id}' GROUP BY state`)) counts[r.state as JobState] = Number(r.n);
      return counts;
    }

    /** The stored counts are `expected` (other states 0), equal a scan of the jobs, and add up to total. */
    async function expectCounts(id: string, expected: Partial<Record<JobState, number>>): Promise<Batch> {
      const b = await getBatch(id);
      expect(b.counts).toEqual({ ...emptyCounts(), ...expected });
      expect(b.counts, "stored counts against a scan of the jobs").toEqual(await scanned(id));
      expect(b.total).toBe(JOB_STATES.reduce((n, st) => n + b.counts[st], 0));
      return b;
    }

    /** The stored counts alone (after retention removed jobs, a scan of what is left no longer adds up to them). */
    async function expectCountsStored(id: string, expected: Partial<Record<JobState, number>>): Promise<void> {
      expect((await getBatch(id)).counts).toEqual({ ...emptyCounts(), ...expected });
    }

    async function finishes(): Promise<[string, string][]> {
      return (await raw(system, "SELECT batch_id, state FROM {batch_finish_log} ORDER BY batch_id, state")).map((r) => [String(r.batch_id), String(r.state)]);
    }

    /** Lease the next job of `queue` (the lowest id among equals), with token `tok-<id>`. */
    async function claim(queue = "bq", now = T): Promise<Job> {
      const res = await store.claimNext({ queues: [queue], workerId: "w1", leaseToken: `tok-${++seq}`, leaseExpiresAt: now + 1000, now });
      expect(res, `a job to claim in ${queue}`).toBeDefined();
      return res!.job;
    }

    describe("create", () => {
      it("createBatch stores the batch and its jobs in one call: closed (running), counted by state, events as recorded", async () => {
        const b = newBatch([{}, {}, { state: "delayed", runAt: T + 60_000 }]);
        const res = await store.createBatch(b);
        expect(res.batch).toEqual({
          tenantId: DEFAULT_TENANT,
          id: b.id,
          name: "nightly import",
          metadata: { source: "test", n: [1, 2] },
          state: "running",
          callback: null,
          counts: { ...emptyCounts(), waiting: 2, delayed: 1 },
          total: 3,
          createdAt: T,
          updatedAt: T,
          closedAt: T,
          finishedAt: null,
          cancelledAt: null,
        });
        expect(await store.getBatch(b.id)).toEqual(res.batch);
        await expectCounts(b.id, { waiting: 2, delayed: 1 });
        expect(res.jobs).toEqual(b.jobs);
        for (const j of b.jobs) expect((await store.getJob(j.id))?.batchId).toBe(b.id);
        expect(res.events.map((e) => [e.type, "job" in e ? e.job.id : null])).toEqual(b.jobs.map((j) => ["job.enqueued", j.id]));
        await system.sequenceEvents(1000);
        expect((await store.listEvents()).map((e) => e.uid)).toEqual(res.events.map((e) => e.uid));
        expect((await store.listJobEvents(b.jobs[0]!.id)).map((e) => e.type)).toEqual(["enqueued"]);
      });

      it("createBatch open keeps it open (no closedAt); with no jobs its counts are all zero", async () => {
        const b = newBatch([], { open: true, metadata: null });
        const res = await store.createBatch(b);
        expect(res.batch).toMatchObject({ state: "open", closedAt: null, finishedAt: null, total: 0, metadata: null });
        expect(res.jobs).toEqual([]);
        expect(res.events).toEqual([]);
        await expectCounts(b.id, {});
      });

      it("a batch created closed with no jobs finishes at once, as completed", async () => {
        const res = await store.createBatch(newBatch([]));
        expect(res.batch).toMatchObject({ state: "completed", closedAt: T, finishedAt: T, total: 0 });
        expect(await finishes()).toEqual([[res.batch.id, "completed"]]);
      });

      it("dependencies: a job whose dependency has completed is released in the same call and counted where it ended", async () => {
        const done = makeJob({ queue: "other", state: "completed", finishedAt: T });
        const pending = makeJob({ queue: "other" });
        await store.insertJob(done);
        await store.insertJob(pending);
        const b = newBatch([{ state: "blocked" }, { state: "blocked" }]);
        b.dependencies = [
          { childId: b.jobs[0]!.id, parentId: done.id, onFailure: "fail" },
          { childId: b.jobs[1]!.id, parentId: pending.id, onFailure: "fail" },
        ];
        const res = await store.createBatch(b);
        expect(res.settled.map((t) => [t.job.id, t.from, t.job.state])).toEqual([[b.jobs[0]!.id, "blocked", "waiting"]]);
        expect(res.jobs.map((j) => j.state)).toEqual(["waiting", "blocked"]);
        await expectCounts(b.id, { waiting: 1, blocked: 1 });
      });

      it("refuses a job of another batch, one with a unique key and one in a flow, storing nothing", async () => {
        const before = await dump(system);
        const other = newBatch([{}]);
        const wrong = newBatch([{}]);
        wrong.jobs = [...wrong.jobs, other.jobs[0]!];
        await expect(store.createBatch(wrong)).rejects.toThrow(ValidationError);
        await expect(store.createBatch(newBatch([{ uniqueKey: "k" }]))).rejects.toThrow(ValidationError);
        await expect(store.createBatch(newBatch([{ flowId: "f", flowKey: "a" }]))).rejects.toThrow(ValidationError);
        expect(await dump(system)).toEqual(before);
      });

      it("refuses a missing dependency, storing nothing: no batch, no jobs, no history, no events", async () => {
        const before = await dump(system);
        const b = newBatch([{ state: "blocked" }, {}]);
        b.dependencies = [{ childId: b.jobs[0]!.id, parentId: "no-such-job", onFailure: "fail" }];
        await expect(store.createBatch(b)).rejects.toThrow(ValidationError);
        expect(await store.getBatch(b.id)).toBeUndefined();
        expect(await dump(system)).toEqual(before);
      });

      it("insertJob, insertJobs, insertFlow and fireSchedule refuse a job with a batch: jobs join batches through the batch calls only", async () => {
        const { id } = (await store.createBatch(newBatch([], { open: true }))).batch;
        const s = makeSchedule({ nextRunAt: T });
        await store.insertSchedule(s);
        const before = await dump(system);
        await expect(store.insertJob(makeJob({ batchId: id }))).rejects.toThrow(ValidationError);
        await expect(store.insertJobs([makeJob({ batchId: id })], [])).rejects.toThrow(ValidationError);
        const f = makeJob({ flowId: "flow-b", flowKey: "a", batchId: id });
        await expect(store.insertFlow({ id: "flow-b", jobs: [f], dependencies: [], events: [] })).rejects.toThrow(ValidationError);
        const fire = { scheduleId: s.id, slot: T, cron: s.cron, timezone: s.timezone, nextRunAt: T + 60_000, now: T };
        await expect(store.fireSchedule({ ...fire, job: makeJob({ scheduleId: s.id, batchId: id }) })).rejects.toThrow(ValidationError);
        expect(await dump(system)).toEqual(before);
        await expectCounts(id, {});
        // The same fire without a batch goes through.
        expect((await store.fireSchedule({ ...fire, job: makeJob({ scheduleId: s.id }) })).outcome).toBe("fired");
        await expectCounts(id, {});
      });

      it("stores a large batch in one call (several insert statements) and counts every job", async () => {
        const b = newBatch(Array.from({ length: 250 }, (_, i) => (i % 5 === 0 ? { state: "delayed" as const, runAt: T + 1000 } : {})));
        const res = await store.createBatch(b);
        expect(res.events).toHaveLength(250);
        await expectCounts(b.id, { waiting: 200, delayed: 50 });
      });

      it("listBatches pages newest first; getBatch of an unknown id is undefined", async () => {
        const ids: string[] = [];
        for (let i = 0; i < 5; i++) ids.push((await store.createBatch(newBatch([{}]))).batch.id);
        const first = await store.listBatches({ limit: 3 });
        expect(first.items.map((b) => b.id)).toEqual(ids.slice().reverse().slice(0, 3));
        const second = await store.listBatches({ cursor: first.nextCursor!, limit: 3 });
        expect(second.items.map((b) => b.id)).toEqual(ids.slice().reverse().slice(3));
        expect(second.nextCursor).toBeNull();
        expect(await store.getBatch("no-such-batch")).toBeUndefined();
      });
    });

    describe("add and close", () => {
      it("addBatchJobs adds to an open batch and moves its counts; a missing batch is NotFound and a closed one a Conflict, storing nothing", async () => {
        const b = newBatch([{}], { open: true });
        await store.createBatch(b);
        const more = [makeJob({ queue: "bq", batchId: b.id }), makeJob({ queue: "bq", batchId: b.id, state: "delayed", runAt: T + 5000 })];
        const res = await store.addBatchJobs(b.id, more, more.map((j) => ({ jobId: j.id, type: "enqueued", data: null, at: T })));
        expect(res.batch).toMatchObject({ state: "open", total: 3 });
        expect(res.events.map((e) => e.type)).toEqual(["job.enqueued", "job.enqueued"]);
        await expectCounts(b.id, { waiting: 2, delayed: 1 });

        const before = await dump(system);
        await expect(store.addBatchJobs("no-such-batch", [makeJob({ batchId: "no-such-batch" })], [])).rejects.toThrow(NotFoundError);
        await store.closeBatch(b.id, T + 1);
        const afterClose = await dump(system);
        await expect(store.addBatchJobs(b.id, [makeJob({ queue: "bq", batchId: b.id })], [])).rejects.toThrow(ConflictError);
        expect(await dump(system)).toEqual(afterClose);
        expect((before as { jobs: unknown[] }).jobs).toHaveLength(3);
        await expectCounts(b.id, { waiting: 2, delayed: 1 });
      });

      it("closeBatch: open -> running with closedAt; a second close and an unknown batch change nothing", async () => {
        const b = newBatch([{}], { open: true });
        await store.createBatch(b);
        const closed = await store.closeBatch(b.id, T + 7);
        expect(closed?.from).toBe("open");
        expect(closed?.batch).toMatchObject({ state: "running", closedAt: T + 7, updatedAt: T + 7, finishedAt: null, total: 1 });
        expect(await store.closeBatch(b.id, T + 8)).toBeUndefined();
        expect(await store.closeBatch("no-such-batch", T + 8)).toBeUndefined();
        expect(await getBatch(b.id)).toEqual(closed!.batch);
      });

      it("closing a batch whose jobs have all finished finishes it at once, by its jobs' outcomes", async () => {
        const outcomes: [JobState[], Batch["state"]][] = [
          [["completed", "completed"], "completed"],
          [["completed", "dead", "cancelled"], "failed"],
          [["completed", "cancelled"], "cancelled"],
          [[], "completed"],
        ];
        for (const [states, expected] of outcomes) {
          const b = newBatch(states.map((_, i) => ({ queue: `q${i}` })), { open: true });
          await store.createBatch(b);
          for (const [i, state] of states.entries()) {
            const j = await claim(`q${i}`);
            if (state === "completed") await store.completeJob(j.id, j.leaseToken!, null, T + 1);
            else if (state === "dead") await store.markDead(j.id, j.leaseToken!, "boom", T + 1);
            else await store.cancelJob(j.id, T + 1);
          }
          expect((await getBatch(b.id)).state).toBe("open"); // an open batch doesn't finish
          const closed = await store.closeBatch(b.id, T + 2);
          expect(closed?.batch).toMatchObject({ state: expected, closedAt: T + 2, finishedAt: T + 2 });
        }
        expect((await finishes()).map(([, state]) => state).sort()).toEqual(["cancelled", "completed", "completed", "failed"]);
      });

      it("an add and a close at the same moment: the add is either counted or refused with nothing stored", async () => {
        for (let round = 0; round < 5; round++) {
          const b = newBatch([{}], { open: true });
          await store.createBatch(b);
          const extra = makeJob({ queue: "bq", batchId: b.id });
          const [added, closed] = await Promise.allSettled([store.addBatchJobs(b.id, [extra], []), store.closeBatch(b.id, T + 1)]);
          expect(closed.status).toBe("fulfilled");
          expect((closed as PromiseFulfilledResult<unknown>).value).toBeDefined();
          if (added.status === "fulfilled") {
            await expectCounts(b.id, { waiting: 2 });
          } else {
            expect(added.reason).toBeInstanceOf(ConflictError);
            expect(await store.getJob(extra.id)).toBeUndefined();
            await expectCounts(b.id, { waiting: 1 });
          }
          expect((await getBatch(b.id)).state).toBe("running");
        }
      });
    });

    describe("counts follow every transition of their jobs", () => {
      it("claim and complete: waiting -> active -> completed", async () => {
        const b = newBatch([{}, {}]);
        await store.createBatch(b);
        const j = await claim();
        await expectCounts(b.id, { waiting: 1, active: 1 });
        await store.completeJob(j.id, j.leaseToken!, { ok: true }, T + 1);
        await expectCounts(b.id, { waiting: 1, completed: 1 });
        // A transition that changes nothing (the lease is gone) moves nothing.
        expect(await store.completeJob(j.id, j.leaseToken!, null, T + 2)).toBeUndefined();
        await expectCounts(b.id, { waiting: 1, completed: 1 });
      });

      it("fail with a retry, promotion, and fail for good: active -> delayed -> waiting -> active -> dead", async () => {
        const b = newBatch([{}, {}]);
        await store.createBatch(b);
        let j = await claim();
        await store.scheduleRetry(j.id, j.leaseToken!, "try again", T + 100, T + 1);
        await expectCounts(b.id, { waiting: 1, delayed: 1 });
        const promoted = await system.promoteDelayed(T + 100, 100);
        expect(promoted.jobs.map((x) => x.id)).toEqual([j.id]);
        await expectCounts(b.id, { waiting: 2 });
        j = await claim("bq", T + 101);
        await store.markDead(j.id, j.leaseToken!, "boom", T + 102);
        await expectCounts(b.id, { waiting: 1, dead: 1 });
      });

      it("cancel from each unfinished state: blocked, delayed, waiting and active", async () => {
        const parent = makeJob({ queue: "other" });
        await store.insertJob(parent);
        const b = newBatch([{ state: "blocked" }, { state: "delayed", runAt: T + 9000 }, { queue: "w" }, { queue: "a" }]);
        b.dependencies = [{ childId: b.jobs[0]!.id, parentId: parent.id, onFailure: "fail" }];
        await store.createBatch(b);
        const active = await claim("a");
        await expectCounts(b.id, { blocked: 1, delayed: 1, waiting: 1, active: 1 });
        const expected: Partial<Record<JobState, number>> = { blocked: 1, delayed: 1, waiting: 1, active: 1, cancelled: 0 };
        for (const [job, from] of [
          [b.jobs[0]!, "blocked"],
          [b.jobs[1]!, "delayed"],
          [b.jobs[2]!, "waiting"],
          [active, "active"],
        ] as const) {
          await store.cancelJob(job.id, T + 1);
          expected[from]! -= 1;
          expected.cancelled! += 1;
          await expectCounts(b.id, expected);
        }
        expect((await getBatch(b.id)).state).toBe("cancelled");
      });

      it("expireLease (to a retry, and to dead) and releaseLease", async () => {
        const b = newBatch([{ queue: "x" }, { queue: "y" }]);
        await store.createBatch(b);
        let x = await claim("x");
        await store.expireLease({ id: x.id, leaseToken: x.leaseToken, leaseExpiresAt: x.leaseExpiresAt!, now: T + 2000, error: "lost", retryAt: T + 3000, event: null });
        await expectCounts(b.id, { waiting: 1, delayed: 1 });
        await system.promoteDelayed(T + 3000, 10);
        x = await claim("x", T + 3000);
        await store.expireLease({ id: x.id, leaseToken: x.leaseToken, leaseExpiresAt: x.leaseExpiresAt!, now: T + 5000, error: "lost", retryAt: null, event: null });
        await expectCounts(b.id, { waiting: 1, dead: 1 });
        const y = await claim("y", T + 5000);
        await expectCounts(b.id, { active: 1, dead: 1 });
        await store.releaseLease(y.id, y.leaseToken!, T + 5001);
        await expectCounts(b.id, { waiting: 1, dead: 1 });
      });

      it("dependents settled by another job's transition move in their own batch; a retry brings them back", async () => {
        const parents = newBatch([{ queue: "p" }]);
        await store.createBatch(parents);
        const children = newBatch([{ state: "blocked" }, { state: "blocked" }]);
        children.dependencies = children.jobs.map((c) => ({ childId: c.id, parentId: parents.jobs[0]!.id, onFailure: "fail" as const }));
        await store.createBatch(children);
        await expectCounts(children.id, { blocked: 2 });
        const p = await claim("p");
        await store.markDead(p.id, p.leaseToken!, "boom", T + 1);
        await expectCounts(parents.id, { dead: 1 });
        await expectCounts(children.id, { cancelled: 2 });
        expect(await finishes()).toEqual([
          [parents.id, "failed"],
          [children.id, "cancelled"],
        ].sort());
        // Retrying the parent brings the children back (blocked): both batches run again.
        await store.retryJob(p.id, T + 2);
        await expectCounts(parents.id, { waiting: 1 });
        await expectCounts(children.id, { blocked: 2 });
        expect((await getBatch(parents.id)).state).toBe("running");
        expect(await getBatch(children.id)).toMatchObject({ state: "running", finishedAt: null });
        const again = await claim("p", T + 3);
        await store.completeJob(again.id, again.leaseToken!, null, T + 4);
        await expectCounts(parents.id, { completed: 1 });
        await expectCounts(children.id, { waiting: 2 });
      });

      it("a flow cancelled under a batch job, and the reconcile sweep, move the batch job's counts", async () => {
        const flowJob = makeJob({ queue: "f", flowId: "flow-1", flowKey: "a" });
        await store.insertFlow({ id: "flow-1", jobs: [flowJob], dependencies: [], events: [] });
        const other = makeJob({ queue: "o" });
        await store.insertJob(other);
        const b = newBatch([{ state: "blocked" }, { state: "blocked" }]);
        b.dependencies = [
          { childId: b.jobs[0]!.id, parentId: flowJob.id, onFailure: "fail" },
          { childId: b.jobs[1]!.id, parentId: other.id, onFailure: "fail" },
        ];
        await store.createBatch(b);
        await store.cancelFlow("flow-1", T + 1);
        await expectCounts(b.id, { blocked: 1, cancelled: 1 });
        // The other dependency finishes behind the store's back: only the sweep releases its child.
        await raw(system, `UPDATE {jobs} SET state = 'completed', finished_at = ${T + 2} WHERE id = '${other.id}'`);
        const swept = await system.reconcileBlocked(T + 3, 100);
        expect(swept.jobs.map((t) => t.job.id)).toEqual([b.jobs[1]!.id]);
        await expectCounts(b.id, { waiting: 1, cancelled: 1 });
      });

      it("getBatch reads the stored counts, never the jobs: a change behind the store's back is not seen, and retention keeps them", async () => {
        // Two jobs that will complete, and one that will die (retention keeps dead jobs, so the batch row stays).
        const b = newBatch([{}, {}, { queue: "dies" }]);
        await store.createBatch(b);
        await raw(system, `UPDATE {jobs} SET state = 'active' WHERE id = '${b.jobs[0]!.id}'`);
        expect((await getBatch(b.id)).counts).toEqual({ ...emptyCounts(), waiting: 3 });
        await raw(system, `UPDATE {jobs} SET state = 'waiting' WHERE id = '${b.jobs[0]!.id}'`);
        for (let i = 0; i < 2; i++) {
          const j = await claim();
          await store.completeJob(j.id, j.leaseToken!, null, T + 1);
        }
        const d = await claim("dies");
        await store.markDead(d.id, d.leaseToken!, "boom", T + 1);
        expect(await system.deleteFinishedBefore(T + 10, 100)).toBe(2);
        expect(await scanned(b.id)).toEqual({ ...emptyCounts(), dead: 1 });
        // The completed jobs are gone; the batch still says what happened to them.
        expect(await getBatch(b.id)).toMatchObject({ state: "failed", total: 3, counts: { ...emptyCounts(), completed: 2, dead: 1 } });
      });

      it("the database refuses a count below zero", async () => {
        const b = newBatch([{}]);
        await store.createBatch(b);
        await expect(raw(system, `UPDATE {batches} SET jobs_active = jobs_active - 1 WHERE id = '${b.id}'`)).rejects.toThrow();
        await expectCounts(b.id, { waiting: 1 });
      });

      it("a job's batch can't change, nor be another tenant's", async () => {
        const one = newBatch([{}]);
        const two = newBatch([]);
        await store.createBatch(one);
        await store.createBatch(two);
        await expect(raw(system, `UPDATE {jobs} SET batch_id = '${two.id}' WHERE id = '${one.jobs[0]!.id}'`)).rejects.toThrow();
        const other = tenantId("other");
        await system.insertTenant({ id: other, name: "other", status: "active", createdAt: T, updatedAt: T });
        // Through the store, another tenant's batch is one that doesn't exist.
        const foreign = makeJob({ tenantId: other, batchId: two.id });
        await expect(system.forTenant(other).addBatchJobs(two.id, [foreign], [])).rejects.toThrow(NotFoundError);
        expect(await system.forTenant(other).getBatch(two.id)).toBeUndefined();
        // And the database refuses a job joining another tenant's batch.
        await expect(
          raw(system, `INSERT INTO {jobs} (id, queue, name, state, run_at, created_at, updated_at, tenant_id, batch_id) VALUES ('x-raw', 'q', 'x', 'waiting', 0, 0, 0, 'other', '${one.id}')`),
        ).rejects.toThrow();
        await expectCounts(one.id, { waiting: 1 });
      });
    });

    describe("finishing", () => {
      it("finishes when its last job finishes: completed, failed (a job dead) or cancelled (one cancelled, none dead)", async () => {
        const cases: [JobState[], Batch["state"]][] = [
          [["completed", "completed"], "completed"],
          [["dead", "completed"], "failed"],
          [["cancelled", "dead"], "failed"],
          [["cancelled", "completed"], "cancelled"],
        ];
        for (const [states, expected] of cases) {
          const b = newBatch(states.map((_, i) => ({ queue: `f${i}` })));
          await store.createBatch(b);
          for (const [i, state] of states.entries()) {
            expect((await getBatch(b.id)).state).toBe("running");
            const j = await claim(`f${i}`);
            if (state === "completed") await store.completeJob(j.id, j.leaseToken!, null, T + 1 + i);
            else if (state === "dead") await store.markDead(j.id, j.leaseToken!, "boom", T + 1 + i);
            else await store.cancelJob(j.id, T + 1 + i);
          }
          expect(await getBatch(b.id)).toMatchObject({ state: expected, finishedAt: T + states.length, updatedAt: T + states.length });
        }
        expect((await finishes()).map(([, state]) => state).sort()).toEqual(["cancelled", "completed", "failed", "failed"]);
      });

      it("a job of a finished batch revived and cancelled again in one transaction (its other dependency is still dead): the batch stays finished, with no second event or callback job", async () => {
        const x = makeJob({ queue: "px" });
        const y = makeJob({ queue: "py" });
        await store.insertJobs([x, y], [], []);
        const b = newBatch([{ queue: "pd", state: "blocked" }], { callback: { queue: "after-revive", name: "report", data: {}, maxAttempts: 3, backoff: null } });
        const d = b.jobs[0]!;
        b.dependencies = [
          { childId: d.id, parentId: x.id, onFailure: "fail" },
          { childId: d.id, parentId: y.id, onFailure: "fail" },
        ];
        await store.createBatch(b);
        const jx = await claim("px", T + 1);
        await store.markDead(jx.id, jx.leaseToken!, "boom", T + 1); // d cancelled: the batch finishes
        const jy = await claim("py", T + 2);
        await store.markDead(jy.id, jy.leaseToken!, "boom", T + 2);
        const finished = await expectCounts(b.id, { cancelled: 1 });
        expect(finished).toMatchObject({ state: "cancelled", finishedAt: T + 1 });
        const batchEvents = async () => (await raw(system, "SELECT type FROM {events} WHERE type LIKE 'batch.%' ORDER BY id")).map((r) => String(r.type));
        expect(await batchEvents()).toEqual(["batch.cancelled"]);
        // Retrying x revives d (cancelled -> blocked), and y, still dead, cancels it again: a move that nets out.
        const retried = (await store.retryJob(x.id, T + 3))!;
        expect(retried.dependents.map((t) => [t.job.id, t.from, t.job.state])).toEqual([
          [d.id, "cancelled", "blocked"],
          [d.id, "blocked", "cancelled"],
        ]);
        expect(await expectCounts(b.id, { cancelled: 1 })).toMatchObject({ state: "cancelled", finishedAt: T + 1 });
        expect(await batchEvents()).toEqual(["batch.cancelled"]);
        expect((await store.listJobs({ queue: "after-revive" })).items).toHaveLength(1);
      });

      it("a retried job of a finished batch makes it running again, and it finishes again once that job has", async () => {
        const b = newBatch([{}]);
        await store.createBatch(b);
        let j = await claim();
        await store.markDead(j.id, j.leaseToken!, "boom", T + 1);
        expect(await getBatch(b.id)).toMatchObject({ state: "failed", finishedAt: T + 1 });
        await store.retryJob(j.id, T + 2);
        expect(await expectCounts(b.id, { waiting: 1 })).toMatchObject({ state: "running", finishedAt: null });
        j = await claim("bq", T + 3);
        await store.completeJob(j.id, j.leaseToken!, null, T + 4);
        expect(await getBatch(b.id)).toMatchObject({ state: "completed", finishedAt: T + 4 });
        expect(await finishes()).toEqual([
          [b.id, "completed"],
          [b.id, "failed"],
        ]);
      });

      it("many jobs finishing at the same moment: exact counts, and the batch finishes exactly once", async () => {
        for (let round = 0; round < 3; round++) {
          const b = newBatch(Array.from({ length: 20 }, () => ({ queue: `race${round}` })));
          await store.createBatch(b);
          const leased: Job[] = [];
          for (let i = 0; i < 20; i++) leased.push(await claim(`race${round}`));
          await expectCounts(b.id, { active: 20 });
          // Half complete and half die, all at once (separate connections on a real server).
          await Promise.all(leased.map((j, i) => (i % 2 === 0 ? store.completeJob(j.id, j.leaseToken!, null, T + 1) : store.markDead(j.id, j.leaseToken!, "boom", T + 1))));
          await expectCounts(b.id, { completed: 10, dead: 10 });
          expect((await getBatch(b.id)).state).toBe("failed");
          expect((await finishes()).filter(([id]) => id === b.id)).toEqual([[b.id, "failed"]]);
        }
      }, 60_000);

      it("a close and the last job finishing at the same moment finish the batch exactly once", async () => {
        for (let round = 0; round < 5; round++) {
          const b = newBatch([{ queue: `close${round}` }], { open: true });
          await store.createBatch(b);
          const j = await claim(`close${round}`);
          const [closed, completed] = await Promise.all([store.closeBatch(b.id, T + 1), store.completeJob(j.id, j.leaseToken!, null, T + 1)]);
          expect(closed?.from).toBe("open");
          expect(completed?.job.state).toBe("completed");
          expect(await getBatch(b.id)).toMatchObject({ state: "completed", finishedAt: T + 1 });
          expect((await finishes()).filter(([id]) => id === b.id)).toEqual([[b.id, "completed"]]);
        }
      }, 30_000);
    });

    describe("an injected failure leaves nothing behind", () => {
      it("createBatch: a job insert that fails part-way stores no batch, no jobs, no history and no events", async () => {
        await store.createBatch(newBatch([{}])); // something there already, which must stay as it is
        const before = await dump(system);
        await failWrites(system, "jobs", "INSERT", "NEW.name = 'boom'");
        const b = newBatch([{}, {}, { name: "boom" }, {}]);
        await expect(store.createBatch(b)).rejects.toThrow(/forced failure/);
        expect(await dump(system)).toEqual(before);
        expect(await store.getBatch(b.id)).toBeUndefined();
        await stopFailing(system, "jobs");
        // Nothing was left half-done: the same batch can be created now.
        await store.createBatch(b);
        await expectCounts(b.id, { waiting: 4 });
      });

      it("addBatchJobs: a failing job insert adds nothing, and the batch stays open with its counts", async () => {
        const b = newBatch([{}], { open: true });
        await store.createBatch(b);
        const before = await dump(system);
        await failWrites(system, "jobs", "INSERT", "NEW.name = 'boom'");
        const more = [makeJob({ queue: "bq", batchId: b.id }), makeJob({ queue: "bq", name: "boom", batchId: b.id })];
        await expect(store.addBatchJobs(b.id, more, [])).rejects.toThrow(/forced failure/);
        expect(await dump(system)).toEqual(before);
        expect(await expectCounts(b.id, { waiting: 1 })).toMatchObject({ state: "open" });
      });

      it("a transition whose events fail to write leaves the job, the counts and the state as they were", async () => {
        const b = newBatch([{}]);
        await store.createBatch(b);
        const j = await claim();
        const before = await dump(system);
        await failWrites(system, "events", "INSERT", "NEW.type = 'job.completed'");
        await expect(store.completeJob(j.id, j.leaseToken!, null, T + 1)).rejects.toThrow(/forced failure/);
        expect(await dump(system)).toEqual(before);
        expect(await expectCounts(b.id, { active: 1 })).toMatchObject({ state: "running", finishedAt: null });
        await stopFailing(system, "events");
        await store.completeJob(j.id, j.leaseToken!, null, T + 2);
        expect(await expectCounts(b.id, { completed: 1 })).toMatchObject({ state: "completed", finishedAt: T + 2 });
        expect(await finishes()).toEqual([[b.id, "completed"]]);
      });

      it("a failing update of the batch row rolls back the job's transition with it", async () => {
        const b = newBatch([{}]);
        await store.createBatch(b);
        const j = await claim();
        const before = await dump(system);
        await failWrites(system, "batches", "UPDATE", "NEW.jobs_completed > OLD.jobs_completed");
        await expect(store.completeJob(j.id, j.leaseToken!, null, T + 1)).rejects.toThrow(/forced failure/);
        expect(await dump(system)).toEqual(before);
        expect((await store.getJob(j.id))?.state).toBe("active");
        await stopFailing(system, "batches");
        await store.completeJob(j.id, j.leaseToken!, null, T + 2);
        await expectCounts(b.id, { completed: 1 });
      });
    });

    describe("finish events and callback jobs", () => {
      const CALLBACK = { queue: "on-done", name: "report", data: { to: "ops", n: [1] }, maxAttempts: 5, backoff: null };

      /** The batch events of `id` in the log, in log order (sequenced first, for PostgreSQL). */
      async function batchEvents(id: string): Promise<StoredEvent[]> {
        await system.sequenceEvents(100_000);
        return (await store.listEvents()).filter((e) => e.type.startsWith("batch.") && (e.data as { batchId?: string }).batchId === id);
      }

      /** The callback jobs enqueued for batch `id`, oldest first. */
      async function callbackJobs(id: string): Promise<Job[]> {
        const page = await store.listJobs({ queue: CALLBACK.queue, limit: 500 });
        return page.items.filter((j) => (j.payload as { batchId?: string }).batchId === id).reverse();
      }

      /**
       * Batch `id` finished with `outcomes`, in this order: exactly one event per finish, and (with
       * a callback) exactly one callback job per finish, each named by its event. No more, no less.
       */
      async function expectFinishes(id: string, outcomes: string[], withCallback = true): Promise<StoredEvent[]> {
        const events = await batchEvents(id);
        expect(events.map((e) => e.type)).toEqual(outcomes.map((o) => `batch.${o}`));
        expect(events.map((e) => (e.data as { outcome: string }).outcome)).toEqual(outcomes);
        const jobs = await callbackJobs(id);
        if (!withCallback) {
          expect(jobs).toEqual([]);
          expect(events.map((e) => (e.data as { callbackJobId: string | null }).callbackJobId)).toEqual(outcomes.map(() => null));
          return events;
        }
        expect(jobs.map((j) => (j.payload as { outcome: string }).outcome)).toEqual(outcomes);
        expect(events.map((e) => (e.data as { callbackJobId: string | null }).callbackJobId)).toEqual(jobs.map((j) => j.id));
        return events;
      }

      /** Finish a job of `queue` as `how`, returning what the finishing call recorded. */
      async function finish(queue: string, how: "completed" | "dead" | "cancelled", now = T + 1) {
        const j = await claim(queue, now);
        if (how === "completed") return (await store.completeJob(j.id, j.leaseToken!, null, now))!;
        if (how === "dead") return (await store.markDead(j.id, j.leaseToken!, "boom", now))!;
        return (await store.cancelJob(j.id, now))!;
      }

      it("one event per outcome: batch.completed, batch.failed and batch.cancelled, with id, name, final counts and outcome, and the callback job, returned by the finishing call", async () => {
        const cases: [("completed" | "dead" | "cancelled")[], string][] = [
          [["completed", "completed"], "completed"],
          [["completed", "dead"], "failed"],
          [["completed", "cancelled"], "cancelled"],
        ];
        for (const [hows, outcome] of cases) {
          const b = newBatch(hows.map((_, i) => ({ queue: `${outcome}${i}` })), { callback: CALLBACK, name: `nightly ${outcome}` });
          await store.createBatch(b);
          await finish(`${outcome}0`, hows[0]!, T + 1);
          expect(await batchEvents(b.id)).toEqual([]); // not finished yet: nothing
          const last = await finish(`${outcome}1`, hows[1]!, T + 2);
          const [event] = await expectFinishes(b.id, [outcome]);
          const [callback] = await callbackJobs(b.id);
          const counts = hows[1] === "completed" ? { ...emptyCounts(), completed: 2 } : { ...emptyCounts(), completed: 1, [hows[1]!]: 1 };
          expect(event!.data).toEqual({ batchId: b.id, name: `nightly ${outcome}`, outcome, counts, total: 2, createdAt: T, callbackJobId: callback!.id, at: T + 2 });
          expect(event).toMatchObject({ jobId: null, queue: null, flowId: null, orderKey: `batch:${b.id}`, at: T + 2 });
          expect(callback).toMatchObject({
            queue: "on-done",
            name: "report",
            payload: { to: "ops", n: [1], batchId: b.id, outcome },
            state: "waiting",
            maxAttempts: 5,
            runAt: T + 2,
            batchId: null,
          });
          expect((await store.listJobEvents(callback!.id)).map((e) => [e.type, e.data])).toEqual([["enqueued", { state: "waiting", callbackOf: b.id, outcome }]]);
          // The finishing call returned exactly what it recorded: its own events, then the finish's.
          const tail = last.events.slice(-2);
          expect(tail.map((e) => e.type)).toEqual([`batch.${outcome}`, "job.enqueued"]);
          expect(tail.map((e) => e.uid)).toContain(event!.uid);
          expect(await getBatch(b.id)).toMatchObject({ state: outcome, finishedAt: T + 2, callback: CALLBACK });
        }
      });

      it("a batch without a callback records its event with callbackJobId null, and enqueues nothing", async () => {
        const b = newBatch([{ queue: "solo" }]);
        await store.createBatch(b);
        await finish("solo", "completed");
        await expectFinishes(b.id, ["completed"], false);
        expect((await store.listJobs({ limit: 500 })).items.map((j) => j.id)).toEqual([b.jobs[0]!.id]);
      });

      it("closing finishes in the close's transaction: an empty batch, and one whose jobs had all finished; creating one closed and empty too", async () => {
        const empty = newBatch([], { open: true, callback: CALLBACK });
        await store.createBatch(empty);
        const closed = await store.closeBatch(empty.id, T + 3);
        expect(closed!.batch).toMatchObject({ state: "completed", finishedAt: T + 3 });
        expect(closed!.events.map((e) => e.type)).toEqual(["batch.completed", "job.enqueued"]);
        await expectFinishes(empty.id, ["completed"]);

        const done = newBatch([{ queue: "pre" }], { open: true, callback: CALLBACK });
        await store.createBatch(done);
        await finish("pre", "dead");
        await expectFinishes(done.id, []); // open: no finish
        expect((await store.closeBatch(done.id, T + 4))!.events.map((e) => e.type)).toEqual(["batch.failed", "job.enqueued"]);
        await expectFinishes(done.id, ["failed"]);

        const born = newBatch([], { callback: CALLBACK });
        const created = await store.createBatch(born);
        expect(created.batch.state).toBe("completed");
        expect(created.events.map((e) => e.type)).toEqual(["batch.completed", "job.enqueued"]);
        await expectFinishes(born.id, ["completed"]);
      });

      it("a close racing the last completion: exactly one event and one callback job", async () => {
        for (let round = 0; round < 5; round++) {
          const b = newBatch([{ queue: `cr${round}` }], { open: true, callback: CALLBACK });
          await store.createBatch(b);
          const j = await claim(`cr${round}`);
          const [closed, completed] = await Promise.all([store.closeBatch(b.id, T + 1), store.completeJob(j.id, j.leaseToken!, null, T + 1)]);
          // Whichever committed second finished the batch, and only it recorded the finish.
          const recorded = [...closed!.events, ...completed!.events].filter((e) => e.type.startsWith("batch."));
          expect(recorded.map((e) => e.type)).toEqual(["batch.completed"]);
          await expectFinishes(b.id, ["completed"]);
        }
      }, 30_000);

      it("reopen then finish again: a retried job makes the batch running, and its end is a new event and a new callback job", async () => {
        const b = newBatch([{ queue: "ro" }, { queue: "ro2" }], { callback: CALLBACK });
        await store.createBatch(b);
        await finish("ro2", "completed", T + 1);
        const dead = await finish("ro", "dead", T + 2);
        await expectFinishes(b.id, ["failed"]);
        const retried = await store.retryJob(dead.job.id, T + 3);
        expect(retried!.events.filter((e) => e.type.startsWith("batch."))).toEqual([]); // reopening records no finish
        expect(await getBatch(b.id)).toMatchObject({ state: "running", finishedAt: null });
        await finish("ro", "completed", T + 4);
        const events = await expectFinishes(b.id, ["failed", "completed"]);
        expect(events.map((e) => (e.data as { counts: Record<string, number> }).counts)).toEqual([
          { ...emptyCounts(), completed: 1, dead: 1 },
          { ...emptyCounts(), completed: 2 },
        ]);
        expect(new Set(events.map((e) => e.uid)).size).toBe(2);
        // The first callback job is still there, as it was; the second is new.
        expect((await callbackJobs(b.id)).map((j) => j.createdAt)).toEqual([T + 2, T + 4]);
      });

      it("many jobs finishing at the same moment: one event and one callback job", async () => {
        for (let round = 0; round < 3; round++) {
          const b = newBatch(Array.from({ length: 10 }, () => ({ queue: `mf${round}` })), { callback: CALLBACK });
          await store.createBatch(b);
          const leased: Job[] = [];
          for (let i = 0; i < 10; i++) leased.push(await claim(`mf${round}`));
          const results = await Promise.all(leased.map((j) => store.completeJob(j.id, j.leaseToken!, null, T + 1)));
          expect(results.flatMap((r) => r!.events).filter((e) => e.type.startsWith("batch.")).map((e) => e.type)).toEqual(["batch.completed"]);
          await expectFinishes(b.id, ["completed"]);
        }
      }, 60_000);

      it("a batch job's events carry batchId; other jobs' events have no such key, the callback job's included", async () => {
        const b = newBatch([{ queue: "bj" }], { callback: CALLBACK });
        await store.createBatch(b);
        const plain = makeJob({ queue: "plain" });
        await store.insertJob(plain);
        await finish("bj", "completed");
        await system.sequenceEvents(100_000);
        const jobEvents = (await store.listEvents()).filter((e) => e.type.startsWith("job."));
        const of = (id: string) => jobEvents.filter((e) => e.jobId === id).map((e) => (e.data as { job: Record<string, unknown> }).job);
        expect(of(b.jobs[0]!.id).map((j) => j.batchId)).toEqual([b.id, b.id, b.id]); // enqueued, claimed, completed
        expect(of(plain.id).map((j) => "batchId" in j)).toEqual([false]);
        const [callback] = await callbackJobs(b.id);
        expect(of(callback!.id).map((j) => "batchId" in j)).toEqual([false]);
      });

      describe("an injected failure leaves nothing behind: no event, no callback job, no change", () => {
        it("the finish's event fails to write: the last job's completion is rolled back with it", async () => {
          const b = newBatch([{ queue: "fe" }], { callback: CALLBACK });
          await store.createBatch(b);
          const j = await claim("fe");
          const before = await dump(system);
          await failWrites(system, "events", "INSERT", "NEW.type = 'batch.completed'");
          await expect(store.completeJob(j.id, j.leaseToken!, null, T + 1)).rejects.toThrow(/forced failure/);
          expect(await dump(system)).toEqual(before);
          await expectFinishes(b.id, []);
          expect(await expectCounts(b.id, { active: 1 })).toMatchObject({ state: "running" });
          await stopFailing(system, "events");
          await store.completeJob(j.id, j.leaseToken!, null, T + 2);
          await expectFinishes(b.id, ["completed"]);
        });

        it("the callback job fails to insert: the completion, the batch's finish and its event are rolled back", async () => {
          const b = newBatch([{ queue: "fc" }], { callback: CALLBACK });
          await store.createBatch(b);
          const j = await claim("fc");
          const before = await dump(system);
          await failWrites(system, "jobs", "INSERT", "NEW.queue = 'on-done'");
          await expect(store.completeJob(j.id, j.leaseToken!, null, T + 1)).rejects.toThrow(/forced failure/);
          expect(await dump(system)).toEqual(before);
          await expectFinishes(b.id, []);
          expect((await store.getJob(j.id))?.state).toBe("active");
          await stopFailing(system, "jobs");
          await store.completeJob(j.id, j.leaseToken!, null, T + 2);
          await expectFinishes(b.id, ["completed"]);
        });

        it("a close whose finish fails to write its event stays open, with nothing recorded", async () => {
          const b = newBatch([], { open: true, callback: CALLBACK });
          await store.createBatch(b);
          const before = await dump(system);
          await failWrites(system, "events", "INSERT", "NEW.type = 'batch.completed'");
          await expect(store.closeBatch(b.id, T + 1)).rejects.toThrow(/forced failure/);
          expect(await dump(system)).toEqual(before);
          expect((await getBatch(b.id)).state).toBe("open");
          await stopFailing(system, "events");
          expect((await store.closeBatch(b.id, T + 2))?.batch.state).toBe("completed");
          await expectFinishes(b.id, ["completed"]);
        });
      });
    });

    describe("whole-batch cancel and retry", () => {
      const CALLBACK = { queue: "on-done", name: "report", data: {}, maxAttempts: 3, backoff: null };
      const OP = { limit: 100 };
      const audited = (action: "batch.cancel" | "batch.retry", targetId: string) => ({ actor: { kind: "library" as const, tokenId: null, requestId: null }, action, targetId, at: T + 5 });

      /** The batch events of `id` in the log, in order, as [type, outcome or retried]. */
      async function batchLog(id: string): Promise<[string, unknown][]> {
        await system.sequenceEvents(100_000);
        return (await store.listEvents())
          .filter((e) => e.type.startsWith("batch.") && (e.data as { batchId?: string }).batchId === id)
          .map((e) => [e.type, (e.data as { outcome?: string; retried?: number }).outcome ?? (e.data as { retried?: number }).retried]);
      }
      const callbacks = async (id: string) => (await store.listJobs({ queue: "on-done", limit: 500 })).items.filter((j) => (j.payload as { batchId?: string }).batchId === id).reverse();
      const audits = async () => (await store.listAudit({ limit: 100 })).items.map((a) => [a.action, a.targetId]);

      /** A batch whose jobs are: completed, active (leased as `tok-a`), waiting, delayed, and blocked on an outside job. */
      async function mixed(over: Partial<NewBatch> = {}) {
        const outside = makeJob({ queue: "outside" });
        await store.insertJob(outside);
        const b = newBatch([{ queue: "done" }, { queue: "run" }, { queue: "wait" }, { queue: "later", state: "delayed", runAt: T + 60_000 }, { queue: "b", state: "blocked" }], { callback: CALLBACK, ...over });
        b.dependencies = [{ childId: b.jobs[4]!.id, parentId: outside.id, onFailure: "fail" }];
        await store.createBatch(b);
        const done = await claim("done");
        await store.completeJob(done.id, done.leaseToken!, null, T + 1);
        const active = await claim("run");
        return { b, active, outside };
      }

      it("cancelBatch cancels every unfinished job at once (a running one loses its lease), and the batch finishes as cancelled once, with one audit entry", async () => {
        const { b, active } = await mixed();
        // A job outside the batch that depends on one of its jobs is settled by its policy.
        const kid = makeJob({ queue: "kid", state: "blocked" });
        await store.insertJobs([kid], [], [{ childId: kid.id, parentId: b.jobs[2]!.id, onFailure: "fail" }]);
        const res = (await store.cancelBatch(b.id, T + 5, { ...OP, audit: audited("batch.cancel", b.id) }))!;
        expect(res.jobs.map((t) => [t.job.id, t.from, t.job.state])).toEqual([
          [b.jobs[1]!.id, "active", "cancelled"],
          [b.jobs[2]!.id, "waiting", "cancelled"],
          [b.jobs[3]!.id, "delayed", "cancelled"],
          [b.jobs[4]!.id, "blocked", "cancelled"],
        ]);
        expect(res.dependents.map((t) => [t.job.id, t.job.state])).toEqual([[kid.id, "cancelled"]]);
        expect(res.batch).toMatchObject({ state: "cancelled", cancelledAt: T + 5, finishedAt: T + 5 });
        await expectCounts(b.id, { completed: 1, cancelled: 4 });
        // The worker of the running job finds out as with a single cancel: its lease is gone.
        expect(await store.extendLease(active.id, active.leaseToken!, T + 9000, T + 6)).toBe(false);
        expect(await store.completeJob(active.id, active.leaseToken!, null, T + 6)).toBeUndefined();
        expect(res.events.map((e) => e.type)).toEqual(["job.cancelled", "job.cancelled", "job.cancelled", "job.cancelled", "job.cancelled", "batch.cancelled", "job.enqueued"]);
        expect(await batchLog(b.id)).toEqual([["batch.cancelled", "cancelled"]]);
        expect((await callbacks(b.id)).map((j) => (j.payload as { outcome: string }).outcome)).toEqual(["cancelled"]);
        expect(await audits()).toEqual([["batch.cancel", b.id]]);
      });

      it("a batch cancelled with a dead job finishes cancelled, not failed (its counts show the dead job); an open batch is closed by it", async () => {
        const b = newBatch([{ queue: "x" }, { queue: "y" }], { open: true, callback: CALLBACK });
        await store.createBatch(b);
        const x = await claim("x");
        await store.markDead(x.id, x.leaseToken!, "boom", T + 1);
        const res = (await store.cancelBatch(b.id, T + 5, OP))!;
        expect(res.batch).toMatchObject({ state: "cancelled", closedAt: T + 5, counts: { ...emptyCounts(), dead: 1, cancelled: 1 } });
        await system.sequenceEvents(100_000);
        const [finish] = (await store.listEvents()).filter((e) => e.type.startsWith("batch."));
        expect(finish!.data).toMatchObject({ outcome: "cancelled", counts: { ...emptyCounts(), dead: 1, cancelled: 1 } });
        // An open batch whose jobs had all finished: the cancel closes it, and it finishes cancelled.
        const done = newBatch([{ queue: "z" }], { open: true });
        await store.createBatch(done);
        const z = await claim("z");
        await store.completeJob(z.id, z.leaseToken!, null, T + 1);
        expect((await store.cancelBatch(done.id, T + 6, OP))!.batch).toMatchObject({ state: "cancelled", counts: { ...emptyCounts(), completed: 1 } });
        expect(await batchLog(done.id)).toEqual([["batch.cancelled", "cancelled"]]);
      });

      it("cancelBatch refuses, changing nothing: a finished batch, more unfinished jobs than the limit; an unknown batch is undefined", async () => {
        const { b } = await mixed();
        const before = await dump(system);
        await expect(store.cancelBatch(b.id, T + 5, { limit: 3 })).rejects.toThrow(`batch ${b.id} has more than 3 jobs to cancel, the most one call may touch (batchOperationMaxJobs); nothing was changed`);
        await expect(store.cancelBatch(b.id, T + 5, { limit: 3 })).rejects.toThrow(ValidationError);
        expect(await dump(system)).toEqual(before);
        expect(await store.cancelBatch("no-such-batch", T + 5, OP)).toBeUndefined();
        await store.cancelBatch(b.id, T + 5, OP);
        const after = await dump(system);
        await expect(store.cancelBatch(b.id, T + 6, OP)).rejects.toThrow(`batch ${b.id} has already finished (cancelled): nothing to cancel`);
        await expect(store.cancelBatch(b.id, T + 6, OP)).rejects.toThrow(ConflictError);
        expect(await dump(system)).toEqual(after);
        expect(await batchLog(b.id)).toEqual([["batch.cancelled", "cancelled"]]);
      });

      it("retryBatch brings every dead and cancelled job back at once: the batch runs again (its cancel forgotten) with one batch.retried and one audit entry, and finishes again with a new event and callback", async () => {
        const b = newBatch([{ queue: "p" }, { queue: "c", state: "blocked" }, { queue: "ok" }], { callback: CALLBACK });
        b.dependencies = [{ childId: b.jobs[1]!.id, parentId: b.jobs[0]!.id, onFailure: "fail" }];
        await store.createBatch(b);
        const ok = await claim("ok");
        await store.completeJob(ok.id, ok.leaseToken!, null, T + 1);
        const p = await claim("p");
        await store.markDead(p.id, p.leaseToken!, "boom", T + 2); // its dependent is cancelled with it
        await expectCounts(b.id, { completed: 1, dead: 1, cancelled: 1 });
        expect((await getBatch(b.id)).state).toBe("failed");
        const res = (await store.retryBatch(b.id, T + 5, { ...OP, audit: audited("batch.retry", b.id) }))!;
        // The dead parent back to waiting; its dependent brought back by it (blocked on it), not retried twice.
        expect(res.jobs.map((t) => [t.job.id, t.from, t.job.state, t.job.attempts])).toEqual([[p.id, "dead", "waiting", 0]]);
        expect(res.dependents.map((t) => [t.job.id, t.from, t.job.state])).toEqual([[b.jobs[1]!.id, "cancelled", "blocked"]]);
        expect(res.batch).toMatchObject({ state: "running", finishedAt: null, cancelledAt: null });
        await expectCounts(b.id, { completed: 1, waiting: 1, blocked: 1 });
        expect(res.events.map((e) => e.type)).toEqual(["job.enqueued", "job.enqueued", "batch.retried"]);
        expect(await audits()).toEqual([["batch.retry", b.id]]);
        // It finishes again: a new event, a new callback.
        const p2 = await claim("p", T + 6);
        await store.completeJob(p2.id, p2.leaseToken!, null, T + 7);
        const c = await claim("c", T + 8);
        await store.completeJob(c.id, c.leaseToken!, null, T + 9);
        expect(await batchLog(b.id)).toEqual([
          ["batch.failed", "failed"],
          ["batch.retried", 1],
          ["batch.completed", "completed"],
        ]);
        expect((await callbacks(b.id)).map((j) => (j.payload as { outcome: string }).outcome)).toEqual(["failed", "completed"]);

        // A cancelled batch, retried: it runs again, its cancel forgotten, and finishes by its jobs.
        const { b: m } = await mixed({ callback: null });
        await store.cancelBatch(m.id, T + 10, OP);
        const again = (await store.retryBatch(m.id, T + 11, OP))!;
        expect(again.jobs).toHaveLength(4);
        expect(again.batch).toMatchObject({ state: "running", cancelledAt: null });
        await expectCounts(m.id, { completed: 1, waiting: 3, blocked: 1 });
      });

      it("retryBatch refuses, changing nothing: nothing to retry, more than the limit, a job that can't come back (named); an unknown batch is undefined", async () => {
        const b = newBatch([{ queue: "r1" }], { callback: CALLBACK });
        await store.createBatch(b);
        const before = await dump(system);
        await expect(store.retryBatch(b.id, T + 5, OP)).rejects.toThrow(`batch ${b.id} has no dead or cancelled job to retry`);
        await expect(store.retryBatch(b.id, T + 5, OP)).rejects.toThrow(ConflictError);
        expect(await dump(system)).toEqual(before);
        expect(await store.retryBatch("no-such-batch", T + 5, OP)).toBeUndefined();

        const { b: m } = await mixed();
        await store.cancelBatch(m.id, T + 5, OP);
        const cancelled = await dump(system);
        await expect(store.retryBatch(m.id, T + 6, { limit: 3 })).rejects.toThrow(`batch ${m.id} has more than 3 jobs to retry, the most one call may touch (batchOperationMaxJobs); nothing was changed`);
        expect(await dump(system)).toEqual(cancelled);

        // A job whose `fail` dependency outside the batch is dead can't come back: the whole retry is refused, naming it.
        const parent = makeJob({ queue: "dies" });
        await store.insertJob(parent);
        const d = newBatch([{ queue: "d1" }, { queue: "d2", state: "blocked" }]);
        d.dependencies = [{ childId: d.jobs[1]!.id, parentId: parent.id, onFailure: "fail" }];
        await store.createBatch(d);
        const pj = await claim("dies");
        await store.markDead(pj.id, pj.leaseToken!, "boom", T + 7);
        const d1 = await claim("d1");
        await store.markDead(d1.id, d1.leaseToken!, "boom", T + 8);
        const stuck = await dump(system);
        const err = await store.retryBatch(d.id, T + 9, OP).catch((e: Error) => e);
        expect(err).toBeInstanceOf(ConflictError);
        expect((err as Error).message).toMatch(new RegExp(`^job ${d.jobs[1]!.id} of batch ${d.id} refused to be retried \\(.*${pj.id}.*\\); nothing was changed$`));
        expect(await dump(system)).toEqual(stuck);
      });

      describe("a failure halfway leaves nothing changed", () => {
        it("a cancel whose third job refuses: nothing cancelled, no event, no callback, no audit entry, and the error names the job", async () => {
          const { b } = await mixed();
          const before = await dump(system);
          const refusing = b.jobs[3]!.id;
          await failWrites(system, "jobs", "UPDATE", `NEW.id = '${refusing}' AND NEW.state = 'cancelled'`);
          await expect(store.cancelBatch(b.id, T + 5, { ...OP, audit: audited("batch.cancel", b.id) })).rejects.toThrow(
            new RegExp(`^job ${refusing} of batch ${b.id} refused to be cancelled \\(.*forced failure.*\\); nothing was changed$`),
          );
          expect(await dump(system)).toEqual(before);
          await stopFailing(system, "jobs");
          expect((await store.cancelBatch(b.id, T + 6, OP))!.batch.state).toBe("cancelled");
          expect(await batchLog(b.id)).toEqual([["batch.cancelled", "cancelled"]]);
        });

        it("a cancel whose finish event fails to write, and a retry whose second job fails to write: nothing changed", async () => {
          const { b } = await mixed();
          let before = await dump(system);
          await failWrites(system, "events", "INSERT", "NEW.type = 'batch.cancelled'");
          await expect(store.cancelBatch(b.id, T + 5, { ...OP, audit: audited("batch.cancel", b.id) })).rejects.toThrow(/forced failure/);
          expect(await dump(system)).toEqual(before);
          await stopFailing(system, "events");
          await store.cancelBatch(b.id, T + 6, OP);
          before = await dump(system);
          const second = b.jobs[2]!.id;
          await failWrites(system, "jobs", "UPDATE", `NEW.id = '${second}' AND NEW.state = 'waiting'`);
          await expect(store.retryBatch(b.id, T + 7, { ...OP, audit: audited("batch.retry", b.id) })).rejects.toThrow(new RegExp(`^job ${second} of batch ${b.id} refused to be retried`));
          expect(await dump(system)).toEqual(before);
          await stopFailing(system, "jobs");
          await failWrites(system, "events", "INSERT", "NEW.type = 'batch.retried'");
          await expect(store.retryBatch(b.id, T + 7, OP)).rejects.toThrow(/forced failure/);
          expect(await dump(system)).toEqual(before);
          await stopFailing(system, "events");
          expect((await store.retryBatch(b.id, T + 8, OP))!.batch.state).toBe("running");
          expect(await batchLog(b.id)).toEqual([
            ["batch.cancelled", "cancelled"],
            ["batch.retried", 4],
          ]);
        });
      });

      it("a running job finishing while its batch is cancelled: each job ends once, and the batch finishes once", async () => {
        for (let round = 0; round < 5; round++) {
          const b = newBatch([{ queue: `cx${round}` }, { queue: `cx${round}` }], { callback: CALLBACK });
          await store.createBatch(b);
          const a = await claim(`cx${round}`);
          const [completed, cancelled] = await Promise.allSettled([store.completeJob(a.id, a.leaseToken!, null, T + 1), store.cancelBatch(b.id, T + 1, OP)]);
          const done = completed.status === "fulfilled" && completed.value !== undefined;
          // The cancel either went first (the completion found its lease gone) or after (and cancelled the rest).
          expect(cancelled.status).toBe("fulfilled");
          expect((await store.getJob(a.id))!.state).toBe(done ? "completed" : "cancelled");
          await expectCounts(b.id, done ? { completed: 1, cancelled: 1 } : { cancelled: 2 });
          expect(await batchLog(b.id)).toEqual([["batch.cancelled", "cancelled"]]);
          expect(await callbacks(b.id)).toHaveLength(1);
        }
      }, 30_000);
    });

    describe("retention", () => {
      const YEAR = 365 * 24 * 3600 * 1000;
      const CB = { queue: "on-done", name: "report", data: {}, maxAttempts: 3, backoff: null };
      /** Run `queue`'s next job to completion at `at`. */
      async function complete(queue: string, at: number): Promise<Job> {
        const j = await claim(queue, at);
        await store.completeJob(j.id, j.leaseToken!, null, at);
        return j;
      }
      const exists = async (id: string) => (await store.getJob(id)) !== undefined;

      it("a job of an unfinished batch (open or running) is never removed, however old; once the batch has finished it goes like any other", async () => {
        const open = newBatch([{ queue: "o1" }], { open: true });
        await store.createBatch(open);
        const running = newBatch([{ queue: "r1" }, { queue: "r2" }]);
        await store.createBatch(running);
        const plain = makeJob({ queue: "plain" });
        await store.insertJob(plain);
        const [o1, r1, p] = [await complete("o1", T + 1), await complete("r1", T + 1), await complete("plain", T + 1)];
        expect(await system.deleteFinishedBefore(T + 10 * YEAR, 100)).toBe(1); // the plain job alone
        expect([await exists(o1.id), await exists(r1.id), await exists(p.id)]).toEqual([true, true, false]);
        await store.closeBatch(open.id, T + 2); // its job done: it finishes, and its job may go
        await complete("r2", T + 3); // the running batch finishes too
        expect(await system.deleteFinishedBefore(T + 10 * YEAR, 100)).toBe(3);
        expect([await exists(o1.id), await exists(r1.id)]).toEqual([false, false]);
      });

      it("jobs of a finished batch are removed like any other finished job (dead ones kept); the batch's counts and outcome stay, and its jobs list shows what is left", async () => {
        const b = newBatch([{ queue: "a" }, { queue: "d" }, { queue: "c" }]);
        await store.createBatch(b);
        await complete("a", T + 1);
        const d = await claim("d", T + 1);
        await store.markDead(d.id, d.leaseToken!, "boom", T + 1);
        await store.cancelJob(b.jobs[2]!.id, T + 1);
        const before = await getBatch(b.id);
        expect(before).toMatchObject({ state: "failed", counts: { ...emptyCounts(), completed: 1, dead: 1, cancelled: 1 } });
        expect(await system.deleteFinishedBefore(T + 2, 100)).toBe(2);
        expect(await getBatch(b.id)).toEqual(before); // one row: nothing about it changed
        expect((await store.listJobs({ batchId: b.id })).items.map((j) => [j.id, j.state])).toEqual([[d.id, "dead"]]);
      });

      it("a finished batch row goes only after the retention period and once no job points to it, in the same pass as its last jobs; nothing else goes, nothing is recorded, and the batches gauge no longer counts it", async () => {
        const b = newBatch([{ queue: "x" }], { callback: CB });
        await store.createBatch(b);
        await complete("x", T + 5); // finished at T + 5, with its callback job (waiting)
        const kept = newBatch([{ queue: "k" }]);
        await store.createBatch(kept);
        const dead = await claim("k", T + 5);
        await store.markDead(dead.id, dead.leaseToken!, "boom", T + 5); // a dead job is never removed: its batch stays
        expect(await store.countBatches()).toMatchObject({ completed: 1, failed: 1 });
        await system.deleteFinishedBefore(T + 5, 100); // not before its retention period
        expect(await store.getBatch(b.id)).toBeDefined();
        const events = (await raw(system, "SELECT count(*) AS n FROM {events}"))[0]!.n;
        const history = (await raw(system, "SELECT count(*) AS n FROM {job_events}"))[0]!.n;
        const audit = (await raw(system, "SELECT count(*) AS n FROM {audit_log}"))[0]!.n;
        expect(await system.deleteFinishedBefore(T + 6, 100)).toBe(1);
        expect(await store.getBatch(b.id)).toBeUndefined();
        expect(await getBatch(kept.id)).toMatchObject({ state: "failed" });
        // Nothing recorded; the callback job (in no batch, not finished) and the kept batch's job remain.
        expect((await raw(system, "SELECT count(*) AS n FROM {events}"))[0]!.n).toEqual(events);
        expect((await raw(system, "SELECT count(*) AS n FROM {audit_log}"))[0]!.n).toEqual(audit);
        expect(Number((await raw(system, "SELECT count(*) AS n FROM {job_events}"))[0]!.n)).toBe(Number(history) - 3); // the removed job's own history
        expect((await store.listJobs({ queue: "on-done" })).items).toHaveLength(1);
        expect(await exists(dead.id)).toBe(true);
        expect(await store.countBatches()).toEqual({ open: 0, running: 0, completed: 0, failed: 1, cancelled: 0 });
      });

      it("removal is bounded: at most a fair share of the limit per tenant and pass, oldest first", async () => {
        const ids: string[] = [];
        for (let i = 0; i < 5; i++) {
          const b = newBatch([], { createdAt: T + i }); // closed and empty: finished at once, at T + i
          await store.createBatch(b);
          ids.push(b.id);
        }
        const left = async () => (await store.listBatches({})).items.map((b) => b.id).reverse();
        await system.deleteFinishedBefore(T + 100, 2);
        expect(await left()).toEqual(ids.slice(2));
        await system.deleteFinishedBefore(T + 100, 2);
        expect(await left()).toEqual(ids.slice(4));
        await system.deleteFinishedBefore(T + 100, 2);
        expect(await left()).toEqual([]);
      });

      it("retrying a batch whose cancelled jobs were removed retries what is left; with nothing left it says so, changing nothing", async () => {
        // A: completed, kept while a job outside the batch depends on it; B and C cancelled (removable); D dead (kept).
        const b = newBatch([{ queue: "ra" }, { queue: "rb" }, { queue: "rc" }, { queue: "rd" }]);
        await store.createBatch(b);
        const a = await complete("ra", T + 1);
        const outside = makeJob({ queue: "out", state: "blocked" });
        await store.insertJobs([outside], [], [{ childId: outside.id, parentId: a.id, onFailure: "fail" }]);
        const d = await claim("rd", T + 1);
        await store.markDead(d.id, d.leaseToken!, "boom", T + 1);
        await store.cancelBatch(b.id, T + 2, { limit: 10 });
        expect(await system.deleteFinishedBefore(T + 3, 100)).toBe(2); // B and C
        const retried = (await store.retryBatch(b.id, T + 4, { limit: 10 }))!;
        expect(retried.jobs.map((t) => t.job.id)).toEqual([d.id]);
        // The removed ones stay counted as cancelled: the counts say what happened to every job.
        await expectCountsStored(b.id, { completed: 1, waiting: 1, cancelled: 2 });
        // Cancel again, and let retention take what it may: A is kept (its dependent is waiting), D goes.
        await store.cancelBatch(b.id, T + 5, { limit: 10 });
        await system.deleteFinishedBefore(T + 6, 100);
        expect((await store.listJobs({ batchId: b.id })).items.map((j) => j.id)).toEqual([a.id]);
        const before = await dump(system);
        await expect(store.retryBatch(b.id, T + 7, { limit: 10 })).rejects.toThrow(
          new ConflictError(`batch ${b.id} has no dead or cancelled job left to retry: the 3 it had were removed by retention`),
        );
        expect(await dump(system)).toEqual(before);
      });

      it("with the one cancelled job it had removed, a batch retry says so in the singular, changing nothing", async () => {
        // A: completed, kept while a job outside the batch depends on it; B cancelled (removable).
        const b = newBatch([{ queue: "sa" }, { queue: "sb" }]);
        await store.createBatch(b);
        const a = await complete("sa", T + 1);
        const outside = makeJob({ queue: "out", state: "blocked" });
        await store.insertJobs([outside], [], [{ childId: outside.id, parentId: a.id, onFailure: "fail" }]);
        await store.cancelBatch(b.id, T + 2, { limit: 10 });
        expect(await system.deleteFinishedBefore(T + 3, 100)).toBe(1);
        const before = await dump(system);
        await expect(store.retryBatch(b.id, T + 4, { limit: 10 })).rejects.toThrow(
          new ConflictError(`batch ${b.id} has no dead or cancelled job left to retry: the 1 it had was removed by retention`),
        );
        expect(await dump(system)).toEqual(before);
      });

      it("the callback job is an ordinary job: in no batch, removed on its own schedule", async () => {
        const b = newBatch([{ queue: "cbq" }], { callback: CB });
        await store.createBatch(b);
        await complete("cbq", T + 1);
        const [callback] = (await store.listJobs({ queue: "on-done" })).items;
        expect(callback).toMatchObject({ batchId: null, state: "waiting" });
        await system.deleteFinishedBefore(T + 10, 100); // the batch and its job go; the waiting callback stays
        expect(await store.getBatch(b.id)).toBeUndefined();
        expect(await exists(callback!.id)).toBe(true);
        await complete("on-done", T + 20);
        expect(await system.deleteFinishedBefore(T + 20, 100)).toBe(0);
        expect(await system.deleteFinishedBefore(T + 21, 100)).toBe(1);
        expect(await exists(callback!.id)).toBe(false);
      });
    });

    describe("tenants, quotas and audit", () => {
      const CB = { queue: "on-done", name: "report", data: {}, maxAttempts: 3, backoff: null };
      const setQuotas = (quotas: Record<string, number | null>) => system.updateTenant(DEFAULT_TENANT, { quotas }, T);

      it("maxOpenBatches: one batch over the limit is refused, changing nothing; a finished batch frees its place; the default applies until the tenant sets its own", async () => {
        const defaults = { maxOpenBatches: 2 };
        await store.createBatch(newBatch([{}], { quotaDefaults: defaults }));
        const open = newBatch([], { open: true, quotaDefaults: defaults });
        await store.createBatch(open);
        const before = await dump(system);
        await expect(store.createBatch(newBatch([{}], { quotaDefaults: defaults }))).rejects.toThrow(new QuotaExceededError("maxOpenBatches", 2));
        await expect(store.createBatch(newBatch([{}], { quotaDefaults: defaults }))).rejects.toThrow(QuotaExceededError);
        expect(await dump(system)).toEqual(before);
        // A batch that finishes at once (closed and empty) takes no place; closing the empty open one frees one.
        await store.createBatch(newBatch([], { quotaDefaults: defaults }));
        await store.closeBatch(open.id, T + 1);
        await store.createBatch(newBatch([{}], { quotaDefaults: defaults }));
        expect((await store.usage(T)).openBatches).toBe(2);
        // The tenant's own value overrides the default, either way.
        await setQuotas({ maxOpenBatches: 3 });
        await store.createBatch(newBatch([{}], { quotaDefaults: defaults }));
        await expect(store.createBatch(newBatch([{}], { quotaDefaults: defaults }))).rejects.toThrow(new QuotaExceededError("maxOpenBatches", 3));
        await setQuotas({ maxOpenBatches: null });
        await expect(store.createBatch(newBatch([{}], { quotaDefaults: { maxOpenBatches: 1 } }))).rejects.toThrow(new QuotaExceededError("maxOpenBatches", 1));
        // No default and none of its own: unlimited.
        await store.createBatch(newBatch([{}]));
        expect((await store.usage(T)).openBatches).toBe(4);
      });

      it("maxJobsPerBatch: a create or an add over it is refused, changing nothing; the callback job is never counted or refused", async () => {
        await setQuotas({ maxJobsPerBatch: 2 });
        let before = await dump(system);
        await expect(store.createBatch(newBatch([{}, {}, {}]))).rejects.toThrow(new QuotaExceededError("maxJobsPerBatch", 2));
        expect(await dump(system)).toEqual(before);
        const b = newBatch([{ queue: "one" }], { open: true, callback: CB });
        await store.createBatch(b);
        await store.addBatchJobs(b.id, [makeJob({ queue: "one", batchId: b.id })], []);
        before = await dump(system);
        await expect(store.addBatchJobs(b.id, [makeJob({ queue: "one", batchId: b.id })], [])).rejects.toThrow(new QuotaExceededError("maxJobsPerBatch", 2));
        expect(await dump(system)).toEqual(before);
        expect((await store.usage(T)).largestOpenBatch).toBe(2);
        // At its limit, and with the tenant over its unfinished-jobs quota: the finish still enqueues the callback.
        await store.insertJob(makeJob({ queue: "elsewhere" }));
        await setQuotas({ maxUnfinishedJobs: 1 });
        await store.closeBatch(b.id, T + 1);
        for (let i = 0; i < 2; i++) {
          const j = await claim("one");
          await store.completeJob(j.id, j.leaseToken!, null, T + 2);
        }
        expect(await getBatch(b.id)).toMatchObject({ state: "completed", total: 2 });
        expect((await store.listJobs({ queue: "on-done" })).items).toHaveLength(1);
        // The default, while the tenant sets none.
        await setQuotas({ maxJobsPerBatch: null, maxUnfinishedJobs: null });
        before = await dump(system);
        await expect(store.createBatch(newBatch([{}, {}], { quotaDefaults: { maxJobsPerBatch: 1 } }))).rejects.toThrow(new QuotaExceededError("maxJobsPerBatch", 1));
        expect(await dump(system)).toEqual(before);
      });

      it("audit: create, close, cancel and retry each write one entry with the batch id and the actor; adding a job writes none; a refused call writes none", async () => {
        const actor = { kind: "tenant" as const, tokenId: "tok-1", requestId: "req-1" };
        const b = newBatch([{ queue: "au" }], { open: true });
        const entry = (action: "batch.create" | "batch.close" | "batch.cancel" | "batch.retry", at: number) => ({ actor, action, targetId: b.id, at });
        await store.createBatch({ ...b, audit: entry("batch.create", T) });
        await store.addBatchJobs(b.id, [makeJob({ queue: "au", batchId: b.id })], []);
        await store.closeBatch(b.id, T + 1, entry("batch.close", T + 1));
        await store.cancelBatch(b.id, T + 2, { limit: 10, audit: entry("batch.cancel", T + 2) });
        await store.retryBatch(b.id, T + 3, { limit: 10, audit: entry("batch.retry", T + 3) });
        expect((await store.listAudit({ limit: 100 })).items.map((a) => ({ action: a.action, targetId: a.targetId, actor: a.actor, at: a.at, requestId: a.requestId }))).toEqual(
          (["batch.retry", "batch.cancel", "batch.close", "batch.create"] as const).map((action, i) => ({ action, targetId: b.id, actor: { kind: "tenant", tokenId: "tok-1" }, at: T + 3 - i, requestId: "req-1" })),
        );
        // Refused: no entry (it would have been written in the same transaction).
        await setQuotas({ maxOpenBatches: 0 });
        const before = await dump(system);
        const refused = newBatch([{}]);
        await expect(store.createBatch({ ...refused, audit: { actor, action: "batch.create", targetId: refused.id, at: T } })).rejects.toThrow(QuotaExceededError);
        await expect(store.closeBatch(b.id, T + 4, entry("batch.close", T + 4))).resolves.toBeUndefined();
        expect(await dump(system)).toEqual(before);
      });

      it("a suspended tenant's batch calls are all refused before anything runs, changing nothing", async () => {
        const b = newBatch([{ queue: "sus" }], { open: true });
        await store.createBatch(b);
        const before = await dump(system);
        await system.setTenantStatus(DEFAULT_TENANT, "suspended", T + 1);
        const calls: [string, () => Promise<unknown>][] = [
          ["createBatch", () => store.createBatch(newBatch([{}]))],
          ["addBatchJobs", () => store.addBatchJobs(b.id, [makeJob({ batchId: b.id })], [])],
          ["closeBatch", () => store.closeBatch(b.id, T + 2)],
          ["cancelBatch", () => store.cancelBatch(b.id, T + 2, { limit: 10 })],
          ["retryBatch", () => store.retryBatch(b.id, T + 2, { limit: 10 })],
          ["getBatch", () => store.getBatch(b.id)],
          ["listBatches", () => store.listBatches({})],
          ["countBatches", () => store.countBatches()],
        ];
        for (const [name, call] of calls) await expect(call(), name).rejects.toThrow(TenantUnavailableError);
        await system.setTenantStatus(DEFAULT_TENANT, "active", T + 3);
        expect(await dump(system)).toEqual(before);
        expect((await getBatch(b.id)).state).toBe("open");
      });

      it("a batch quota's bad value is refused by the store, saying null means the default; nothing changes", async () => {
        const before = await dump(system);
        await expect(system.updateTenant(DEFAULT_TENANT, { quotas: { maxOpenBatches: -1 } }, T)).rejects.toThrow(
          new ValidationError("maxOpenBatches must be a whole number from 0, or null (the default)"),
        );
        await expect(system.updateTenant(DEFAULT_TENANT, { quotas: { maxJobsPerBatch: 1.5 } }, T)).rejects.toThrow(
          new ValidationError("maxJobsPerBatch must be a whole number from 0, or null (the default)"),
        );
        await expect(system.insertTenant({ id: tenantId("q-bad"), name: "q", status: "active", createdAt: T, updatedAt: T, quotas: { maxOpenBatches: -2 } })).rejects.toThrow(
          new ValidationError("maxOpenBatches must be a whole number from 0, or null (the default)"),
        );
        // Another quota's null means unlimited, and its message says so.
        await expect(system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: -1 } }, T)).rejects.toThrow(
          new ValidationError("maxUnfinishedJobs must be a whole number from 0, or null (unlimited)"),
        );
        expect(await dump(system)).toEqual(before);
      });

      it("countBatches: the tenant's batches by state, read from the batches (never their jobs)", async () => {
        await store.createBatch(newBatch([{}]));
        await store.createBatch(newBatch([], { open: true }));
        await store.createBatch(newBatch([]));
        expect(await store.countBatches()).toEqual({ open: 1, running: 1, completed: 1, failed: 0, cancelled: 0 });
      });
    });

    describe("Conveyor", () => {
      const conveyor = (config: Record<string, unknown> = {}) => new Conveyor({ store: system, clock: new ManualClock(T), config });

      it("createBatch with jobs closes it; without, it is open for addToBatch and closeBatch", async () => {
        const c = conveyor();
        const made = await c.createBatch({ name: "import", metadata: { file: "a.csv" }, jobs: [{ queue: "q", name: "row" }, { queue: "q", name: "row", delayMs: 1000 }] });
        expect(made.batch).toMatchObject({ name: "import", metadata: { file: "a.csv" }, state: "running", total: 2, counts: { ...emptyCounts(), waiting: 1, delayed: 1 } });
        expect(made.jobs.map((j) => [j.batchId, j.state])).toEqual([
          [made.batch.id, "waiting"],
          [made.batch.id, "delayed"],
        ]);
        const open = await c.createBatch({ name: "later" });
        expect(open.batch.state).toBe("open");
        const added = await c.addToBatch(open.batch.id, [{ queue: "q", name: "row" }]);
        expect(added.batch.total).toBe(1);
        expect((await c.closeBatch(open.batch.id)).state).toBe("running");
        await expect(c.closeBatch(open.batch.id)).rejects.toThrow(ConflictError);
        await expect(c.addToBatch(open.batch.id, [{ queue: "q", name: "row" }])).rejects.toThrow(ConflictError);
        await expect(c.getBatch("no-such-batch")).rejects.toThrow(NotFoundError);
        await expect(c.closeBatch("no-such-batch")).rejects.toThrow(NotFoundError);
        expect((await c.listBatches()).items.map((b) => b.id)).toEqual([open.batch.id, made.batch.id]);
        const kept = await c.createBatch({ name: "kept open", jobs: [{ queue: "q", name: "row" }], open: true });
        expect(kept.batch).toMatchObject({ state: "open", total: 1 });
      });

      it("refuses, storing nothing: more jobs than batchMaxJobs, a unique key, an invalid job (named by its index), a bad name, a closed batch without jobs", async () => {
        const c = conveyor({ batchMaxJobs: 3 });
        const before = await dump(system);
        const row = { queue: "q", name: "row" };
        await expect(c.createBatch({ name: "b", jobs: [row, row, row, row] })).rejects.toThrow("at most 3 jobs per batch request (batchMaxJobs)");
        await expect(c.createBatch({ name: "b", jobs: [row, { ...row, uniqueKey: "k" }] })).rejects.toThrow("job 1: batch jobs can't have a uniqueKey");
        await expect(c.createBatch({ name: "b", jobs: [row, row, { queue: "bad queue", name: "x" }] })).rejects.toThrow("job 2: invalid queue name");
        await expect(c.createBatch({ name: "" })).rejects.toThrow(ValidationError);
        await expect(c.createBatch({ name: "b", jobs: [], open: false })).rejects.toThrow(ValidationError);
        expect(await dump(system)).toEqual(before);
        const open = await c.createBatch({ name: "b" });
        const afterOpen = await dump(system);
        await expect(c.addToBatch(open.batch.id, [row, row, row, row])).rejects.toThrow("at most 3 jobs per batch request (batchMaxJobs)");
        await expect(c.addToBatch(open.batch.id, [])).rejects.toThrow(ValidationError);
        expect(await dump(system)).toEqual(afterOpen);
        expect((await c.createBatch({ name: "b", jobs: [row, row, row] })).batch.total).toBe(3);
      });

      it("refuses malformed requests from JavaScript callers, storing nothing, and names the problem", async () => {
        const c = conveyor();
        const before = await dump(system);
        await expect(c.createBatch(null as never)).rejects.toThrow(new ValidationError("a batch request must be an object"));
        await expect(c.createBatch({ name: "b", jobs: { queue: "q", name: "row" } as never })).rejects.toThrow(new ValidationError("jobs must be an array"));
        await expect(c.createBatch({ name: "b", open: "yes" as never })).rejects.toThrow(new ValidationError("open must be true or false"));
        await expect(c.createBatch({ name: "b", jobs: [{ queue: "q", name: "row" }, null as never] })).rejects.toThrow(new ValidationError("job 1: must be an object"));
        await expect(c.createBatch({ name: "b", callback: ["q", "x"] as never })).rejects.toThrow(new ValidationError("callback must be an object with queue, name and data"));
        await expect(c.createBatch({ name: "a\0b" })).rejects.toThrow(new ValidationError("batch name must not contain NUL characters"));
        await expect(c.listBatches({ state: "done" as never })).rejects.toThrow(new ValidationError("unknown batch state done (one of open, running, completed, failed, cancelled)"));
        await expect(c.enqueue({ queue: "q", name: "x", batchId: "" })).rejects.toThrow(new ValidationError("batchId must be a non-empty string"));
        await expect(c.enqueue({ queue: "q", name: "x", batchId: 42 as never })).rejects.toThrow(new ValidationError("batchId must be a non-empty string"));
        expect(await dump(system)).toEqual(before);
      });

      it("a batch job with dependsOn waits for its dependency (blocked, counted as blocked) and is released when it completes", async () => {
        const c = conveyor();
        const dep = await c.enqueue({ queue: "dep", name: "first" });
        const made = await c.createBatch({ name: "b", jobs: [{ queue: "q", name: "row", dependsOn: [dep.id] }, { queue: "q", name: "row" }] });
        expect(made.jobs.map((j) => j.state)).toEqual(["blocked", "waiting"]);
        expect(made.batch.counts).toEqual({ ...emptyCounts(), blocked: 1, waiting: 1 });
        const j = (await store.claimNext({ queues: ["dep"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1000, now: T }))!.job;
        await store.completeJob(j.id, "t", null, T + 1);
        expect((await c.getJob(made.jobs[0]!.id)).state).toBe("waiting");
        expect((await c.getBatch(made.batch.id)).counts).toEqual({ ...emptyCounts(), waiting: 2 });
      });

      it("cancelBatch and retryBatch: NotFound, published events, the audit entry, and batchOperationMaxJobs", async () => {
        const c = conveyor({ batchOperationMaxJobs: 2 });
        const seen: string[] = [];
        c.events.on("batch.cancelled", () => seen.push("batch.cancelled"));
        c.events.on("batch.retried", () => seen.push("batch.retried"));
        await expect(c.cancelBatch("no-such-batch")).rejects.toThrow(NotFoundError);
        await expect(c.retryBatch("no-such-batch")).rejects.toThrow(NotFoundError);
        const big = await c.createBatch({ name: "big", jobs: [{ queue: "q", name: "x" }, { queue: "q", name: "x" }, { queue: "q", name: "x" }] });
        await expect(c.cancelBatch(big.batch.id)).rejects.toThrow("has more than 2 jobs to cancel");
        const small = await c.createBatch({ name: "small", jobs: [{ queue: "q", name: "x" }, { queue: "q", name: "x" }] });
        expect((await c.cancelBatch(small.batch.id)).state).toBe("cancelled");
        expect((await c.retryBatch(small.batch.id)).state).toBe("running");
        expect(seen).toEqual(["batch.cancelled", "batch.retried"]);
        expect((await store.listAudit({ limit: 10 })).items.map((a) => [a.action, a.targetId, a.actor.kind])).toEqual([
          ["batch.retry", small.batch.id, "library"],
          ["batch.cancel", small.batch.id, "library"],
          ["batch.create", small.batch.id, "library"],
          ["batch.create", big.batch.id, "library"],
        ]);
      });

      it("callback: stored with its queue's attempts; a finish is published on the bus; a bad callback is refused, storing nothing", async () => {
        const c = conveyor();
        await c.updateQueue("after", { defaultMaxAttempts: 7 });
        const seen: unknown[] = [];
        c.events.on("batch.completed", (f) => seen.push(f));
        const made = await c.createBatch({ name: "b", jobs: [{ queue: "q", name: "row" }], callback: { queue: "after", name: "notify", data: { to: "ops" } } });
        expect(made.batch.callback).toEqual({ queue: "after", name: "notify", data: { to: "ops" }, maxAttempts: 7, backoff: made.batch.callback!.backoff });
        const j = (await store.claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1000, now: T }))!.job;
        const done = await store.completeJob(j.id, "t", null, T + 1);
        c.publish(done!.events);
        expect(seen).toEqual([expect.objectContaining({ batchId: made.batch.id, outcome: "completed", total: 1 })]);
        const cb = (await c.listJobs({ queue: "after" })).items;
        expect(cb.map((x) => [x.name, x.payload, x.maxAttempts])).toEqual([["notify", { to: "ops", batchId: made.batch.id, outcome: "completed" }, 7]]);

        const before = await dump(system);
        const bad = (callback: unknown) => c.createBatch({ name: "b", jobs: [{ queue: "q", name: "row" }], callback: callback as never });
        await expect(bad({ queue: "bad queue", name: "x" })).rejects.toThrow("callback: invalid queue name");
        await expect(bad({ queue: "q", name: "" })).rejects.toThrow("callback: invalid job name");
        await expect(bad({ queue: "q", name: "x", data: [1] })).rejects.toThrow("callback: data must be a JSON object");
        await expect(bad({ queue: "q", name: "x", data: { batchId: "mine" } })).rejects.toThrow("callback: data can't have the key batchId (the finish adds it)");
        await expect(bad({ queue: "q", name: "x", data: { outcome: "mine" } })).rejects.toThrow("callback: data can't have the key outcome (the finish adds it)");
        expect(await dump(system)).toEqual(before);
        // Closing an empty open batch with a callback finishes it, and closeBatch publishes the finish.
        const open = await c.createBatch({ name: "e", callback: { queue: "after", name: "notify" } });
        await c.closeBatch(open.batch.id);
        expect(seen).toHaveLength(2);
      });
    });
  });
}
