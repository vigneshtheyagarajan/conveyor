// The retention contract (docs/retention.md): per-queue retention, the archive (and its
// restore), replay and purge of dead jobs, their audit trail, quotas, usage and metrics, and tenant
// isolation for each. Run against every backend like the store and tenant contracts: SqliteStore,
// PostgresStore on PGlite, and on a PostgreSQL server (sqlite-store.test.ts, postgres-store.test.ts).
// Races between them, with real concurrent connections, are in retention-races.test.ts.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ConflictError, NotFoundError, QuotaExceededError, TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, type TenantId } from "../../src/core/tenant.js";
import type { AuditEntry, Job, ReplayResult } from "../../src/core/types.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { METRICS } from "../../src/metrics/fold.js";
import { purgeCountChanged, purgeTooLarge } from "../../src/storage/shared.js";
import type { RetentionDefaults, Store, TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const SEC = 1000;
/** The global setting as the janitor passes it: completed and cancelled after 10 s, dead kept. */
const DEFAULTS: RetentionDefaults = { completedMaxAgeMs: 10 * SEC, cancelledMaxAgeMs: 10 * SEC, deadMaxAgeMs: 0 };

/** A finished job: `state` in `queue`, finished `ago` ms before T. */
const done = (queue: string, state: "completed" | "cancelled" | "dead", ago: number, over: Partial<Job> = {}) => makeJob({ queue, state, finishedAt: T - ago, ...over });
/** The same, with a last error for a dead one. */
const finished = (queue: string, state: "completed" | "cancelled" | "dead", ago: number, over: Partial<Job> = {}) =>
  makeJob({ queue, state, finishedAt: T - ago, lastError: state === "dead" ? "boom" : null, ...over });
/** A dead job of `queue`, dead since `ago` ms before T, with a line of history. */
async function dead(store: TenantStore, queue: string, ago: number, over: Partial<Job> = {}): Promise<Job> {
  const job = makeJob({ queue, state: "dead", attempts: 3, maxAttempts: 3, lastError: "boom", finishedAt: T - ago, ...over });
  await store.insertJob(job);
  await store.appendJobEvent(job.id, "failed", { error: job.lastError }, T - ago);
  return job;
}
const replayedOf = (r: ReplayResult) => (r.dryRun ? [] : r.replayed);
/** A tenant's entries, oldest first, as [action, target, details]. */
const entries = async (system: Store, tenant: TenantId = DEFAULT_TENANT) =>
  (await system.listAudit({ tenantId: tenant, limit: 500 })).items.reverse().map((e: AuditEntry) => [e.action, e.targetId, e.details]);
/** A tenant's stored samples of `metric`, by their labels. */
const samples = async (system: Store, name: string, tenant: TenantId = DEFAULT_TENANT) =>
  Object.fromEntries((await system.forTenant(tenant).listMetricSamples()).filter((s) => s.name === name).map((s) => [s.labels, s.value]));

export function describeRetentionContract(spec: StoreSpec): void {
  describe(`Retention contract: ${spec.name}`, () => {
    let h: StoreHarness;
    /** The store itself: the sweeps across tenants. */
    let system: Store;
    /** The default tenant's view. */
    let store: TenantStore;
    /** A Conveyor of the default tenant on it, with the global retention at 10 s. */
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
      system = h.store;
      clock = new ManualClock(T);
      conveyor = new Conveyor({ store: system, clock, config: { retentionMs: 10 * SEC } });
      await conveyor.init();
      store = system.forTenant(DEFAULT_TENANT);
    });
    afterEach(async () => {
      vi.restoreAllMocks();
      await h.cleanup();
    });

    async function insert(...jobs: Job[]): Promise<Job[]> {
      for (const j of jobs) await (j.tenantId === DEFAULT_TENANT ? store : system.forTenant(j.tenantId)).insertJob(j);
      return jobs;
    }
    const left = async (jobs: Job[]) => (await Promise.all(jobs.map(async (j) => ((await system.forTenant(j.tenantId).getJob(j.id)) ? j.id : null)))).filter((x) => x !== null);
    const pass = (now = T, limit = 100) => system.deleteExpiredJobs(now, DEFAULTS, limit);
    const archivedIds = async (queue: string, v = store) => (await v.listArchivedJobs(queue, { limit: 500 })).items.map((a) => a.job.id);
    /** A trigger that makes every `event` on `table` fail (the next statement of that kind aborts). */
    async function failOn(table: "jobs" | "job_archive", event: "DELETE" | "INSERT") {
      if (spec.backend === "sqlite") await raw(system, `CREATE TRIGGER inject BEFORE ${event} ON ${table} BEGIN SELECT RAISE(ABORT, 'injected failure'); END`);
      else {
        await raw(system, `CREATE FUNCTION {inject_failure}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$`);
        await raw(system, `CREATE TRIGGER inject BEFORE ${event} ON {${table}} FOR EACH ROW EXECUTE FUNCTION {inject_failure}()`);
      }
      return async () => {
        await raw(system, spec.backend === "sqlite" ? "DROP TRIGGER inject" : `DROP TRIGGER inject ON {${table}}`);
        if (spec.backend === "postgres") await raw(system, "DROP FUNCTION {inject_failure}()");
      };
    }

    describe("cleanup: per-queue ages and max counts, fair and bounded", () => {
      it("stores each queue's limits: all null by default, only the patched ones written, null falls back again, audited", async () => {
        expect(await store.getQueueRetention("q")).toEqual({
          completedMaxAgeMs: null,
          cancelledMaxAgeMs: null,
          deadMaxAgeMs: null,
          completedMaxCount: null,
          cancelledMaxCount: null,
          deadMaxCount: null,
          archive: false,
        });
        const audit = { actor: { kind: "library" as const, tokenId: null, requestId: null }, action: "queue.update" as const, targetId: "q", at: T };
        const first = await store.updateQueueRetention("q", { completedMaxAgeMs: 5 * SEC, deadMaxCount: 3 }, T, audit);
        expect(first.before.completedMaxAgeMs).toBeNull();
        // A queue without settings gets the default ones with its limits.
        expect(await store.getQueue("q")).toMatchObject({ name: "q", paused: false, concurrency: 0, defaultMaxAttempts: 3, createdAt: T, updatedAt: T });
        await store.updateQueue("q", { concurrency: 2 }, T + 1); // other settings leave the limits alone
        const second = await store.updateQueueRetention("q", { completedMaxAgeMs: null, deadMaxAgeMs: 0, deadMaxCount: undefined }, T + 2);
        expect(second.before).toMatchObject({ completedMaxAgeMs: 5 * SEC, deadMaxCount: 3 });
        expect(await store.getQueueRetention("q")).toEqual({ ...first.after, completedMaxAgeMs: null, deadMaxAgeMs: 0 });
        expect(await store.getQueue("q")).toMatchObject({ concurrency: 2, updatedAt: T + 2 });
        expect((await system.listAudit({ tenantId: DEFAULT_TENANT })).items.map((e) => [e.action, e.targetId])).toEqual([["queue.update", "q"]]);
      });

      it("refuses limits that make no sense, and stores nothing", async () => {
        for (const [patch, msg] of [
          [{ completedMaxAgeMs: -1 }, "completedMaxAgeMs must be a non-negative integer or null"],
          [{ cancelledMaxAgeMs: 1.5 }, "cancelledMaxAgeMs must be a non-negative integer or null"],
          [{ deadMaxCount: 0 }, "deadMaxCount must be a positive integer or null"],
          [{ nope: 1 }, "unknown retention setting nope"],
        ] as const) {
          await expect(store.updateQueueRetention("q", patch as object, T)).rejects.toThrow(new ValidationError(msg));
        }
        expect(await store.getQueue("q")).toBeUndefined();
      });

      it("a queue's own age wins over the global one for completed and cancelled jobs; null falls back, 0 keeps", async () => {
        await store.updateQueueRetention("short", { completedMaxAgeMs: SEC, cancelledMaxAgeMs: SEC }, T);
        await store.updateQueueRetention("forever", { completedMaxAgeMs: 0 }, T);
        const [short1, short2, forever, cancelledForever, plain] = await insert(
          done("short", "completed", 2 * SEC),
          done("short", "cancelled", 2 * SEC),
          done("forever", "completed", 60 * SEC),
          done("forever", "cancelled", 60 * SEC), // only completed is kept forever: cancelled falls back
          done("plain", "completed", 5 * SEC),
        );
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 3, archived: 0 });
        expect(await left([short1!, short2!, forever!, cancelledForever!, plain!])).toEqual([forever!.id, plain!.id]);
        expect(await system.deleteExpiredJobs(T + 5 * SEC + 1, DEFAULTS, 100)).toEqual({ deleted: 1, archived: 0 }); // plain: past the global 10 s
        expect(await left([forever!])).toEqual([forever!.id]);
      });

      it("keeps dead jobs unless their queue sets a limit for them", async () => {
        await store.updateQueueRetention("dlq", { deadMaxAgeMs: SEC }, T);
        const [kept, gone, fresh] = await insert(done("q", "dead", 365 * 24 * 3600 * SEC), done("dlq", "dead", 2 * SEC), done("dlq", "dead", SEC));
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 1, archived: 0 });
        expect(await left([kept!, gone!, fresh!])).toEqual([kept!.id, fresh!.id]); // exactly at the limit: kept
      });

      it("a max count keeps the newest n of that state, together with the age limit", async () => {
        await store.updateQueueRetention("capped", { completedMaxCount: 2, completedMaxAgeMs: 0, deadMaxCount: 1, deadMaxAgeMs: 50 * SEC }, T);
        // Two of them finish at the same moment: the order is (finishedAt, id).
        const completed = await insert(...[5, 4, 3, 3, 1].map((s) => done("capped", "completed", s * SEC)));
        const dead = await insert(done("capped", "dead", 60 * SEC), done("capped", "dead", 2 * SEC));
        const cancelled = await insert(done("capped", "cancelled", 3 * SEC)); // no count limit; the global age
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 4, archived: 0 });
        expect(await left(completed)).toEqual([completed[3]!.id, completed[4]!.id]);
        expect(await left(dead)).toEqual([dead[1]!.id]);
        expect(await left(cancelled)).toEqual([cancelled[0]!.id]);
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 0, archived: 0 });
      });

      it("never deletes a job an unfinished job depends on, by age or by count; it goes once the dependent has finished", async () => {
        await store.updateQueueRetention("p", { completedMaxCount: 1, deadMaxAgeMs: SEC }, T);
        const [parent, deadParent, newer] = await insert(done("p", "completed", 5 * SEC), done("p", "dead", 5 * SEC), done("p", "completed", 2 * SEC));
        const kid = makeJob({ queue: "kids", state: "blocked" });
        await store.insertJobs([kid], [], [parent!, deadParent!].map((p) => ({ childId: kid.id, parentId: p.id, onFailure: "ignore" as const })));
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 0, archived: 0 });
        expect(await left([parent!, deadParent!, newer!])).toEqual([parent!.id, deadParent!.id, newer!.id]);
        await store.cancelJob(kid.id, T);
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 2, archived: 0 });
        expect(await left([parent!, deadParent!, newer!])).toEqual([newer!.id]);
      });

      it("is bounded and fair: a tenant's share per pass, its oldest first across its queues; suspended tenants are left alone", async () => {
        const [A, B, C] = ["ta", "tb", "tc"] as [TenantId, TenantId, TenantId];
        for (const id of [A, B, C]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        await system.forTenant(A).updateQueueRetention("x", { completedMaxAgeMs: SEC }, T);
        const a = await insert(
          ...[9, 8, 7].map((s) => done("x", "completed", s * SEC, { tenantId: A })),
          ...[99, 30, 20].map((s) => done("y", "completed", s * SEC, { tenantId: A })),
        );
        const [b] = await insert(done("y", "completed", 11 * SEC, { tenantId: B }));
        const [c] = await insert(done("y", "completed", 99 * SEC, { tenantId: C }));
        await system.setTenantStatus(C, "suspended", T);
        // Two tenants with something to delete: a share of 2 each (B has one).
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 4)).toEqual({ deleted: 3, archived: 0 });
        expect(await left([...a, b!])).toEqual([a[0]!.id, a[1]!.id, a[2]!.id, a[5]!.id]);
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 4)).toEqual({ deleted: 4, archived: 0 });
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 4)).toEqual({ deleted: 0, archived: 0 });
        await system.setTenantStatus(C, "active", T); // (a suspended tenant's view refuses every call)
        expect(await left([c!])).toEqual([c!.id]);
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 4)).toEqual({ deleted: 1, archived: 0 });
      });

      it("deletes a job's history with it, and a flow verdict once its flow has no jobs left", async () => {
        await store.updateQueueRetention("q", { deadMaxAgeMs: SEC }, T);
        const [j] = await insert(makeJob({ state: "active", leaseToken: "t", flowId: "f", flowKey: "only" }));
        await store.markDead(j!.id, "t", "boom", T - 20 * SEC);
        expect(await store.getFlowOutcome("f")).toBeDefined();
        expect(await system.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 1, archived: 0 });
        expect(await store.listJobEvents(j!.id)).toEqual([]);
        expect(await store.getFlowOutcome("f")).toBeUndefined();
      });
    });

    describe("the archive and restore", () => {
      it("is off by default; a queue turns it on (validated); only that queue's jobs are archived", async () => {
        expect((await store.getQueueRetention("arch")).archive).toBe(false);
        await store.updateQueueRetention("arch", { archive: true }, T);
        await expect(store.updateQueueRetention("arch", { archive: null as unknown as boolean }, T)).rejects.toThrow(new ValidationError("archive must be true or false"));
        expect(await store.getQueueRetention("arch")).toMatchObject({ archive: true, completedMaxAgeMs: null });
        const [kept, gone] = await (async () => {
          const jobs = [done("arch", "completed", 20 * SEC), done("plain", "completed", 20 * SEC)];
          for (const j of jobs) await store.insertJob(j);
          return jobs;
        })();
        expect(await pass()).toEqual({ deleted: 2, archived: 1 });
        expect(await archivedIds("arch")).toEqual([kept!.id]);
        expect(await archivedIds("plain")).toEqual([]);
        expect(await store.getJob(gone!.id)).toBeUndefined();
        // Off again: the next job of the queue is just deleted; what is archived stays.
        await store.updateQueueRetention("arch", { archive: false }, T);
        await store.insertJob(done("arch", "completed", 20 * SEC));
        expect(await pass()).toEqual({ deleted: 1, archived: 0 });
        expect(await archivedIds("arch")).toEqual([kept!.id]);
      });

      it("copies the whole job, its dependencies and why (age or count), and deletes it in the same pass", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC, deadMaxCount: 1 }, T);
        const parent = done("p", "completed", 2 * SEC); // kept: the global 10 s
        await store.insertJob(parent);
        const child = done("arch", "completed", 5 * SEC, {
          payload: { to: "a@example.test" },
          result: { ok: true },
          uniqueKey: "k1",
          attempts: 2,
          startedAt: T - 6 * SEC,
          flowId: null,
        });
        await store.insertJobs([child], [], [{ childId: child.id, parentId: parent.id, onFailure: "continue" }]);
        const [oldDead, newDead] = [done("arch", "dead", 9 * SEC, { lastError: "boom", attempts: 3 }), done("arch", "dead", 8 * SEC)];
        for (const j of [oldDead!, newDead!]) await store.insertJob(j);
        await store.appendJobEvent(child.id, "completed", null, T - 5 * SEC);

        expect(await pass()).toEqual({ deleted: 2, archived: 2 });
        const { items, nextCursor } = await store.listArchivedJobs("arch", {});
        expect(nextCursor).toBeNull();
        // Both archived at T: newest first is then by id, descending.
        expect(items).toEqual([
          { job: oldDead, dependencies: [], archivedAt: T, reason: "count" },
          { job: child, dependencies: [{ parentId: parent.id, onFailure: "continue" }], archivedAt: T, reason: "age" },
        ]);
        for (const j of [child, oldDead!]) expect(await store.getJob(j.id)).toBeUndefined();
        expect(await store.listJobEvents(child.id)).toEqual([]); // history is not archived
        expect(await store.getJob(newDead!.id)).toEqual(newDead);
      });

      it("lists a queue's archive newest first, a page at a time", async () => {
        await store.updateQueueRetention("arch", { archive: true }, T);
        await store.updateQueueRetention("other", { archive: true }, T);
        const jobs = [1, 2, 3, 4, 5].map((i) => done("arch", "completed", 100 * SEC - i));
        for (const j of [...jobs, done("other", "completed", 100 * SEC)]) await store.insertJob(j);
        // One a pass, oldest first, archived at T, T+1, ...
        for (let i = 0; i < 6; i++) await pass(T + i, 1);
        const first = await store.listArchivedJobs("arch", { limit: 2 });
        const second = await store.listArchivedJobs("arch", { limit: 2, cursor: first.nextCursor! });
        const third = await store.listArchivedJobs("arch", { limit: 2, cursor: second.nextCursor! });
        expect([first, second, third].map((p) => p.items.map((a) => a.job.id))).toEqual([
          [jobs[4]!.id, jobs[3]!.id],
          [jobs[2]!.id, jobs[1]!.id],
          [jobs[0]!.id],
        ]);
        expect(third.nextCursor).toBeNull();
        // The other queue's job is the oldest: archived first, at T; this queue's at T+1 to T+5.
        expect(first.items.map((a) => a.archivedAt)).toEqual([T + 5, T + 4]);
        expect(await archivedIds("other")).toHaveLength(1);
        await expect(store.listArchivedJobs("arch", { cursor: "nope" })).rejects.toThrow(new ValidationError("invalid cursor"));
      });

      it("restores a job exactly as it was, with its dependency edges, and takes it out of the archive", async () => {
        await store.updateQueueRetention("arch", { archive: true, deadMaxAgeMs: SEC }, T);
        await store.updateQueueRetention("p", { completedMaxAgeMs: SEC }, T);
        const parent = done("p", "completed", 5 * SEC);
        await store.insertJob(parent);
        const child = done("arch", "dead", 5 * SEC, { lastError: "boom", maxAttempts: 1, attempts: 1 });
        await store.insertJobs([child], [], [{ childId: child.id, parentId: parent.id, onFailure: "fail" }]);
        expect(await pass()).toEqual({ deleted: 2, archived: 1 }); // the parent is just deleted

        const restored = { ...child, finishedAt: T + 1, updatedAt: T + 1 }; // a fresh finish time
        expect(await store.restoreArchivedJob(child.id, T + 1)).toEqual(restored);
        expect(await store.getJob(child.id)).toEqual(restored);
        expect(await archivedIds("arch")).toEqual([]);
        expect((await store.listDependencies(child.id)).map((d) => d.jobId)).toEqual([parent.id]);
        // With its edge back, a retry still knows the dependency is gone.
        await expect(store.retryJob(child.id, T + 1)).rejects.toThrow(`its dependency ${parent.id} no longer exists`);
        await expect(store.restoreArchivedJob(child.id, T + 1)).rejects.toThrow(new NotFoundError(`archived job ${child.id} not found`));
      });

      it("refuses a restore while a job has its id or its unique key, and changes nothing", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        const [a, b] = [done("arch", "completed", 5 * SEC), done("arch", "completed", 5 * SEC, { uniqueKey: "k" })];
        for (const j of [a!, b!]) await store.insertJob(j);
        expect(await pass()).toEqual({ deleted: 2, archived: 2 });
        const before = await store.listArchivedJobs("arch", {});

        const sameId = makeJob({ id: a!.id, queue: "elsewhere" });
        const sameKey = done("arch", "completed", 0, { uniqueKey: "k" }); // finished jobs count too
        for (const j of [sameId, sameKey]) await store.insertJob(j);
        await expect(store.restoreArchivedJob(a!.id, T)).rejects.toThrow(new ConflictError(`archived job ${a!.id} can't be restored: a job with this id exists`));
        await expect(store.restoreArchivedJob(b!.id, T)).rejects.toThrow(
          new ConflictError(`archived job ${b!.id} can't be restored: job ${sameKey.id} in queue arch has its unique key k`),
        );
        expect(await store.listArchivedJobs("arch", {})).toEqual(before);
        expect(await store.getJob(sameId.id)).toEqual(sameId);
        await expect(store.restoreArchivedJob("no-such-job", T)).rejects.toThrow(NotFoundError);
      });

      it("a restored job gets a fresh finish time: the next passes leave it until its max age has passed again", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: 60 * SEC }, T);
        const job = done("arch", "completed", 120 * SEC);
        await store.insertJob(job);
        expect(await pass()).toEqual({ deleted: 1, archived: 1 });
        await store.restoreArchivedJob(job.id, T + 1);
        expect(await pass(T + 1)).toEqual({ deleted: 0, archived: 0 });
        expect(await pass(T + 1 + 60 * SEC)).toEqual({ deleted: 0, archived: 0 }); // exactly its max age: kept
        expect(await pass(T + 2 + 60 * SEC)).toEqual({ deleted: 1, archived: 1 });
      });

      /** A flow job archived from a flow of its own, and the flow's verdict (recorded at `verdictAgo`). */
      async function archivedFlowJob(flowId: string, verdictAgo: number) {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        const job = makeJob({ queue: "arch", state: "active", leaseToken: "t", flowId, flowKey: "only" });
        await store.insertJob(job);
        await store.completeJob(job.id, "t", null, T - verdictAgo); // the flow's only job: records its verdict
        await pass(); // archives the job; deletes the verdict if it is past the global 10 s
        expect(await archivedIds("arch")).toContain(job.id);
        return job;
      }

      it("refuses to restore a flow job while another job has its flow key", async () => {
        const job = await archivedFlowJob("fk", 2 * SEC);
        const other = makeJob({ queue: "arch", flowId: "fk", flowKey: "only" });
        await store.insertJob(other);
        await expect(store.restoreArchivedJob(job.id, T)).rejects.toThrow(
          new ConflictError(`archived job ${job.id} can't be restored: job ${other.id} of flow fk has its flow key only`),
        );
        expect(await archivedIds("arch")).toEqual([job.id]);
      });

      it("a flow key taken in another tenant is a clean conflict too (the key is global), and tells nothing about that job", async () => {
        const job = await archivedFlowJob("fx", 2 * SEC);
        const B = "tb" as TenantId;
        await system.insertTenant({ id: B, name: B, status: "active", createdAt: T, updatedAt: T });
        await system.forTenant(B).insertJob(makeJob({ tenantId: B, queue: "arch", flowId: "fx", flowKey: "only" }));
        await expect(store.restoreArchivedJob(job.id, T)).rejects.toThrow(
          new ConflictError(`archived job ${job.id} can't be restored: another job of flow fx has its flow key only`),
        );
        expect(await archivedIds("arch")).toEqual([job.id]);
      });

      it("refuses to restore a flow job whose flow's result was deleted; restores it while the result is kept", async () => {
        const gone = await archivedFlowJob("fg", 20 * SEC);
        expect(await store.getFlowOutcome("fg")).toBeUndefined();
        await expect(store.restoreArchivedJob(gone.id, T)).rejects.toThrow(
          new ConflictError(`archived job ${gone.id} can't be restored: its flow fg has finished and its result was deleted`),
        );
        expect(await archivedIds("arch")).toEqual([gone.id]); // still archived
        const kept = await archivedFlowJob("fk2", 2 * SEC);
        expect(await store.getFlowOutcome("fk2")).toBeDefined();
        expect((await store.restoreArchivedJob(kept.id, T)).flowId).toBe("fk2");
        expect(await pass(T)).toEqual({ deleted: 0, archived: 0 }); // the verdict stays: its flow has a job again
        expect(await store.getFlowOutcome("fk2")).toBeDefined();
      });

      it("a failure between the copy and the delete leaves the job live and the archive empty", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        const job = done("arch", "completed", 5 * SEC);
        await store.insertJob(job);
        await store.appendJobEvent(job.id, "completed", null, T - 5 * SEC);
        const history = await store.listJobEvents(job.id);
        // The copy is made, then the delete fails; then the other way round: the copy fails.
        for (const [table, event] of [["jobs", "DELETE"], ["job_archive", "INSERT"]] as const) {
          const undo = await failOn(table, event);
          await expect(pass()).rejects.toThrow("injected failure");
          await undo();
          expect(await store.getJob(job.id)).toEqual(job);
          expect(await store.listJobEvents(job.id)).toEqual(history);
          expect(await archivedIds("arch")).toEqual([]);
        }
        expect(await pass()).toEqual({ deleted: 1, archived: 1 });
        expect(await archivedIds("arch")).toEqual([job.id]);
      });

      it("leaves a job live when its id is in the archive already (never one copy over another)", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        const first = done("arch", "completed", 5 * SEC, { result: "first" });
        await store.insertJob(first);
        expect(await pass()).toEqual({ deleted: 1, archived: 1 });
        const again = done("arch", "completed", 5 * SEC, { id: first.id, result: "second" });
        await store.insertJob(again);
        expect(await pass()).toEqual({ deleted: 0, archived: 0 });
        expect(await store.getJob(first.id)).toEqual(again);
        expect((await store.listArchivedJobs("arch", {})).items.map((a) => a.job)).toEqual([first]);
      });

      it("keeps each archived job in its own tenant: listed, restored and kept there only", async () => {
        const [A, B] = ["ta", "tb"] as [TenantId, TenantId];
        for (const id of [A, B]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const [va, vb] = [system.forTenant(A), system.forTenant(B)];
        for (const v of [va, vb]) await v.updateQueueRetention("emails", { archive: true, completedMaxAgeMs: SEC }, T);
        const ja = done("emails", "completed", 5 * SEC, { tenantId: A });
        const jb = done("emails", "completed", 5 * SEC, { tenantId: B });
        await va.insertJob(ja);
        await vb.insertJob(jb);
        expect(await pass()).toEqual({ deleted: 2, archived: 2 });
        expect((await va.listArchivedJobs("emails", {})).items.map((a) => a.job)).toEqual([ja]);
        expect((await vb.listArchivedJobs("emails", {})).items.map((a) => a.job)).toEqual([jb]);
        await expect(vb.restoreArchivedJob(ja.id, T)).rejects.toThrow(new NotFoundError(`archived job ${ja.id} not found`));
        expect(await archivedIds("emails", va)).toEqual([ja.id]);
        // The database refuses to move a row to another tenant.
        await expect(raw(system, `UPDATE {job_archive} SET tenant_id = '${B}' WHERE id = '${ja.id}'`)).rejects.toThrow("job_archive.tenant_id can not change");
        expect(await va.restoreArchivedJob(ja.id, T)).toEqual({ ...ja, finishedAt: T, updatedAt: T });
        expect(await vb.getJob(ja.id)).toBeUndefined();
      });
    });

    describe("replaying dead jobs", () => {
      it("replays only the matching dead jobs: same id, payload and history, attempts reset, dead state cleared", async () => {
        const match = await dead(store, "q", 50 * SEC, { lastError: "upstream timeout", attempts: 4, payload: { n: 1 } });
        const others = [
          await dead(store, "q", 50 * SEC, { lastError: "bad input", attempts: 4 }), // other error
          await dead(store, "q", 50 * SEC, { lastError: "timeout", attempts: 1 }), // too few attempts
          await dead(store, "q", 90 * SEC, { lastError: "timeout", attempts: 4 }), // died too early
          await dead(store, "q", 5 * SEC, { lastError: "timeout", attempts: 4 }), // died too late
          await dead(store, "other", 50 * SEC, { lastError: "timeout", attempts: 4 }), // other queue
        ];
        const res = await conveyor.replayDeadJobs("q", { errorContains: "timeout", minAttempts: 2, diedAfter: T - 60 * SEC, diedBefore: T - 10 * SEC });
        expect(res).toEqual({ dryRun: false, replayed: [match.id], skipped: [], cursor: null, quotaReached: false });
        expect(await store.getJob(match.id)).toMatchObject({ id: match.id, state: "waiting", attempts: 0, finishedAt: null, payload: { n: 1 }, runAt: T });
        expect((await store.listJobEvents(match.id)).map((e) => e.type)).toEqual(["failed", "retried"]);
        for (const o of others) expect((await store.getJob(o.id))!.state).toBe("dead");
      });

      it("never replays a job that isn't dead, even when it is named", async () => {
        const d = await dead(store, "q", SEC);
        const cancelled = makeJob({ queue: "q", state: "cancelled", finishedAt: T - SEC });
        const completed = makeJob({ queue: "q", state: "completed", finishedAt: T - SEC });
        for (const j of [cancelled, completed]) await store.insertJob(j);
        const jobIds = [d.id, cancelled.id, completed.id, "no-such-job"];
        expect(await conveyor.replayDeadJobs("q", { jobIds, dryRun: true })).toEqual({ dryRun: true, matched: 1, replayed: [d.id], skipped: [], cursor: null, quotaReached: false });
        expect(replayedOf(await conveyor.replayDeadJobs("q", { jobIds }))).toEqual([d.id]);
        expect((await store.getJob(cancelled.id))!.state).toBe("cancelled");
        expect((await store.getJob(completed.id))!.state).toBe("completed");
      });

      it("a dry run changes nothing and reports the count and what this call would replay, in death order", async () => {
        const jobs: Job[] = [];
        for (let i = 0; i < 12; i++) jobs.push(await dead(store, "q", (20 - i) * SEC));
        const before = await store.listEvents();
        expect(await conveyor.replayDeadJobs("q", { dryRun: true, max: 5 })).toEqual({
          dryRun: true,
          matched: 12,
          replayed: jobs.slice(0, 5).map((j) => j.id),
          skipped: [],
          cursor: expect.any(String),
          quotaReached: false,
        });
        expect((await store.countJobs("q")).dead).toBe(12);
        expect(await store.listEvents()).toEqual(before);
      });

      it("a dry run predicts what the real run then does: skips for a unique key the run itself takes, and for a missing dependency", async () => {
        const a = await dead(store, "q", 40 * SEC, { uniqueKey: "k" });
        const b = await dead(store, "q", 30 * SEC, { uniqueKey: "k" }); // a's replay takes k first
        const c = await dead(store, "q", 20 * SEC);
        await raw(system, `INSERT INTO {job_dependencies} (child_id, parent_id, on_failure, tenant_id) VALUES ('${c.id}', 'gone-parent', 'fail', 'default')`);
        const d = await dead(store, "q", 10 * SEC);
        const e = await dead(store, "q", 5 * SEC); // beyond max: for the next call
        const dry = await conveyor.replayDeadJobs("q", { dryRun: true, max: 4 });
        expect(dry).toEqual({
          dryRun: true,
          matched: 5,
          replayed: [a.id, d.id],
          skipped: [
            { jobId: b.id, error: expect.stringContaining(`job ${a.id}`) },
            { jobId: c.id, error: expect.stringContaining("gone-parent") },
          ],
          cursor: expect.any(String),
          quotaReached: false,
        });
        expect((await store.countJobs("q")).dead).toBe(5); // changed nothing
        const real = await conveyor.replayDeadJobs("q", { max: 4 });
        expect(real).toEqual({ ...dry, dryRun: false, matched: undefined });
        expect((await store.getJob(e.id))!.state).toBe("dead");
      });

      it("examines at most `max` jobs a call and returns a cursor; the next call goes on from it", async () => {
        const jobs: Job[] = [];
        for (let i = 0; i < 5; i++) jobs.push(await dead(store, "q", (10 - i) * SEC));
        const ids = jobs.map((j) => j.id);
        const first = await conveyor.replayDeadJobs("q", { max: 2 });
        expect(first).toMatchObject({ replayed: ids.slice(0, 2), cursor: expect.any(String) });
        if (first.dryRun) throw new Error("unreachable");
        // A dry run from the cursor sees what is left.
        expect(await conveyor.replayDeadJobs("q", { dryRun: true, cursor: first.cursor! })).toMatchObject({ matched: 3 });
        const second = await conveyor.replayDeadJobs("q", { max: 2, cursor: first.cursor! });
        expect(second).toMatchObject({ replayed: ids.slice(2, 4) });
        if (second.dryRun) throw new Error("unreachable");
        expect(await conveyor.replayDeadJobs("q", { max: 2, cursor: second.cursor! })).toMatchObject({ replayed: ids.slice(4), cursor: null });
        await expect(conveyor.replayDeadJobs("q", { cursor: "nope" })).rejects.toThrow(new ValidationError("invalid cursor"));
        await expect(conveyor.replayDeadJobs("q", { max: 0 })).rejects.toThrow(new ValidationError("max must be >= 1"));
        await expect(conveyor.replayDeadJobs("q", { ratePerSecond: 0 })).rejects.toThrow(new ValidationError("ratePerSecond must be a positive number"));
      });

      it("skips, with the reason, a job whose unique key a live job has, and replays the rest", async () => {
        const keyed = await dead(store, "q", 10 * SEC, { uniqueKey: "k" });
        const plain = await dead(store, "q", 5 * SEC);
        const holder = makeJob({ queue: "q", uniqueKey: "k" });
        await store.insertJob(holder);
        const res = await conveyor.replayDeadJobs("q");
        expect(res).toEqual({
          dryRun: false,
          replayed: [plain.id],
          skipped: [{ jobId: keyed.id, error: expect.stringContaining(`${holder.id}`) }],
          cursor: null,
          quotaReached: false,
        });
        expect(await store.getJob(keyed.id)).toEqual(keyed);
      });

      it("stops at the tenant's job quota, with a cursor that retries the job it stopped at", async () => {
        const jobs = [await dead(store, "q", 3 * SEC), await dead(store, "q", 2 * SEC), await dead(store, "q", SEC)];
        await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 2 } }, T);
        const res = await conveyor.replayDeadJobs("q");
        expect(res).toMatchObject({ replayed: [jobs[0]!.id, jobs[1]!.id], skipped: [{ jobId: jobs[2]!.id }], quotaReached: true });
        await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 10 } }, T);
        expect(await conveyor.replayDeadJobs("q", { cursor: (res as { cursor: string }).cursor })).toMatchObject({ replayed: [jobs[2]!.id], cursor: null });
      });

      it("never touches another tenant's dead jobs, even by id", async () => {
        const [A, B] = ["ta", "tb"] as [TenantId, TenantId];
        for (const id of [A, B]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const [a, b] = [await conveyor.forTenant(A), await conveyor.forTenant(B)];
        const ja = await dead(system.forTenant(A), "q", SEC, { tenantId: A });
        const jb = await dead(system.forTenant(B), "q", SEC, { tenantId: B });
        expect(await b.replayDeadJobs("q", { jobIds: [ja.id], dryRun: true })).toMatchObject({ matched: 0 });
        expect(replayedOf(await b.replayDeadJobs("q", { jobIds: [ja.id] }))).toEqual([]);
        expect(replayedOf(await b.replayDeadJobs("q"))).toEqual([jb.id]);
        expect((await a.getJob(ja.id)).state).toBe("dead");
      });
    });

    describe("purging dead and archived jobs, and the archive's export", () => {
      it("only counts without a confirmation; deletes, history and all, with the exact count; refuses a wrong or stale one", async () => {
        const match = [await dead(store, "q", 30 * SEC, { lastError: "disk full" }), await dead(store, "q", 20 * SEC, { lastError: "disk full!" })];
        const other = await dead(store, "q", 20 * SEC, { lastError: "timeout" });
        const live = makeJob({ queue: "q", lastError: "disk full" });
        await store.insertJob(live);
        const filter = { errorContains: "disk full" };
        expect(await conveyor.purgeDeadJobs("q", filter)).toEqual({ dryRun: true, matched: 2, kept: 0, deleted: 0, limit: 1000 });
        await expect(conveyor.purgeDeadJobs("q", { ...filter, confirm: 3 })).rejects.toThrow(new ConflictError(purgeCountChanged(3, 2)));
        match.push(await dead(store, "q", 10 * SEC, { lastError: "disk full" })); // the count is stale now
        await expect(conveyor.purgeDeadJobs("q", { ...filter, confirm: 2 })).rejects.toThrow(ConflictError);
        expect((await store.countJobs("q")).dead).toBe(4); // nothing was deleted
        expect(await conveyor.purgeDeadJobs("q", { ...filter, confirm: 3 })).toEqual({ dryRun: false, matched: 3, kept: 0, deleted: 3, limit: 1000 });
        for (const j of match) {
          expect(await store.getJob(j.id)).toBeUndefined();
          expect(await store.listJobEvents(j.id)).toEqual([]);
        }
        expect((await store.getJob(other.id))!.state).toBe("dead");
        expect((await store.getJob(live.id))!.state).toBe("waiting");
      });

      it("keeps a dead job an unfinished job depends on, and says so", async () => {
        const parent = await dead(store, "q", 20 * SEC);
        const plain = await dead(store, "q", 10 * SEC);
        const child = makeJob({ queue: "kids" });
        await store.insertJobs([child], [], [{ childId: child.id, parentId: parent.id, onFailure: "ignore" }]);
        expect(await conveyor.purgeDeadJobs("q")).toMatchObject({ dryRun: true, matched: 1, kept: 1 });
        expect(await conveyor.purgeDeadJobs("q", { confirm: 1 })).toMatchObject({ deleted: 1, kept: 1 });
        expect(await store.getJob(plain.id)).toBeUndefined();
        expect((await store.getJob(parent.id))!.state).toBe("dead");
      });

      it("a confirmed purge is one transaction: refused over its limit, deleting nothing; within it, all of them", async () => {
        for (let i = 0; i < 5; i++) await dead(store, "q", (10 - i) * SEC);
        expect(await conveyor.purgeDeadJobs("q", { max: 4 })).toEqual({ dryRun: true, matched: 5, kept: 0, deleted: 0, limit: 4 });
        await expect(conveyor.purgeDeadJobs("q", { confirm: 5, max: 4 })).rejects.toThrow(new ConflictError(purgeTooLarge(5, 4)));
        expect((await store.countJobs("q")).dead).toBe(5);
        expect((await entries(system)).filter(([a]) => a === "job.purge")).toEqual([]);
        // Narrowed to fit the limit, or with a higher one: all of them, in one go.
        expect(await conveyor.purgeDeadJobs("q", { confirm: 3, max: 4, diedBefore: T - 7 * SEC })).toMatchObject({ deleted: 3 });
        expect(await conveyor.purgeDeadJobs("q", { confirm: 2, max: 4 })).toMatchObject({ deleted: 2 });
        expect((await store.countJobs("q")).dead).toBe(0);
        await expect(conveyor.purgeDeadJobs("q", { max: 10_001 })).rejects.toThrow(new ValidationError("max must be <= 10000"));
      });

      it("never touches another tenant's dead jobs, even by id", async () => {
        const [A, B] = ["ta", "tb"] as [TenantId, TenantId];
        for (const id of [A, B]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const [a, b] = [await conveyor.forTenant(A), await conveyor.forTenant(B)];
        const ja = await dead(system.forTenant(A), "q", SEC, { tenantId: A });
        await dead(system.forTenant(B), "q", SEC, { tenantId: B });
        expect(await b.purgeDeadJobs("q", { jobIds: [ja.id] })).toMatchObject({ matched: 0 });
        expect(await b.purgeDeadJobs("q", { confirm: 1 })).toMatchObject({ deleted: 1 });
        expect((await a.getJob(ja.id)).state).toBe("dead");
      });

      /** Archive jobs of `queue`: one per pass, archived at T + i. */
      async function archive(queue: string, n: number): Promise<Job[]> {
        await store.updateQueueRetention(queue, { archive: true, completedMaxAgeMs: SEC }, T);
        const jobs: Job[] = [];
        for (let i = 0; i < n; i++) {
          const j = makeJob({ queue, state: "completed", finishedAt: T - 100 * SEC + i, payload: { i }, result: { ok: i } });
          await store.insertJob(j);
          jobs.push(j);
        }
        for (let i = 0; i < n; i++) await system.deleteExpiredJobs(T + i, DEFAULTS, 1);
        return jobs;
      }

      it("purges archived jobs older than a time, confirmed the same way", async () => {
        const jobs = await archive("arch", 4); // archived at T, T+1, T+2, T+3
        expect(await conveyor.purgeArchive("arch", { archivedBefore: T + 2 })).toEqual({ dryRun: true, matched: 2, kept: 0, deleted: 0, limit: 1000 });
        await expect(conveyor.purgeArchive("arch", { archivedBefore: T + 2, confirm: 4 })).rejects.toThrow(ConflictError);
        expect(await conveyor.purgeArchive("arch", { archivedBefore: T + 2, confirm: 2 })).toMatchObject({ deleted: 2 });
        expect((await conveyor.listArchivedJobs("arch")).items.map((a) => a.job.id)).toEqual([jobs[3]!.id, jobs[2]!.id]);
      });

      it("exports the archive as JSON lines and imports it back, skipping jobs that exist; another tenant's file is refused", async () => {
        await archive("arch", 3);
        const exported = (await conveyor.listArchivedJobs("arch")).items;
        const lines = exported.map((a) => JSON.stringify(a));
        const parsed = () => lines.map((l) => JSON.parse(l) as unknown);
        // Already there: every one skipped.
        expect(await conveyor.importArchivedJobs(parsed())).toEqual({ imported: 0, skipped: exported.map((a) => ({ jobId: a.job.id, reason: "already in the archive" })) });
        // Gone from the archive, one of them live again: the other two come back exactly as they were.
        expect(await conveyor.purgeArchive("arch", { confirm: 3 })).toMatchObject({ deleted: 3 });
        const liveAgain = exported[0]!.job;
        await store.insertJob(liveAgain);
        expect(await conveyor.importArchivedJobs(parsed())).toEqual({ imported: 2, skipped: [{ jobId: liveAgain.id, reason: "a live job has its id" }] });
        expect((await conveyor.listArchivedJobs("arch")).items).toEqual(exported.slice(1));
        // Another tenant reading this file: refused before anything is written.
        const B = "tb" as TenantId;
        await system.insertTenant({ id: B, name: B, status: "active", createdAt: T, updatedAt: T });
        const b = await conveyor.forTenant(B);
        await expect(b.importArchivedJobs(parsed())).rejects.toThrow(new ValidationError(`item 1: not an archived job: job ${exported[0]!.job.id} belongs to tenant default, not tb`));
        await expect(b.importArchivedJobs([{ job: { id: "x" } }])).rejects.toThrow(ValidationError);
        expect((await b.listArchivedJobs("arch")).items).toEqual([]);
      });
    });

    describe("the trail: audit entries, quotas, suspended tenants, usage and metrics", () => {
      it("a cleanup pass writes one summary per tenant it touched, and nothing when it did nothing", async () => {
        const B = "tb" as TenantId;
        await system.insertTenant({ id: B, name: B, status: "active", createdAt: T, updatedAt: T });
        await store.updateQueueRetention("arch", { archive: true, deadMaxAgeMs: SEC }, T);
        for (const j of [finished("arch", "completed", 20 * SEC), finished("arch", "dead", 20 * SEC), finished("plain", "cancelled", 20 * SEC), finished("plain", "completed", 20 * SEC)]) await store.insertJob(j);
        await system.forTenant(B).insertJob(finished("other", "completed", 20 * SEC, { tenantId: B }));
        const before = await entries(system);
        const m = new Maintenance(conveyor);
        expect(await m.cleanup()).toBe(5);
        expect((await entries(system)).slice(before.length)).toEqual([
          [
            "retention.cleanup",
            "*",
            { deleted: { completed: 1, cancelled: 1, dead: 0 }, archived: { completed: 1, cancelled: 0, dead: 1 }, queues: ["arch", "plain"], queueCount: 2 },
          ],
        ]);
        expect(await entries(system, B)).toEqual([["retention.cleanup", "other", { deleted: { completed: 1, cancelled: 0, dead: 0 }, archived: { completed: 0, cancelled: 0, dead: 0 }, queues: ["other"], queueCount: 1 }]]);
        const entry = (await system.listAudit({ tenantId: DEFAULT_TENANT, action: "retention.cleanup" })).items[0]!;
        expect(entry.actor).toEqual({ kind: "system", tokenId: null });
        // Nothing left to do: no entry.
        const count = (await entries(system)).length;
        expect(await m.cleanup()).toBe(0);
        expect(await entries(system)).toHaveLength(count);
      });

      it("replay, purge, restore, archive purge and import write one entry per call; dry runs none; settings changes are audited", async () => {
        await conveyor.updateQueueRetention("q", { archive: true, deadMaxAgeMs: SEC, completedMaxAgeMs: SEC });
        for (let i = 0; i < 3; i++) await store.insertJob(finished("q", "dead", 100 * SEC - i, { lastError: "timeout" }));
        await store.insertJob(finished("r", "dead", 50 * SEC));
        const from = (await entries(system)).length;
        await conveyor.replayDeadJobs("q", { dryRun: true });
        await conveyor.purgeDeadJobs("r");
        expect(await entries(system)).toHaveLength(from); // dry runs write nothing
        await conveyor.replayDeadJobs("q", { errorContains: "timeout", max: 2 });
        await conveyor.purgeDeadJobs("r", { confirm: 1 });
        await new Maintenance(conveyor).cleanup(); // archives the dead job left in q: one summary
        const archived = (await conveyor.listArchivedJobs("q")).items;
        await conveyor.restoreArchivedJob(archived[0]!.job.id);
        expect((await conveyor.listArchivedJobs("q")).items).toEqual([]);
        // An export line of it (under another id, since the job is live again) read back, then purged.
        await conveyor.importArchivedJobs([JSON.parse(JSON.stringify({ ...archived[0]!, job: { ...archived[0]!.job, id: "imported-1" } }))]);
        await conveyor.purgeArchive("q", { confirm: 1 });
        expect((await entries(system)).slice(from)).toEqual([
          // Each entry is its batch's: written in the transaction that did the work, linked by the call's id.
          ["job.replay", "q", { call: expect.any(String), batch: 1, filter: { errorContains: "timeout" }, replayed: 2, skipped: 0, quotaReached: false, dryRun: false }],
          ["job.purge", "r", { filter: {}, confirmed: 1, limit: 1000, deleted: 1, kept: 0, dryRun: false }],
          ["retention.cleanup", "q", { deleted: { completed: 0, cancelled: 0, dead: 0 }, archived: { completed: 0, cancelled: 0, dead: 1 }, queues: ["q"], queueCount: 1 }],
          ["job.restore", archived[0]!.job.id, { queue: "q", state: "dead" }],
          ["archive.import", "q", { call: expect.any(String), batch: 1, imported: 1, skipped: 0, queues: ["q"], queueCount: 1 }],
          ["archive.purge", "q", { archivedBefore: null, confirmed: 1, limit: 1000, deleted: 1, dryRun: false }],
        ]);
        // The settings change at the start is audited as before.
        expect((await system.listAudit({ tenantId: DEFAULT_TENANT, action: "queue.update" })).items.map((e) => e.targetId)).toEqual(["q"]);
      });

      it("archived jobs don't count against the job quota; a restore at the quota is refused like an enqueue", async () => {
        await store.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC }, T);
        for (let i = 0; i < 3; i++) await store.insertJob(finished("q", "completed", 20 * SEC - i));
        await new Maintenance(conveyor).cleanup();
        await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 1 } }, T);
        await conveyor.enqueue({ queue: "q", name: "x" }); // 3 archived jobs, and this still fits
        const enqueueError = await conveyor.enqueue({ queue: "q", name: "x" }).catch((e: unknown) => e);
        const [first] = (await conveyor.listArchivedJobs("q")).items;
        const restoreError = await conveyor.restoreArchivedJob(first!.job.id).catch((e: unknown) => e);
        expect(restoreError).toBeInstanceOf(QuotaExceededError);
        expect((restoreError as Error).message).toBe((enqueueError as Error).message);
        expect((restoreError as Error).message).toBe("quota maxUnfinishedJobs (1) reached");
        expect(restoreError).toMatchObject({ code: "quota_exceeded", quota: "maxUnfinishedJobs", limit: 1 });
        // Refused: nothing changed, and no entry says otherwise (an entry commits only with the work it describes).
        expect((await conveyor.listArchivedJobs("q")).items).toHaveLength(3);
        expect(await conveyor.getJob(first!.job.id).catch(() => undefined)).toBeUndefined();
        expect((await system.listAudit({ tenantId: DEFAULT_TENANT, action: "job.restore" })).items).toEqual([]);
        expect(await samples(system, METRICS.restored.name)).toEqual({});
        await system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 2 } }, T);
        expect((await conveyor.restoreArchivedJob(first!.job.id)).id).toBe(first!.job.id);
        expect((await system.listAudit({ tenantId: DEFAULT_TENANT, action: "job.restore" })).items.map((e) => [e.targetId, e.details])).toEqual([
          [first!.job.id, { queue: "q", state: "completed" }],
        ]);
      });

      it("a suspended tenant's jobs are left alone by cleanup, and its replay, purge, restore and import are refused", async () => {
        const S = "ts" as TenantId;
        await system.insertTenant({ id: S, name: S, status: "active", createdAt: T, updatedAt: T });
        const s = await conveyor.forTenant(S);
        await s.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC });
        const done = finished("q", "completed", 20 * SEC, { tenantId: S });
        await system.forTenant(S).insertJob(done);
        await new Maintenance(s).cleanup();
        const [archived] = (await s.listArchivedJobs("q")).items;
        await system.forTenant(S).insertJob(finished("q", "completed", 20 * SEC, { tenantId: S }));
        await system.setTenantStatus(S, "suspended", T);
        expect(await new Maintenance(conveyor).cleanup()).toBe(0);
        expect(await entries(system, S)).toHaveLength(2); // the settings change and the first pass: nothing since
        for (const call of [
          () => s.replayDeadJobs("q"),
          () => s.replayDeadJobs("q", { dryRun: true }),
          () => s.purgeDeadJobs("q"),
          () => s.purgeArchive("q", { confirm: 1 }),
          () => s.restoreArchivedJob(archived!.job.id),
          () => s.importArchivedJobs([archived]),
        ]) {
          await expect(call()).rejects.toThrow(TenantUnavailableError);
        }
      });

      it("usage: jobs by state, archive size and the oldest finished and dead jobs, per queue, this tenant's only", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        for (const j of [finished("arch", "completed", 20 * SEC), finished("arch", "completed", 30 * SEC)]) await store.insertJob(j);
        await new Maintenance(conveyor).cleanup(); // the archive's only queue: "arch" has no jobs left
        for (const j of [finished("q", "completed", 5 * SEC), finished("q", "cancelled", 8 * SEC), finished("q", "dead", 60 * SEC), makeJob({ queue: "q" })]) await store.insertJob(j);
        const B = "tb" as TenantId;
        await system.insertTenant({ id: B, name: B, status: "active", createdAt: T, updatedAt: T });
        await system.forTenant(B).insertJob(finished("theirs", "dead", SEC, { tenantId: B }));
        clock.advance(SEC);
        const usage = await conveyor.retentionUsage();
        expect(usage.map((u) => u.queue)).toEqual(["arch", "q"]);
        expect(usage[0]).toMatchObject({ queue: "arch", archived: 2, oldestFinishedAt: null, oldestDeadAt: null, oldestFinishedAgeMs: null });
        expect(usage[1]).toMatchObject({
          queue: "q",
          counts: { waiting: 1, completed: 1, cancelled: 1, dead: 1, active: 0 },
          archived: 0,
          oldestFinishedAt: T - 8 * SEC,
          oldestFinishedAgeMs: 9 * SEC,
          oldestDeadAt: T - 60 * SEC,
          oldestDeadAgeMs: 61 * SEC,
        });
        expect(await conveyor.retentionUsage("theirs")).toEqual([expect.objectContaining({ queue: "theirs", archived: 0, oldestDeadAt: null })]);
      });

      it("metrics: counters by state and outcome (no queue or tenant label), and the archive gauge equal to the archive's size", async () => {
        await store.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC, deadMaxAgeMs: SEC }, T);
        for (const j of [finished("q", "completed", 20 * SEC), finished("q", "dead", 20 * SEC), finished("q", "completed", 30 * SEC), finished("plain", "cancelled", 20 * SEC)]) await store.insertJob(j);
        await new Maintenance(conveyor).cleanup();
        const [newest] = (await conveyor.listArchivedJobs("q")).items;
        await conveyor.restoreArchivedJob(newest!.job.id);
        await store.insertJob(finished("d", "dead", SEC, { lastError: "x" }));
        await store.insertJob(finished("d", "dead", SEC, { lastError: "y" }));
        await conveyor.replayDeadJobs("d", { errorContains: "x" });
        await conveyor.replayDeadJobs("d", { dryRun: true }); // counts nothing
        await conveyor.purgeDeadJobs("d", { confirm: 1 });
        expect(await samples(system, METRICS.deleted.name)).toEqual({ 'state="cancelled"': 1 });
        expect(await samples(system, METRICS.archived.name)).toEqual({ 'state="completed"': 2, 'state="dead"': 1 });
        expect(await samples(system, METRICS.restored.name)).toEqual({ [`state="${newest!.job.state}"`]: 1 });
        expect(await samples(system, METRICS.replayed.name)).toEqual({ 'outcome="replayed"': 1 });
        expect(await samples(system, METRICS.purged.name)).toEqual({ 'state="dead"': 1 });
        const gauge = await samples(system, METRICS.archiveSize.name);
        expect(Object.values(gauge).reduce((a, b) => a + b, 0)).toBe((await conveyor.retentionUsage("q"))[0]!.archived);
        const text = await conveyorMetrics(conveyor).render();
        expect(text).toContain("# TYPE conveyor_archive_jobs gauge");
        expect(text).toContain('conveyor_jobs_archived_total{state="completed"} 2');
        expect(text.split("\n").filter((l) => /^conveyor_(jobs_(deleted|archived|replayed|purged|restored)_total|archive_)/.test(l) && /queue=|tenant/.test(l))).toEqual([]);
      });
    });

    describe("tenant isolation", () => {
      it("one tenant's retention settings never apply to another's queue of the same name; each pass's trail is the tenant's own", async () => {
        const [A, B] = ["ta", "tb"] as [TenantId, TenantId];
        for (const id of [A, B]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const [va, vb] = [system.forTenant(A), system.forTenant(B)];
        await va.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC, deadMaxAgeMs: SEC }, T);
        const ja = [done("q", "completed", 5 * SEC, { tenantId: A }), done("q", "dead", 5 * SEC, { tenantId: A })];
        const jb = [done("q", "completed", 5 * SEC, { tenantId: B }), done("q", "dead", 5 * SEC, { tenantId: B })];
        await insert(...ja, ...jb);
        expect(await pass()).toEqual({ deleted: 2, archived: 2 });
        expect(await left([...ja, ...jb])).toEqual(jb.map((j) => j.id)); // B's queue keeps the global 10 s, and its dead jobs
        expect(await vb.getQueueRetention("q")).toMatchObject({ archive: false, completedMaxAgeMs: null });
        expect(await archivedIds("q", vb)).toEqual([]);
        expect((await entries(system, A)).filter(([a]) => a === "retention.cleanup")).toHaveLength(1);
        expect((await entries(system, B)).filter(([a]) => a === "retention.cleanup")).toEqual([]);
        expect(await samples(system, METRICS.archived.name, A)).toEqual({ 'state="completed"': 1, 'state="dead"': 1 });
        expect(await samples(system, METRICS.archived.name, B)).toEqual({});
      });

      it("a tenant's replay, purge, restore and import write their entries and metrics in that tenant only", async () => {
        const [A, B] = ["ta", "tb"] as [TenantId, TenantId];
        for (const id of [A, B]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const [a, b] = [await conveyor.forTenant(A), await conveyor.forTenant(B)];
        await dead(system.forTenant(A), "q", SEC, { tenantId: A });
        const [d1, d2] = [await dead(system.forTenant(B), "q", SEC, { tenantId: B }), await dead(system.forTenant(B), "q", 2 * SEC, { tenantId: B })];
        await b.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC });
        const archived = done("arch", "completed", 20 * SEC, { tenantId: B });
        await insert(archived);
        await new Maintenance(b).cleanup();
        const before = await entries(system, A);
        await b.replayDeadJobs("q", { jobIds: [d1.id] });
        await b.purgeDeadJobs("q", { jobIds: [d2.id], confirm: 1 });
        await b.restoreArchivedJob(archived.id);
        await b.importArchivedJobs([]);
        expect(await entries(system, A)).toEqual(before);
        expect((await entries(system, B)).map(([action]) => action)).toEqual(["queue.update", "retention.cleanup", "job.replay", "job.purge", "job.restore", "archive.import"]);
        expect(await samples(system, METRICS.replayed.name, A)).toEqual({});
        expect(await samples(system, METRICS.replayed.name, B)).toEqual({ 'outcome="replayed"': 1 });
        expect(await a.replayDeadJobs("q", { dryRun: true })).toMatchObject({ matched: 1 }); // A's dead job is still there
      });
    });

    describe("audit entries commit with the work they describe", () => {
      it("each replay batch writes its own entry, in its transaction, with that batch's counts; an empty first batch writes one too", async () => {
        // The store's batches directly, two jobs at a time (Conveyor's batching, 100 at a time and
        // linked by the call's id, is in retention-runtime.test.ts).
        const jobs = Array.from({ length: 3 }, (_, i) => makeJob({ queue: "q", state: "dead", attempts: 3, lastError: "boom", finishedAt: T - 100 * SEC + i }));
        await store.insertJobs(jobs, []);
        const base = { actor: { kind: "library" as const, tokenId: null, requestId: null }, action: "job.replay" as const, targetId: "q", at: T };
        const first = await store.replayDeadJobs({ queue: "q", filter: {}, limit: 2, now: T, audit: { ...base, details: { call: "c1", batch: 1 } }, auditIfEmpty: true });
        const second = await store.replayDeadJobs({ queue: "q", filter: {}, after: first.last, limit: 2, now: T, audit: { ...base, details: { call: "c1", batch: 2 } } });
        // Nothing left: a later batch writes nothing, the first batch of a call always one.
        await store.replayDeadJobs({ queue: "q", filter: {}, after: second.last, limit: 2, now: T, audit: { ...base, details: { call: "c1", batch: 3 } } });
        await store.replayDeadJobs({ queue: "empty", filter: {}, limit: 2, now: T, audit: { ...base, targetId: "empty", details: { call: "c2", batch: 1 } }, auditIfEmpty: true });
        expect((await entries(system)).filter(([a]) => a === "job.replay")).toEqual([
          ["job.replay", "q", { call: "c1", batch: 1, replayed: 2, skipped: 0, quotaReached: false }],
          ["job.replay", "q", { call: "c1", batch: 2, replayed: 1, skipped: 0, quotaReached: false }],
          ["job.replay", "empty", { call: "c2", batch: 1, replayed: 0, skipped: 0, quotaReached: false }],
        ]);
        // A dry run's batch is rolled back with its entry.
        await store.insertJobs([makeJob({ queue: "d", state: "dead", finishedAt: T - SEC })], []);
        await store.replayDeadJobs({ queue: "d", filter: {}, limit: 2, now: T, dryRun: true, audit: { ...base, targetId: "d" }, auditIfEmpty: true });
        expect((await entries(system)).filter(([a, t]) => a === "job.replay" && t === "d")).toEqual([]);
      });

      it("a purge is all or nothing: if one of its jobs can't be deleted, none is, and it leaves no entry", async () => {
        const jobs = Array.from({ length: 30 }, (_, i) => makeJob({ queue: "q", state: "dead", attempts: 3, lastError: "boom", finishedAt: T - 1000 * SEC + i }));
        await store.insertJobs(jobs, jobs.map((j) => ({ jobId: j.id, type: "failed", data: null, at: j.finishedAt! })));
        const stuck = jobs[20]!.id;
        // The 21st delete fails, after 20 went through inside the transaction.
        if (spec.backend === "sqlite") await raw(system, `CREATE TRIGGER inject BEFORE DELETE ON jobs WHEN OLD.id = '${stuck}' BEGIN SELECT RAISE(ABORT, 'injected failure'); END`);
        else {
          await raw(system, `CREATE FUNCTION {inject_failure}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.id = '${stuck}' THEN RAISE EXCEPTION 'injected failure'; END IF; RETURN OLD; END $$`);
          await raw(system, "CREATE TRIGGER inject BEFORE DELETE ON {jobs} FOR EACH ROW EXECUTE FUNCTION {inject_failure}()");
        }
        await expect(conveyor.purgeDeadJobs("q", { confirm: 30 })).rejects.toThrow("injected failure");
        expect((await store.countJobs("q")).dead).toBe(30);
        expect(await store.listJobEvents(jobs[0]!.id)).toHaveLength(1); // history kept too
        expect((await entries(system)).filter(([a]) => a === "job.purge")).toEqual([]);
        expect(await samples(system, METRICS.purged.name)).toEqual({});
        await raw(system, spec.backend === "sqlite" ? "DROP TRIGGER inject" : "DROP TRIGGER inject ON {jobs}");
        expect(await conveyor.purgeDeadJobs("q", { confirm: 30 })).toMatchObject({ deleted: 30 });
        expect((await entries(system)).filter(([a]) => a === "job.purge").map(([, , d]) => d)).toEqual([
          { filter: {}, confirmed: 30, limit: 1000, deleted: 30, kept: 0, dryRun: false },
        ]);
      });

      it("a batch that fails leaves neither its work nor its entry", async () => {
        await store.updateQueueRetention("arch", { archive: true, completedMaxAgeMs: SEC }, T);
        await insert(done("arch", "completed", 5 * SEC));
        const dj = await dead(store, "q", SEC);
        const before = await entries(system);
        const undo = await failOn("jobs", "DELETE");
        await expect(pass()).rejects.toThrow("injected failure");
        await expect(conveyor.purgeDeadJobs("q", { confirm: 1 })).rejects.toThrow("injected failure");
        await undo();
        expect(await entries(system)).toEqual(before);
        expect((await store.getJob(dj.id))!.state).toBe("dead");
        expect(await archivedIds("arch")).toEqual([]);
      });
    });
  });
}
