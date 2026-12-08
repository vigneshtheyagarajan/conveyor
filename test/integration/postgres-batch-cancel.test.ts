// PostgreSQL only: a whole-batch cancel whose one update of its jobs fails, but whose jobs, tried
// one by one afterwards (in a transaction that is always rolled back), all go through. The cancel
// reports its own error and nothing is changed: neither by the cancel nor by the one-by-one tries.
// (A trigger that refuses only the statement updating several jobs at once gets there; SQLite's
// triggers can't tell the statements apart, so there is no such test for it.)
//
// And, on a real server (two connections), what another connection commits between the cancel's
// first look and its locks: the batch's last job finishing (the cancel is refused: the batch has
// finished), or jobs joining the open batch past the cancel's limit (refused, nothing changed).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { ConflictError, ValidationError } from "../../src/core/errors.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { testSchema } from "../pg-schemas.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { LIBRARY_ACTOR } from "../../src/core/types.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { NewBatch, Store, TenantStore } from "../../src/storage/store.js";
import { raw } from "../raw-sql.js";
import { pgliteSpec, postgresSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const specs: StoreSpec[] = [pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

for (const spec of specs) {
  describe(`batch cancel refused by the set update only: ${spec.name}`, () => {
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
    });
    afterEach(async () => {
      await h.cleanup();
    });

    const snapshot = async () => ({
      batches: await raw(system, "SELECT * FROM {batches} ORDER BY id"),
      jobs: await raw(system, "SELECT id, state, finished_at, lease_token FROM {jobs} ORDER BY id"),
      history: await raw(system, "SELECT job_id, type FROM {job_events} ORDER BY id"),
      events: await raw(system, "SELECT type FROM {events} ORDER BY id"),
      audit: await raw(system, "SELECT action FROM {audit_log} ORDER BY id"),
    });

    it("reports the cancel's own error, and changes nothing", async () => {
      const id = "batch-set-refused";
      const jobs = [1, 2, 3].map(() => makeJob({ queue: "q", batchId: id }));
      const b: NewBatch = { id, name: "b", metadata: null, open: false, createdAt: T, jobs, events: [], dependencies: [] };
      await store.createBatch(b);
      const pg = system as PostgresStore;
      const s = `"${pg.schema}"`;
      // Refuses a job's cancel only from the statement that updates several jobs by id list.
      await pg.db.exec(`
        CREATE FUNCTION ${s}.refuse_set() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused as a set'; END $$;
        CREATE TRIGGER refuse_set BEFORE UPDATE ON ${s}.jobs FOR EACH ROW
          WHEN (NEW.state = 'cancelled' AND position('ANY($3' in current_query()) > 0) EXECUTE FUNCTION ${s}.refuse_set();`);
      const before = await snapshot();
      await expect(store.cancelBatch(id, T + 5, { limit: 10, audit: { action: "batch.cancel", targetId: id, actor: LIBRARY_ACTOR, at: T + 5 } })).rejects.toThrow(
        /^refused as a set$/,
      );
      expect(await snapshot()).toEqual(before);
      await pg.db.exec(`DROP TRIGGER refuse_set ON ${s}.jobs; DROP FUNCTION ${s}.refuse_set()`);
      expect((await store.cancelBatch(id, T + 6, { limit: 10 }))!.batch).toMatchObject({ state: "cancelled", counts: { cancelled: 3 } });
    });
  });
}

/**
 * A Db whose transactions, right after the first statement matching `at` returns, wait for
 * `between()` (run once), which commits something on another connection at that point.
 */
function pausedAt(db: Db, at: RegExp, hook: { between?: () => Promise<void> }): Db {
  return {
    ...db,
    transaction: (fn) =>
      db.transaction((tx) =>
        fn({
          query: async <R,>(sql: string, params?: readonly unknown[]) => {
            const res = await tx.query<R>(sql, params);
            const between = hook.between;
            if (between && at.test(sql)) {
              hook.between = undefined;
              await between();
            }
            return res;
          },
          exec: (sql) => tx.exec(sql),
        }),
      ),
  };
}

describe.runIf(TEST_DATABASE_URL)("batch cancel while another connection commits between its first look and its locks (PostgreSQL server)", () => {
  const open: PostgresStore[] = [];
  const schemas: string[] = [];
  let admin: Db;

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
  });

  /** Two stores on one new schema: the canceller (paused at `at`) and another connection. */
  async function two(at: RegExp, hook: { between?: () => Promise<void> }) {
    const schema = testSchema("bcancel");
    schemas.push(schema);
    const canceller = new PostgresStore({ db: pausedAt(await connectPg(TEST_DATABASE_URL!, { poolSize: 2 }), at, hook), schema });
    const other = new PostgresStore({ db: await connectPg(TEST_DATABASE_URL!, { poolSize: 2 }), schema });
    open.push(canceller, other);
    await other.migrate();
    return { canceller: canceller.forTenant(DEFAULT_TENANT), other: other.forTenant(DEFAULT_TENANT), root: other };
  }
  const newBatch = (id: string, n: number, isOpen: boolean): NewBatch => ({
    id,
    name: id,
    metadata: null,
    open: isOpen,
    createdAt: T,
    jobs: Array.from({ length: n }, () => makeJob({ queue: id, batchId: id })),
    events: [],
    dependencies: [],
  });

  it("the batch's last job finishes meanwhile: the cancel is refused (the batch has finished), and the finish stands, once", async () => {
    const hook: { between?: () => Promise<void> } = {};
    const { canceller, other, root } = await two(/^SELECT state FROM \S+\.batches WHERE id = \$1/, hook);
    await other.createBatch(newBatch("b-last", 1, false));
    const job = (await other.claimNext({ queues: ["b-last"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 60_000, now: T }))!.job;
    hook.between = async () => {
      await other.completeJob(job.id, "t", null, T + 1);
    };
    await expect(canceller.cancelBatch("b-last", T + 2, { limit: 10, audit: { action: "batch.cancel", targetId: "b-last", actor: LIBRARY_ACTOR, at: T + 2 } })).rejects.toThrow(
      new ConflictError("batch b-last has already finished (completed): nothing to cancel"),
    );
    expect(hook.between).toBeUndefined(); // the completion did run in between
    expect(await other.getBatch("b-last")).toMatchObject({ state: "completed", cancelledAt: null, counts: { completed: 1, cancelled: 0 } });
    expect((await other.getJob(job.id))!.state).toBe("completed");
    await root.sequenceEvents(1000);
    expect((await other.listEvents()).filter((e) => e.type.startsWith("batch.")).map((e) => e.type)).toEqual(["batch.completed"]);
    expect((await other.listAudit({})).items).toEqual([]);
  });

  it("jobs join the open batch meanwhile, past the cancel's limit: the cancel is refused, and nothing is cancelled", async () => {
    const hook: { between?: () => Promise<void> } = {};
    const { canceller, other } = await two(/FOR UPDATE$/, hook);
    await other.createBatch(newBatch("b-grow", 2, true));
    hook.between = async () => {
      const more = newBatch("b-grow", 2, true);
      await other.addBatchJobs("b-grow", more.jobs, []);
    };
    await expect(canceller.cancelBatch("b-grow", T + 2, { limit: 3 })).rejects.toThrow(
      new ValidationError("batch b-grow has more than 3 jobs to cancel, the most one call may touch (batchOperationMaxJobs); nothing was changed"),
    );
    expect(hook.between).toBeUndefined();
    expect(await other.getBatch("b-grow")).toMatchObject({ state: "open", closedAt: null, cancelledAt: null, counts: { waiting: 4, cancelled: 0 } });
    expect((await other.listJobs({ batchId: "b-grow" })).items.map((j) => j.state)).toEqual(["waiting", "waiting", "waiting", "waiting"]);
  });
});
