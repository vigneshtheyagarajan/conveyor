// The worker registry and label routing contract (worker-registry-contract.ts) on every backend:
// SQLite, PostgreSQL on PGlite, and a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is
// set (`scripts/pg-dev.sh` prints one). Then what only one backend can show.
import { describe, expect, it } from "vitest";
import { audit } from "../../scripts/sql-audit.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeWorkerRegistryContract } from "./worker-registry-contract.js";

describeWorkerRegistryContract(sqliteFileSpec);
describeWorkerRegistryContract(pgliteSpec());
if (TEST_DATABASE_URL) describeWorkerRegistryContract(postgresSpec(TEST_DATABASE_URL));

describe("SQLite: the claim's pick with labels", () => {
  // The pick was a covering-index search (the claim index had every column it read); the label
  // condition reads required_labels, which migration 13 added to that index, so it still is, for
  // one queue and for several (which also sort). The registry subquery is in the plan but runs
  // only for a candidate with labels ("never reads the worker registry" in the contract). The
  // statement is the store's own, as the SQL audit reads it from the source.
  it("still walks the claim index in its order, as before labels (not covering: the deadline is checked on the row)", async () => {
    const pick = audit().statements.find((s) => s.id === "SqliteTenantStore.pickClaimable#1")!.sql;
    expect(pick).toContain("required_labels IS NULL OR");
    const store = new SqliteStore();
    await store.migrate();
    const plan = (queues: number) =>
      (store.db.prepare(`EXPLAIN QUERY PLAN ${pick.replace(/‹groupHasRoom[^›]*›/, "1").replace(/‹[^›]*›/, Array(queues).fill("?").join(", "))}`).all() as { detail: string }[]).map((r) => r.detail);
    expect(plan(1)[0]).toBe("SEARCH jobs USING INDEX idx_jobs_claim (tenant_id=? AND queue=? AND state=? AND group_key=?)");
    expect(plan(1)).not.toContain("USE TEMP B-TREE FOR ORDER BY");
    expect(plan(3)[0]).toBe("SEARCH jobs USING INDEX idx_jobs_claim (tenant_id=? AND queue=? AND state=? AND group_key=?)");
    await store.close();
  });
});

describe("SQLite: the stale sweep's statements", () => {
  // Neither scans a table: overdue workers are found through the index of workers not yet stale
  // by heartbeat, and running jobs of stale workers through the index of running jobs by worker
  // (only running jobs are in it), never through one that holds every job.
  it("find workers and jobs through their partial indexes, scanning no table", async () => {
    const statements = audit().statements;
    const sql = (n: number) => statements.find((s) => s.id === `SqliteTenantStore.sweepWorkers#${n}`)!.sql;
    const store = new SqliteStore();
    await store.migrate();
    const plan = (n: number) => (store.db.prepare(`EXPLAIN QUERY PLAN ${sql(n)}`).all() as { detail: string }[]).map((r) => r.detail);
    // 1: overdue workers -> stale; 2: drained workers -> left; 3: their running jobs; 4: why each was taken.
    for (const n of [1, 2, 3, 4]) expect(plan(n).filter((d) => /^SCAN (?!need|have|json_each)/.test(d)), `statement ${n}`).toEqual([]);
    expect(plan(1)).toContain("SEARCH workers USING INDEX idx_workers_heartbeat (tenant_id=? AND last_heartbeat_at<?)");
    expect(plan(2).filter((d) => /^SEARCH (w|j) /.test(d))).toEqual([
      "SEARCH w USING INDEX idx_workers_heartbeat (tenant_id=? AND last_heartbeat_at>?)",
      "SEARCH j USING COVERING INDEX idx_jobs_worker (tenant_id=? AND worker_id=?)",
    ]);
    const jobs = plan(3).filter((d) => /^SEARCH (jobs|j) /.test(d));
    expect(jobs).toEqual(["SEARCH jobs USING COVERING INDEX idx_jobs_worker (tenant_id=?)", "SEARCH j USING COVERING INDEX idx_jobs_worker (tenant_id=?)"]);
    await store.close();
  });
});

describe("SQLite: the unroutable view's statements", () => {
  // Only labelled waiting jobs are candidates, read through their own partial index, newest first;
  // the jobs table itself is never scanned.
  it("read jobs through the index of labelled waiting jobs only", async () => {
    const statements = audit().statements;
    const store = new SqliteStore();
    await store.migrate();
    const plan = (n: number) =>
      (store.db.prepare(`EXPLAIN QUERY PLAN ${statements.find((s) => s.id === `SqliteTenantStore.listUnroutableJobs#${n}`)!.sql}`).all() as { detail: string }[]).map((r) => r.detail);
    expect(plan(1)).toEqual(["SEARCH jobs USING INDEX idx_jobs_labelled (tenant_id=? AND id<?)"]);
    expect(plan(2).filter((d) => /^(SEARCH|SCAN) (jobs|j) /.test(d))).toEqual(["SEARCH j USING INDEX idx_jobs_labelled (tenant_id=? AND id=?)"]);
    await store.close();
  });
});
