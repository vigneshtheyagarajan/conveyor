// What a concurrency group costs a claim, measured (docs/concurrency-groups.md, "Cost").
//
// PostgreSQL (PGlite always, a server too when CONVEYOR_TEST_DATABASE_URL is set): every
// statement a claim runs is first run under EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) inside a
// savepoint that is rolled back, so the plans and row counts are those of the real statements,
// with their real parameters. SQLite: the plans of the statements a claim prepares (no counts:
// node:sqlite doesn't expose them).
//
// The data looks like a working database: mostly finished jobs, and a backlog of waiting ones.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Job } from "../../src/core/types.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { raw } from "../raw-sql.js";
import { pgliteSpec, postgresSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const FINISHED = 5000;
/** Waiting jobs of the full group, ahead of the one job that can run. */
const HELD = 200;

/** One plan node of EXPLAIN's JSON, as far as used here. */
interface PlanNode {
  "Node Type": string;
  "Relation Name"?: string;
  Alias?: string;
  "Actual Rows"?: number;
  "Actual Loops"?: number;
  "Rows Removed by Filter"?: number;
  "Shared Hit Blocks"?: number;
  "Shared Read Blocks"?: number;
  Plans?: PlanNode[];
}

interface Measured {
  statements: number;
  /** Candidate rows of each statement, in order. */
  perStatement: number[];
  /** Rows of jobs the candidate scans produced or filtered out (the candidates examined). */
  candidates: number;
  /** Times the group subquery (group_limits) ran. */
  groupProbes: number;
  blocks: number;
  seqScans: string[];
}

function walk(node: PlanNode, m: Measured): void {
  const loops = node["Actual Loops"] ?? 1;
  if (node["Relation Name"] === "jobs") {
    if (node["Node Type"] === "Seq Scan") m.seqScans.push(node.Alias ?? "jobs");
    // Candidates: the scans of the picked job (not the group counts, alias "a", nor the UPDATE's own row).
    if (node.Alias !== "a" && node.Alias !== "j" && /Scan/.test(node["Node Type"])) m.candidates += ((node["Actual Rows"] ?? 0) + (node["Rows Removed by Filter"] ?? 0)) * loops;
  }
  if (node["Relation Name"] === "group_limits") m.groupProbes += loops;
  for (const p of node.Plans ?? []) walk(p, m);
}

/** A Db whose transactions run each statement under EXPLAIN ANALYZE first (rolled back), into `into`. */
function measuring(db: Db, into: () => Measured | undefined): Db {
  const wrap = (tx: Queryable): Queryable => ({
    query: async (sql, params) => {
      const m = into();
      // The claim's own statements: the picks and the activation (not the events it records).
      if (m && /^\s*(WITH|UPDATE)\b/.test(sql) && /state = 'active', attempts/.test(sql)) {
        await tx.query("SAVEPOINT measure");
        const plan = (await tx.query(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${sql}`, params)).rows[0]!;
        await tx.query("ROLLBACK TO SAVEPOINT measure");
        const root = (Object.values(plan)[0] as { Plan: PlanNode }[])[0]!.Plan;
        m.statements++;
        const before = m.candidates;
        m.blocks += (root["Shared Hit Blocks"] ?? 0) + (root["Shared Read Blocks"] ?? 0);
        walk(root, m);
        m.perStatement.push(m.candidates - before);
      }
      return tx.query(sql, params);
    },
    exec: (sql) => tx.exec(sql),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(wrap(tx))) };
}

const specs: StoreSpec[] = [pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

describe.each(specs)("what a concurrency group costs a claim: $name", (spec) => {
  let h: StoreHarness;
  let store: PostgresStore;
  let view: TenantStore;
  let current: Measured | undefined;
  const report: string[] = [];

  beforeAll(async () => {
    await spec.prepare?.();
    h = await spec.create();
    const base = h.store as PostgresStore;
    store = new PostgresStore({ db: measuring(base.db, () => current), schema: base.schema });
    await store.migrate();
    view = store.forTenant(DEFAULT_TENANT);
    const finished: Job[] = Array.from({ length: FINISHED }, (_, i) => makeJob({ queue: i % 2 ? "q" : "r", state: "completed", finishedAt: T, concurrencyKey: i % 3 ? "g" : null }));
    for (let i = 0; i < finished.length; i += 500) await view.insertJobs(finished.slice(i, i + 500), []);
    await raw(store, "ANALYZE {jobs}");
  }, 120_000);

  afterAll(async () => {
    console.log(`[claim cost, ${spec.name}] ${report.join(" | ")}`);
    await h?.cleanup();
    await spec.teardown?.();
  });

  async function measure(label: string, queues: string[]): Promise<Measured & { claimed: Job | undefined }> {
    current = { statements: 0, perStatement: [], candidates: 0, groupProbes: 0, blocks: 0, seqScans: [] };
    const res = await view.claimNext({ queues, workerId: "w", leaseToken: `${label}-${Math.random()}`, leaseExpiresAt: T + 60_000, now: T });
    const m = current;
    current = undefined;
    report.push(`${label}: ${m.statements} statements, candidate rows ${m.perStatement.join(" + ")}, ${m.groupProbes} group probes, ${m.blocks} blocks`);
    return { ...m, claimed: res?.job };
  }

  async function backlog(queue: string, jobs: Job[]): Promise<void> {
    for (let i = 0; i < jobs.length; i += 500) await view.insertJobs(jobs.slice(i, i + 500), []);
    await raw(store, "ANALYZE {jobs}");
    void queue;
  }

  it("a job without a key, at the head: one statement, as before groups, and no group probe", async () => {
    await backlog("a", [makeJob({ queue: "a", priority: 1 }), ...Array.from({ length: HELD }, () => makeJob({ queue: "a", concurrencyKey: "g" }))]);
    const m = await measure("unkeyed head", ["a"]);
    expect(m.claimed?.concurrencyKey).toBeNull();
    expect({ statements: m.statements, groupProbes: m.groupProbes, seqScans: m.seqScans }).toEqual({ statements: 1, groupProbes: 0, seqScans: [] });
  });

  it("a job with a key whose group has room, at the head: one more statement (under the group's lock), one group probe each", async () => {
    await view.setGroupLimit("b", "g", 5, T);
    await backlog("b", Array.from({ length: HELD }, () => makeJob({ queue: "b", concurrencyKey: "g" })));
    const baseline = await measure("keyed head (for comparison: its pick)", ["b"]);
    expect(baseline.claimed?.concurrencyKey).toBe("g");
    // The pick examines what it examines without groups; the group is checked for the picked job only.
    expect(baseline.statements).toBe(2); // (plus the lock, which touches no table)
    expect(baseline.groupProbes).toBe(2); // the pick's "has a limit?" for the picked job, and the activation's check
    expect(baseline.seqScans).toEqual([]);
  });

  it("a full group at the head: the claim passes over each of its waiting jobs (measured), and still takes the job behind them", async () => {
    await view.setGroupLimit("c", "g", 1, T);
    const running = makeJob({ queue: "c", concurrencyKey: "g", state: "active", leaseToken: "x", leaseExpiresAt: T + 60_000, attempts: 1 });
    await backlog("c", [running, ...Array.from({ length: HELD }, () => makeJob({ queue: "c", concurrencyKey: "g", priority: 5 })), makeJob({ queue: "c" })]);
    const m = await measure(`full group, ${HELD} held ahead`, ["c"]);
    expect(m.claimed?.concurrencyKey).toBeNull();
    expect(m.seqScans).toEqual([]);
    // The head pick, the refused activation, and the pass over the full group (its own
    // transaction): the pass examines each held job, with a group probe for each (that is the
    // cost), and then the job behind them.
    expect(m.statements).toBe(3);
    expect(m.perStatement.at(-1)).toBe(HELD + 1);
    expect(m.groupProbes).toBeGreaterThanOrEqual(HELD);
    expect(m.groupProbes).toBeLessThanOrEqual(HELD + 3);
  });
});

describe("what a concurrency group costs a claim: SqliteStore (plans)", () => {
  it("the claim's statements use the claim index (the head pick covering, as before) and the group index, never a scan of jobs", async () => {
    const store = new SqliteStore();
    try {
      await store.migrate();
      const v = store.forTenant(DEFAULT_TENANT);
      await v.setGroupLimit("q", "g", 1, T);
      await v.insertJob(makeJob({ queue: "q", concurrencyKey: "g", state: "active", leaseToken: "x" }));
      for (let i = 0; i < 50; i++) await v.insertJob(makeJob({ queue: "q", concurrencyKey: "g", priority: 5 }));
      await v.insertJob(makeJob({ queue: "q" }));
      // Record the statements the claim prepares (a fresh store prepares each once).
      const prepared: string[] = [];
      const prepare = store.db.prepare.bind(store.db);
      store.db.prepare = ((sql: string) => (prepared.push(sql), prepare(sql))) as typeof store.db.prepare;
      expect((await v.claimNext({ queues: ["q", "r"], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 1000, now: T }))?.job.concurrencyKey).toBeNull();
      store.db.prepare = prepare;
      const claims = prepared.filter((sql) => /FROM jobs/.test(sql) && /state = 'waiting'|state = 'active'/.test(sql));
      const plans = claims.map((sql) => (store.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[]).map((r) => r.detail));
      const all = plans.flat();
      expect(all.filter((d) => /^SCAN (jobs|c|a)\b/.test(d))).toEqual([]);
      // The first look and the head pick read the claim index alone, as before groups.
      expect(plans[0]!.some((d) => /COVERING INDEX idx_jobs_claim/.test(d))).toBe(true);
      // The group checks: its limit by its key, its running jobs through the partial index.
      expect(all.some((d) => /USING INDEX sqlite_autoindex_group_limits_1/.test(d))).toBe(true);
      expect(all.some((d) => /USING COVERING INDEX idx_jobs_group_active/.test(d))).toBe(true);
    } finally {
      await store.close();
    }
  });
});
