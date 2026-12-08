// What the held-back view (TenantStore.heldGroups, GET /v1/queues/:name/held) and the group
// metrics (TenantStore.groupGauges, read at each /metrics scrape) read, measured
// (docs/concurrency-groups.md, "Seeing what is held back" and "Metrics").
//
// PostgreSQL (PGlite always, a server too when CONVEYOR_TEST_DATABASE_URL is set): the statement
// runs under EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) first, inside a savepoint that is rolled
// back, with its real parameters. SQLite: its plan. The queue has a large backlog that the view
// must not read: waiting jobs without a key, groups with room, a group without a limit; and a few
// full groups, whose waiting jobs are what it counts.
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
const UNKEYED_WAITING = 2000;
const ROOMY_GROUPS = 50; // limit 10, 1 running, 20 waiting each
const FREE_WAITING = 200; // a key without a limit
const FULL_GROUPS = 3; // limit 1, 1 running, HELD waiting each
const HELD = 30;
const WAITING = UNKEYED_WAITING + ROOMY_GROUPS * 20 + FREE_WAITING + FULL_GROUPS * HELD;
const RUNNING_WITH_KEY = ROOMY_GROUPS + FULL_GROUPS;

interface PlanNode {
  "Node Type": string;
  "Relation Name"?: string;
  Alias?: string;
  "Actual Rows"?: number;
  "Actual Loops"?: number;
  "Rows Removed by Filter"?: number;
  "Heap Fetches"?: number;
  "Shared Hit Blocks"?: number;
  "Shared Read Blocks"?: number;
  Plans?: PlanNode[];
}

interface Measured {
  /** Rows of jobs read, by alias (r: running with a key; w: waiting of a full group). */
  jobRows: Record<string, number>;
  seqScans: string[];
  blocks: number;
}

function walk(node: PlanNode, m: Measured): void {
  const loops = node["Actual Loops"] ?? 1;
  if (node["Relation Name"] === "jobs") {
    if (node["Node Type"] === "Seq Scan") m.seqScans.push(node.Alias ?? "jobs");
    const alias = node.Alias ?? "jobs";
    m.jobRows[alias] = (m.jobRows[alias] ?? 0) + ((node["Actual Rows"] ?? 0) + (node["Rows Removed by Filter"] ?? 0)) * loops;
  }
  for (const p of node.Plans ?? []) walk(p, m);
}

/** The Db, with each heldGroups and groupGauges statement measured first (EXPLAIN ANALYZE, rolled back). */
function measuring(db: Db, into: () => Measured | undefined): Db {
  const measure = async (q: Queryable, sql: string, params?: readonly unknown[]) => {
    const m = into();
    if (!m || !/AS waiting/.test(sql)) return;
    const plan = (await q.query(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${sql}`, params)).rows[0]!;
    const root = (Object.values(plan)[0] as { Plan: PlanNode }[])[0]!.Plan;
    m.blocks += (root["Shared Hit Blocks"] ?? 0) + (root["Shared Read Blocks"] ?? 0);
    walk(root, m);
  };
  // heldGroups and groupGauges read on the pool (no transaction): measure them there.
  return { ...db, query: async (sql, params) => (await measure(db, sql, params), db.query(sql, params)) };
}

async function fill(view: TenantStore): Promise<void> {
  const jobs: Job[] = [];
  for (let i = 0; i < FINISHED; i++) jobs.push(makeJob({ queue: i % 2 ? "h" : "other", state: "completed", finishedAt: T, concurrencyKey: i % 3 ? `g${i % 40}` : null }));
  for (let i = 0; i < UNKEYED_WAITING; i++) jobs.push(makeJob({ queue: "h" }));
  const running = (key: string) => makeJob({ queue: "h", concurrencyKey: key, state: "active", leaseToken: `t-${key}`, attempts: 1, startedAt: T });
  for (let g = 0; g < ROOMY_GROUPS; g++) {
    jobs.push(running(`roomy-${g}`));
    for (let i = 0; i < 20; i++) jobs.push(makeJob({ queue: "h", concurrencyKey: `roomy-${g}` }));
  }
  for (let i = 0; i < FREE_WAITING; i++) jobs.push(makeJob({ queue: "h", concurrencyKey: "free" }));
  for (let g = 0; g < FULL_GROUPS; g++) {
    jobs.push(running(`full-${g}`));
    for (let i = 0; i < HELD; i++) jobs.push(makeJob({ queue: "h", concurrencyKey: `full-${g}` }));
  }
  for (let i = 0; i < jobs.length; i += 500) await view.insertJobs(jobs.slice(i, i + 500), []);
  for (let g = 0; g < ROOMY_GROUPS; g++) await view.setGroupLimit("h", `roomy-${g}`, 10, T);
  for (let g = 0; g < FULL_GROUPS; g++) await view.setGroupLimit("h", `full-${g}`, 1, T);
}

const expected = (waiting: number, capped = false) =>
  Array.from({ length: FULL_GROUPS }, (_, g) => ({ concurrencyKey: `full-${g}`, limit: 1, active: 1, waiting, waitingCapped: capped }));

const specs: StoreSpec[] = [pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

describe.each(specs)("what the held-back view and the group metrics read: $name", (spec) => {
  let h: StoreHarness;
  let view: TenantStore;
  let current: Measured | undefined;
  const report: string[] = [];

  beforeAll(async () => {
    await spec.prepare?.();
    h = await spec.create();
    const base = h.store as PostgresStore;
    const store = new PostgresStore({ db: measuring(base.db, () => current), schema: base.schema });
    await store.migrate();
    view = store.forTenant(DEFAULT_TENANT);
    await fill(view);
    await raw(store, "ANALYZE {jobs}");
  }, 180_000);

  afterAll(async () => {
    console.log(`[held cost, ${spec.name}] ${WAITING} waiting jobs in the queue, ${RUNNING_WITH_KEY} running with a key | ${report.join(" | ")}`);
    await h?.cleanup();
    await spec.teardown?.();
  });

  async function measure(label: string, opts: { countCap?: number } = {}) {
    current = { jobRows: {}, seqScans: [], blocks: 0 };
    const held = await view.heldGroups("h", opts);
    const m = current;
    current = undefined;
    report.push(`${label}: jobs rows read ${JSON.stringify(m.jobRows)}, ${m.blocks} blocks`);
    return { held, m };
  }

  it("reads the queue's running jobs with a key, and the full groups' waiting jobs: not the other waiting jobs, and no scan", async () => {
    const { held, m } = await measure("default cap");
    expect(held).toEqual({ queue: "h", groups: expected(HELD), truncated: false });
    expect(m.seqScans).toEqual([]);
    // r: the running jobs with a key (one entry each); w: the full groups' waiting jobs.
    expect(m.jobRows).toEqual({ r: RUNNING_WITH_KEY, w: FULL_GROUPS * HELD });
    expect(m.jobRows.r! + m.jobRows.w!).toBeLessThan(WAITING / 20);
  });

  it("with a count cap, reads each full group's waiting jobs only up to it", async () => {
    const { held, m } = await measure("countCap 10", { countCap: 10 });
    expect(held.groups).toEqual(expected(10, true));
    expect(m.jobRows).toEqual({ r: RUNNING_WITH_KEY, w: FULL_GROUPS * 10 });
  });

  async function measureGauges(label: string, opts: { limit: number; countCap: number }) {
    current = { jobRows: {}, seqScans: [], blocks: 0 };
    const gauges = await view.groupGauges(opts);
    const m = current;
    current = undefined;
    report.push(`groupGauges ${label}: jobs rows read ${JSON.stringify(m.jobRows)}, ${m.blocks} blocks`);
    return { gauges, m };
  }

  it("the group metrics read the running jobs with a key, and only the chosen groups' jobs (waiting ones up to the cap): no scan", async () => {
    // limit 10: the 3 full groups, then the first 7 roomy ones in key order.
    const { gauges, m } = await measureGauges("limit 10", { limit: 10, countCap: 1000 });
    expect(gauges.truncated).toBe(true);
    expect(gauges.groups.map((g) => [g.concurrencyKey, g.active, g.waiting])).toEqual([
      ["full-0", 1, HELD], ["full-1", 1, HELD], ["full-2", 1, HELD],
      ...["0", "1", "10", "11", "12", "13", "14"].map((g) => [`roomy-${g}`, 1, 20]),
    ]); // prettier-ignore
    expect(m.seqScans).toEqual([]);
    // r: the running jobs with a key; a: each chosen group's running jobs; w: its waiting ones.
    expect(m.jobRows).toEqual({ r: RUNNING_WITH_KEY, a: 10, w: FULL_GROUPS * HELD + 7 * 20 });
    // Bounded by the limit and the cap, whatever the backlog: here a fraction of the waiting jobs.
    const capped = await measureGauges("limit 10, countCap 5", { limit: 10, countCap: 5 });
    expect(capped.m.jobRows).toEqual({ r: RUNNING_WITH_KEY, a: 10, w: 10 * 5 });
    expect(capped.m.jobRows.w).toBeLessThan(WAITING / 50);
  });
});

describe("what the held-back view and the group metrics read: SqliteStore (plan)", () => {
  it("goes through the running and waiting group indexes and the limits' key, never a scan of jobs", async () => {
    const store = new SqliteStore();
    try {
      await store.migrate();
      const view = store.forTenant(DEFAULT_TENANT);
      await fill(view);
      const prepared: string[] = [];
      const prepare = store.db.prepare.bind(store.db);
      store.db.prepare = ((sql: string) => (prepared.push(sql), prepare(sql))) as typeof store.db.prepare;
      expect((await view.heldGroups("h")).groups).toEqual(expected(HELD));
      store.db.prepare = prepare;
      const sql = prepared.find((s) => /AS waiting/.test(s))!;
      const plan = (store.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[]).map((r) => r.detail);
      expect(plan.filter((d) => /^SCAN (jobs|r|w)\b/.test(d))).toEqual([]);
      expect(plan.some((d) => /SEARCH r USING COVERING INDEX idx_jobs_concurrency_active/.test(d))).toBe(true);
      expect(plan.some((d) => /SEARCH w USING COVERING INDEX idx_jobs_concurrency_waiting/.test(d))).toBe(true);
      expect(plan.some((d) => /SEARCH g USING INDEX sqlite_autoindex_group_limits_1/.test(d))).toBe(true);
    } finally {
      await store.close();
    }
  });

  it("the group metrics' statement: the same indexes and the limits' key, never a scan of jobs", async () => {
    const store = new SqliteStore();
    try {
      await store.migrate();
      const view = store.forTenant(DEFAULT_TENANT);
      await fill(view);
      const prepared: string[] = [];
      const prepare = store.db.prepare.bind(store.db);
      store.db.prepare = ((sql: string) => (prepared.push(sql), prepare(sql))) as typeof store.db.prepare;
      expect((await view.groupGauges({ limit: 10, countCap: 1000 })).groups).toHaveLength(10);
      store.db.prepare = prepare;
      const sql = prepared.find((s) => /AS waiting/.test(s))!;
      const plan = (store.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[]).map((r) => r.detail);
      expect(plan.filter((d) => /^SCAN (jobs|r|a|w)\b/.test(d))).toEqual([]);
      expect(plan.some((d) => /SEARCH r USING COVERING INDEX idx_jobs_concurrency_active/.test(d))).toBe(true);
      expect(plan.some((d) => /SEARCH a USING COVERING INDEX idx_jobs_concurrency_active/.test(d))).toBe(true);
      expect(plan.some((d) => /SEARCH w USING COVERING INDEX idx_jobs_concurrency_waiting/.test(d))).toBe(true);
    } finally {
      await store.close();
    }
  });
});
