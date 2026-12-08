// Bounded work: the registry's and the claim's hot calls do the same work whatever the size of
// the tables around them. Each call is measured at two sizes (the larger ten times the smaller),
// by counts, never by time:
//
// - both backends: the statements the call sends to the database (BEGIN/COMMIT included);
// - SQLite: each statement's query plan (EXPLAIN QUERY PLAN), which must be the same at both
//   sizes and never a full scan of jobs or workers. (node:sqlite can't report rows read.)
// - PostgreSQL (PGlite): the rows the call read, from the statistics collector (sequential scan
//   rows plus index entries, of every table of the store's schema), which must be the same.
//
// Calls: a claim with 1000 / 10000 waiting labelled jobs (the worker has the labels), a claim of a
// job requiring nothing beside as many labelled ones, a heartbeat and a registration with 1000 /
// 10000 workers, and, with 5000 / 50000 old (stale and left) workers: the unroutable count, the
// worker sweep, and pages of the worker list by state and by label.
//
// One exception, older than labels: PostgreSQL's claim sorts the waiting jobs of the queues it
// claims from to pick one (see Case.withoutLabels), so its rows read grow with them. There, the
// claims are checked to do exactly the work of the same claims of jobs requiring no labels (which
// is what they did before labels existed), at both sizes. The printed table is in
// docs/operations.md ("Bounded work").
import type { PGlite } from "@electric-sql/pglite";
import type { SQLInputValue } from "node:sqlite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { UNROUTABLE_SCAN } from "../../src/storage/shared.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store, TenantStore } from "../../src/storage/store.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
/** The tenant's status is read once and cached this long: never again during a measure. */
const HOUR = 3_600_000;

/** What one call cost: statements sent, and (PostgreSQL) rows read or (SQLite) the plans of its statements. */
interface Work {
  statements: number;
  rowsRead?: number;
  plans?: string[];
}

interface Backend {
  name: string;
  /** A fresh, migrated store; `fill` runs SQL on it with {jobs} and {workers} replaced by the tables' names. */
  open(): Promise<{ store: Store; fill(sql: string): Promise<void>; measure(fn: () => Promise<unknown>): Promise<Work> }>;
  /** A row generator: `n` rows numbered i = 1..n, as the FROM of an INSERT ... SELECT. */
  series(n: number): string;
  /** `expr` (a number) as six digits, zero-padded, so that text order is number order. */
  pad(expr: string): string;
  start(): Promise<void>;
  close(): Promise<void>;
}

function sqliteBackend(): Backend {
  return {
    name: "SQLite",
    async open() {
      const store = new SqliteStore(":memory:", { tenantCheckMs: HOUR });
      await store.migrate();
      // Every statement goes through the connection's cache of prepared statements (stmt), or is
      // a transaction's BEGIN/COMMIT (db.exec): count both, and keep the SQL of the first.
      const conn = (store as unknown as { c: { stmt(sql: string): unknown } }).c;
      const stmt = conn.stmt.bind(conn);
      const exec = store.db.exec.bind(store.db);
      let seen: string[] | undefined;
      let execs = 0;
      conn.stmt = (sql: string) => (seen?.push(sql), stmt(sql));
      store.db.exec = (sql: string) => (seen && execs++, exec(sql));
      const plan = (sql: string) =>
        (store.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(Array(countParams(sql)).fill(null) as SQLInputValue[])) as { detail: string }[]).map((r) => r.detail).join("; ");
      return {
        store,
        fill: async (sql) => (exec(sql.replaceAll("{jobs}", "jobs").replaceAll("{workers}", "workers")), exec("ANALYZE")),
        async measure(fn) {
          seen = [];
          execs = 0;
          try {
            await fn();
          } finally {
            var sqls = seen;
            seen = undefined;
          }
          return { statements: sqls.length + execs, plans: sqls.map(plan) };
        },
      };
    },
    series: (n) => `(WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < ${n}) SELECT i FROM s)`,
    pad: (expr) => `substr('000000' || ${expr}, -6)`,
    start: async () => {},
    close: async () => {},
  };
}

/** The number of ? parameters of a SQLite statement (outside quoted text). */
function countParams(sql: string): number {
  return sql.replace(/'[^']*'/g, "").split("?").length - 1;
}

function pgliteBackend(): Backend {
  let pg: PGlite;
  let n = 0;
  return {
    name: "PGlite",
    async open() {
      const admin = pgliteDb(pg, { shared: true });
      let statements: number | undefined;
      const counted = (q: Queryable): Queryable => ({
        query: (sql, params) => (statements !== undefined && statements++, q.query(sql, params)),
        exec: (sql) => (statements !== undefined && statements++, q.exec(sql)),
      });
      const inner = pgliteDb(pg, { shared: true });
      const db: Db = {
        ...counted(inner),
        // BEGIN and COMMIT are two more statements.
        transaction: (fn) => ((statements !== undefined && (statements += 2)), inner.transaction((tx) => fn(counted(tx)))),
        close: () => inner.close(),
      };
      const schema = `bw${++n}`;
      const store = new PostgresStore({ db, schema, tenantCheckMs: HOUR });
      await store.migrate();
      const q = (name: string) => `"${schema}".${name}`;
      const read = async () => {
        await admin.query("SELECT pg_stat_force_next_flush()");
        const row = (
          await admin.query<{ n: number }>(
            `SELECT (SELECT COALESCE(sum(seq_tup_read), 0) FROM pg_stat_user_tables WHERE schemaname = $1)
                  + (SELECT COALESCE(sum(idx_tup_read), 0) FROM pg_stat_user_indexes WHERE schemaname = $1) AS n`,
            [schema],
          )
        ).rows[0]!;
        return Number(row.n);
      };
      return {
        store,
        fill: async (sql) => admin.exec(`${sql.replaceAll("{jobs}", q("jobs")).replaceAll("{workers}", q("workers"))}; ANALYZE ${q("jobs")}; ANALYZE ${q("workers")}`),
        async measure(fn) {
          const before = await read();
          statements = 0;
          let sent: number;
          try {
            await fn();
          } finally {
            sent = statements;
            statements = undefined;
          }
          return { statements: sent, rowsRead: (await read()) - before };
        },
      };
    },
    series: (count) => `generate_series(1, ${count}) AS s(i)`,
    pad: (expr) => `lpad(${expr}::text, 6, '0')`,
    start: async () => {
      pg = await createPGlite();
    },
    close: async () => pg?.close(),
  };
}

type Fill = Pick<Backend, "series" | "pad">;

type Setup = (s: Fill & { store: Store; view: TenantStore; fill(sql: string): Promise<void> }, size: number) => Promise<() => Promise<unknown>>;

interface Case {
  name: string;
  sizes: [number, number];
  /** Fill a fresh store with `size` rows, and return the call to measure. */
  setup: Setup;
  /**
   * PostgreSQL only: the same call with no job requiring labels. PostgreSQL's claim picks its job
   * by sorting the waiting jobs of the queues it claims from (queue = ANY(...) can't walk the
   * index in order), so it reads them all, as it did before labels existed. What is checked there
   * is that labels add nothing: the same work as this at each size.
   */
  withoutLabels?: Setup;
}

const labelledJobs = ({ series, pad }: Fill, n: number, queue: string, labels: string | null) =>
  `INSERT INTO {jobs} (id, queue, name, state, run_at, created_at, updated_at, tenant_id, required_labels)
   SELECT '${queue}-' || ${pad("i")}, '${queue}', 'x', 'waiting', 0, 0, 0, 'default', ${labels === null ? "NULL" : `'${labels}'`} FROM ${series(n)}`;

const workerRows = ({ series, pad }: Fill, n: number, prefix: string, state: string, labels: string) =>
  `INSERT INTO {workers} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
   SELECT '${prefix}-' || ${pad("i")}, '${labels}', '["q"]', ${state}, ${T}, ${T}, ${T}, 'default' FROM ${series(n)}`;

/** Old workers: half stale, half left (what piles up before retention removes them). */
const oldWorkers = (f: Fill, n: number) => workerRows(f, n, "old", "CASE i % 2 WHEN 0 THEN 'stale' ELSE 'left' END", '["gpu"]');

/** A registered worker with the label gpu claims one of `size` waiting jobs, each requiring `labels`. */
const claimOne =
  (labels: string | null): Setup =>
  async (f, size) => {
    await f.fill(labelledJobs(f, size, "q", labels));
    await f.view.registerWorker({ id: "w-gpu", labels: ["gpu"], queues: ["q"] }, T);
    return () => f.view.claimNext({ queues: ["q"], workerId: "w-gpu", leaseToken: "tok", leaseExpiresAt: T + 30_000, now: T });
  };

const CASES: Case[] = [
  {
    name: "claim a labelled job (the worker has the labels)",
    sizes: [1_000, 10_000],
    setup: claimOne('["gpu"]'),
    withoutLabels: claimOne(null),
  },
  {
    name: "claim a job requiring no labels (unregistered worker; as many labelled jobs in another queue)",
    sizes: [1_000, 10_000],
    async setup(f, size) {
      await f.fill(`${labelledJobs(f, size, "gpu", '["gpu"]')}; ${labelledJobs(f, size, "plain", null)}`);
      return () => f.view.claimNext({ queues: ["plain"], workerId: "anyone", leaseToken: "tok", leaseExpiresAt: T + 30_000, now: T });
    },
    async withoutLabels(f, size) {
      await f.fill(`${labelledJobs(f, size, "gpu", null)}; ${labelledJobs(f, size, "plain", null)}`);
      return () => f.view.claimNext({ queues: ["plain"], workerId: "anyone", leaseToken: "tok", leaseExpiresAt: T + 30_000, now: T });
    },
  },
  {
    name: "heartbeat",
    sizes: [1_000, 10_000],
    async setup(f, size) {
      await f.fill(workerRows(f, size, "w", "'active'", '["gpu"]'));
      return () => f.view.heartbeatWorker("w-000500", T + 1_000);
    },
  },
  {
    name: "register a worker",
    sizes: [1_000, 10_000],
    async setup(f, size) {
      await f.fill(workerRows(f, size, "w", "'active'", '["gpu"]'));
      return () => f.view.registerWorker({ id: "w-new", labels: ["gpu", "region=eu"], queues: ["q"] }, T + 1_000);
    },
  },
  {
    name: "count unroutable jobs",
    sizes: [5_000, 50_000],
    async setup(f, size) {
      await f.fill(`${oldWorkers(f, size)}; ${labelledJobs(f, 20, "q", '["cpu"]')}`);
      await f.view.registerWorker({ id: "w-arm", labels: ["arm"], queues: ["q"] }, T);
      return async () => expect(await f.view.countUnroutableJobs(UNROUTABLE_SCAN)).toBe(20);
    },
  },
  {
    name: "worker sweep with nothing to do",
    sizes: [5_000, 50_000],
    async setup(f, size) {
      await f.fill(oldWorkers(f, size));
      await f.view.registerWorker({ id: "w-live", labels: [], queues: ["q"] }, T);
      return async () => expect((await f.view.sweepWorkers({ now: T + 1_000, timeoutMs: 30_000, limit: 100 })).stale).toEqual([]);
    },
  },
  ...(["active", "draining", "stale"] as const).map(
    (state): Case => ({
      name: `a page of ${state} workers`,
      sizes: [5_000, 50_000],
      async setup(f, size) {
        await f.fill(oldWorkers(f, size));
        for (const id of ["w-1", "w-2"]) await f.view.registerWorker({ id, labels: ["cpu"], queues: ["q"] }, T);
        if (state === "draining") await f.view.drainWorker("w-2", T, { deadline: T + 60_000 });
        return async () => expect((await f.view.findWorkers({ state, limit: 50 })).items.length).toBe({ active: 2, draining: 1, stale: 50 }[state]);
      },
    }),
  ),
  ...(["drain", "resume"] as const).map(
    (op): Case => ({
      name: `${op} a worker`,
      sizes: [5_000, 50_000],
      async setup(f, size) {
        await f.fill(oldWorkers(f, size));
        await f.view.registerWorker({ id: "w-1", labels: ["cpu"], queues: ["q"] }, T);
        if (op === "resume") await f.view.drainWorker("w-1", T, { deadline: T + 60_000 });
        return async () => expect((op === "drain" ? await f.view.drainWorker("w-1", T + 1, { deadline: T + 60_000 }) : await f.view.resumeWorker("w-1", T + 1))?.worker.state).toBe(op === "drain" ? "draining" : "active");
      },
    }),
  ),
  {
    name: "a page of the stale workers, after many that have left",
    sizes: [5_000, 50_000],
    async setup(f, size) {
      await f.fill(`${workerRows(f, size, "left", "'left'", '["gpu"]')}; ${workerRows(f, 60, "stale", "'stale'", '["gpu"]')}`);
      return async () => expect((await f.view.findWorkers({ state: "stale", limit: 50 })).items.map((w) => w.id)[0]).toBe("stale-000001");
    },
  },
  {
    name: "a page of workers with a label none of the old ones has",
    sizes: [5_000, 50_000],
    async setup(f, size) {
      await f.fill(oldWorkers(f, size));
      await f.view.registerWorker({ id: "w-cpu", labels: ["cpu"], queues: ["q"] }, T);
      return () => f.view.findWorkers({ label: "cpu", limit: 50 });
    },
  },
];

/** What is printed for the docs: one line per call and backend. */
const results: string[] = [];

describe.each([sqliteBackend(), pgliteBackend()])("bounded work ($name)", (backend) => {
  beforeAll(() => backend.start(), 60_000);
  afterAll(async () => {
    await backend.close();
    if (results.length > 0) console.log(`[bounded-work]\n${results.splice(0).join("\n")}`);
  });

  const run = async (setup: Setup, size: number): Promise<Work> => {
    const { store, fill, measure } = await backend.open();
    try {
      const view = store.forTenant(DEFAULT_TENANT);
      const call = await setup({ store, view, fill, series: backend.series, pad: backend.pad }, size);
      await view.getWorker("nobody"); // the tenant's status is read once, then cached: not in the measure
      return await measure(call);
    } finally {
      await store.close();
    }
  };

  it.each(CASES)("$name: the same work at both sizes", async (c) => {
    const [small, large] = [await run(c.setup, c.sizes[0]), await run(c.setup, c.sizes[1])];
    const show = (w: Work) => `${w.statements} statements` + (w.rowsRead === undefined ? "" : `, ${w.rowsRead} rows read`);
    results.push(`| ${c.name} | ${backend.name} | ${c.sizes.join(" / ")} | ${show(small)} / ${show(large)} |`);
    if (backend.name === "PGlite" && c.withoutLabels) {
      // The same statements, and the same rows but for at most the worker's row, read once (for
      // the first job requiring labels: one that requires none never looks at it).
      const [plainSmall, plainLarge] = [await run(c.withoutLabels, c.sizes[0]), await run(c.withoutLabels, c.sizes[1])];
      const extra = (w: Work, plain: Work) => ({ statements: w.statements - plain.statements, rowsRead: w.rowsRead! - plain.rowsRead! });
      expect(extra(large, plainLarge)).toEqual(extra(small, plainSmall));
      expect(extra(small, plainSmall).statements).toBe(0);
      expect(extra(small, plainSmall).rowsRead).toBeLessThanOrEqual(1);
    } else {
      expect(large).toEqual(small);
    }
    for (const p of small.plans ?? []) expect(p, "a full scan").not.toMatch(/\bSCAN (jobs|workers)\b(?! USING)/);
  });
});
