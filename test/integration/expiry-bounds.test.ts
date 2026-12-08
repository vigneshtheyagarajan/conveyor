// Bounded work for expiry: what the sweep, the claim, the usage view with the overdue gauge, and
// the janitor cost, counted (never timed) at two sizes. Statements are counted on SQLite (executed
// prepared statements; BEGIN/COMMIT aside) and on PostgreSQL (PGlite: every query, in or out of a
// transaction), and on PGlite also the table rows read (sequential reads plus rows fetched through
// indexes) and the index entries read, from the server's statistics. Where the work is bounded,
// the numbers must be the same at both sizes. docs/architecture.md ("Expiry", "Bounded work")
// has the table these numbers come from.
import type { PGlite } from "@electric-sql/pglite";
import type { StatementSync } from "node:sqlite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";

/** The cost of one call. rowsRead and indexEntriesRead: PostgreSQL only. */
interface Cost {
  statements: number;
  rowsRead?: number;
  indexEntriesRead?: number;
}

interface Backend {
  name: string;
  /** Start what the backend needs (once, before the tests that use it). */
  start(): Promise<void>;
  /** A new, migrated store with `n` jobs inserted by `seed` (columns, then a SELECT over g.i = 1..n). */
  open(n: number, seed: (i: string) => string): Promise<Store>;
  /** Add the jobs from..to (g.i) to `store`, and refresh the statistics. */
  add(store: Store, from: number, to: number, seed: (i: string) => string): Promise<void>;
  /** What `fn` cost on `store`. */
  cost(store: Store, fn: () => Promise<unknown>): Promise<Cost>;
  /** Done with `store`: free what it holds. */
  drop(store: Store): Promise<void>;
  close(): Promise<void>;
}

const COLUMNS = "(id, queue, name, state, priority, run_at, created_at, updated_at, finished_at, expires_at, expire_after_ms, tenant_id)";

// ---------------------------------------------------------------------------------------------

function sqliteBackend(): Backend {
  const open: SqliteStore[] = [];
  let counting = 0;
  let statements = 0;
  let restore: (() => void) | undefined;
  return {
    name: "SQLite",
    async start() {},
    async open(n, seed) {
      // tenantCheckMs 0: every call looks the tenant's status up, so every measurement counts it the same way.
      const store = new SqliteStore(":memory:", { tenantCheckMs: 0 });
      open.push(store);
      await store.migrate();
      // Statistics for every table, as a running database has them (SQLite: ANALYZE; PostgreSQL: autovacuum).
      store.db.exec(`WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < ${n}) INSERT INTO jobs ${COLUMNS} SELECT ${seed("g.i")} FROM g; ANALYZE;`);
      if (!restore) {
        // Count every execution of a prepared statement (the stores run all their SQL that way).
        const proto = Object.getPrototypeOf(store.db.prepare("SELECT 1")) as Record<string, (...a: unknown[]) => unknown>;
        const originals = Object.fromEntries(["all", "get", "run", "iterate"].map((m) => [m, proto[m]!]));
        for (const [m, f] of Object.entries(originals)) {
          proto[m] = function (this: StatementSync, ...a: unknown[]) {
            if (counting > 0) statements++;
            return f.apply(this, a);
          };
        }
        restore = () => Object.assign(proto, originals);
      }
      return store;
    },
    async add(store, from, to, seed) {
      (store as SqliteStore).db.exec(`WITH RECURSIVE g(i) AS (SELECT ${from} UNION ALL SELECT i + 1 FROM g WHERE i < ${to}) INSERT INTO jobs ${COLUMNS} SELECT ${seed("g.i")} FROM g; ANALYZE;`);
    },
    async cost(_store, fn) {
      statements = 0;
      counting++;
      try {
        await fn();
      } finally {
        counting--;
      }
      return { statements };
    },
    async drop(store) {
      await store.close();
    },
    async close() {
      restore?.();
      for (const s of open) if (s.db.isOpen) await s.close();
    },
  };
}

function pgliteBackend(): Backend {
  let pg: PGlite;
  let n = 0;
  let statements = 0;
  const counted = (q: Queryable): Queryable => ({ query: (sql, p) => (statements++, q.query(sql, p)), exec: (sql) => (statements++, q.exec(sql)) });
  const counting = (db: Db): Db => ({ ...db, ...counted(db), transaction: (fn) => db.transaction((tx) => fn(counted(tx))) });
  /** Rows and index entries read so far in `schema` (the statistics, flushed now). */
  const read = async (schema: string) => {
    await pg.query("SELECT pg_stat_force_next_flush()");
    await pg.query("SELECT pg_stat_clear_snapshot()");
    const rows = (await pg.query<{ n: number }>("SELECT (coalesce(sum(seq_tup_read), 0) + coalesce(sum(idx_tup_fetch), 0))::int AS n FROM pg_stat_user_tables WHERE schemaname = $1", [schema])).rows[0]!.n;
    const entries = (await pg.query<{ n: number }>("SELECT coalesce(sum(idx_tup_read), 0)::int AS n FROM pg_stat_user_indexes WHERE schemaname = $1", [schema])).rows[0]!.n;
    return { rows, entries };
  };
  return {
    name: "PostgreSQL (PGlite)",
    async start() {
      pg = await createPGlite();
    },
    async open(size, seed) {
      const schema = `bound${++n}`;
      const store = new PostgresStore({ db: counting(pgliteDb(pg, { shared: true })), schema, tenantCheckMs: 0 });
      await store.migrate();
      // Statistics for every table, as autovacuum keeps them on a running server.
      await pg.exec(`INSERT INTO "${schema}".jobs ${COLUMNS} SELECT ${seed("g.i")} FROM generate_series(1, ${size}) AS g(i)`);
      const tables = (await pg.query<{ t: string }>("SELECT tablename AS t FROM pg_tables WHERE schemaname = $1", [schema])).rows.map((r) => `"${schema}"."${r.t}"`);
      await pg.exec(`ANALYZE ${tables.join(", ")}`);
      return store;
    },
    async add(store, from, to, seed) {
      const schema = (store as PostgresStore).schema;
      await pg.exec(`INSERT INTO "${schema}".jobs ${COLUMNS} SELECT ${seed("g.i")} FROM generate_series(${from}, ${to}) AS g(i)`);
      const tables = (await pg.query<{ t: string }>("SELECT tablename AS t FROM pg_tables WHERE schemaname = $1", [schema])).rows.map((r) => `"${schema}"."${r.t}"`);
      await pg.exec(`ANALYZE ${tables.join(", ")}`);
    },
    async cost(store, fn) {
      const schema = (store as PostgresStore).schema;
      const before = await read(schema);
      statements = 0;
      await fn();
      const counted = statements;
      const after = await read(schema);
      return { statements: counted, rowsRead: after.rows - before.rows, indexEntriesRead: after.entries - before.entries };
    },
    async drop(store) {
      await store.close();
      await pg.exec(`DROP SCHEMA "${(store as PostgresStore).schema}" CASCADE`);
    },
    async close() {
      await pg?.close();
    },
  };
}

// ---------------------------------------------------------------------------------------------

/** Job rows for the seed: the i-th of a kind, ids in order. */
const id = (prefix: string) => (i: string) => `'${prefix}-' || substr('000000' || ${i}, -6, 6)`;
// (PostgreSQL has no negative substr start: lpad there.)
const pgId = (prefix: string) => (i: string) => `'${prefix}-' || lpad(${i}::text, 6, '0')`;

/** Now: long after every seeded job was created (so none counts as enqueued in the last minute). */
const NOW = 10_000_000;
const results: string[] = [];

for (const make of [sqliteBackend, pgliteBackend]) {
  describe(`bounded work for expiry: ${make().name}`, () => {
    const backend = make();
    const ident = backend.name === "SQLite" ? id : pgId;
    /** A seed SELECT: every job in `state`, in queue q, with these columns. */
    const rows = (prefix: string, state: string, o: { priority?: number; runAt?: number; finishedAt?: string; expiresAt?: string }) => (i: string) =>
      `${ident(prefix)(i)}, 'q', 'x', '${state}', ${o.priority ?? 0}, ${o.runAt ?? 0}, 0, 0, ${o.finishedAt ?? "NULL"}, ${o.expiresAt ?? "NULL"}, NULL, 'default'`;

    beforeAll(async () => {
      await backend.start();
    });
    afterAll(async () => {
      await backend.close();
      console.log(`[bounds] ${backend.name}\n  ${results.filter((r) => r.startsWith(backend.name)).join("\n  ")}`);
    });

    /**
     * What `call` costs at each size. `grow`: for a call that changes nothing, one store, measured,
     * then filled up to the second size and measured again (cheaper than a second store).
     */
    async function atSizes(what: string, sizes: [number, number], seed: (i: string) => string, call: (store: Store) => Promise<unknown>, after?: (store: Store) => Promise<void>, grow = false): Promise<[Cost, Cost]> {
      const out: Cost[] = [];
      if (grow) {
        const store = await backend.open(sizes[0], seed);
        out.push(await backend.cost(store, () => call(store)));
        await backend.add(store, sizes[0] + 1, sizes[1], seed);
        out.push(await backend.cost(store, () => call(store)));
        await after?.(store);
        await backend.drop(store);
      }
      for (const size of grow ? [] : sizes) {
        const store = await backend.open(size, seed);
        out.push(await backend.cost(store, () => call(store)));
        await after?.(store);
        await backend.drop(store);
      }
      results.push(`${backend.name} | ${what} | ${sizes.map((s, i) => `${s}: ${JSON.stringify(out[i])}`).join(" | ")}`);
      return [out[0]!, out[1]!];
    }

    it("the sweep with a fixed limit (100): the same work with 1000 or 10000 overdue jobs", async () => {
      const [small, large] = await atSizes("sweep, limit 100", [1_000, 10_000], rows("o", "waiting", { expiresAt: "1" }), (s) => s.expireOverdue(NOW, 100), async (s) => {
        expect((await s.forTenant(DEFAULT_TENANT).countJobs("q")).expired).toBe(100);
      });
      expect(large).toEqual(small);
    });

    it("a claim behind overdue jobs the sweep hasn't reached: the same statements, but every overdue row ahead is read (see the docs)", async () => {
      // n overdue jobs of priority 10 ahead of one claimable job of priority 0.
      const seed = (i: string) => `CASE WHEN ${i} = 1 THEN 'ok-0' ELSE ${ident("o")(i)} END, 'q', 'x', 'waiting', CASE WHEN ${i} = 1 THEN 0 ELSE 10 END, 0, 0, 0, NULL, CASE WHEN ${i} = 1 THEN NULL ELSE 1 END, NULL, 'default'`;
      const claim = (s: Store) => s.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: NOW + 60_000, now: NOW });
      const [small, large] = await atSizes("claim, overdue jobs ahead", [1_001, 10_001], seed, claim, async (s) => {
        expect((await s.forTenant(DEFAULT_TENANT).getJob("ok-0"))?.state).toBe("active");
      });
      expect(large.statements).toBe(small.statements);
      // Not bounded: the claim looks past each overdue job ahead of the first it may take (the
      // PostgreSQL claim also checks first whether anything is due, through the same index).
      if (small.rowsRead !== undefined) {
        expect(small.rowsRead).toBeGreaterThanOrEqual(1_000);
        expect(large.rowsRead).toBeGreaterThanOrEqual(10_000);
      }
    });

    it("the usage view and the overdue gauge: the same work with 5000 or 50000 expired jobs", async () => {
      const [small, large] = await atSizes(
        "usage + overdue gauge",
        [5_000, 50_000],
        rows("e", "expired", { finishedAt: "1", expiresAt: "1" }),
        async (s) => [await s.forTenant(DEFAULT_TENANT).usage(NOW), await s.forTenant(DEFAULT_TENANT).countOverdue(NOW)],
        async (s) => {
          expect(await s.forTenant(DEFAULT_TENANT).usage(NOW)).toMatchObject({ expiredJobs: 1_000, deadlineCountsCapped: true });
        },
        true,
      );
      expect(large).toEqual(small);
    });

    it("the janitor removing a fixed batch (100): the same work with 1000 or 10000 old expired jobs", async () => {
      const [small, large] = await atSizes("janitor, batch 100", [1_000, 10_000], rows("e", "expired", { finishedAt: "1", expiresAt: "1" }), (s) => s.deleteFinishedBefore(NOW, 100), async (s) => {
        expect((await s.forTenant(DEFAULT_TENANT).countJobs("q")).expired).toBeGreaterThanOrEqual(900);
      });
      expect(large).toEqual(small);
    });
  });
}
