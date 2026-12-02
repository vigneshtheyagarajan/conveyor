// A Db (src/storage/postgres/db.ts) over PGlite: PostgreSQL compiled to WebAssembly, in this
// process. For tests only (PGlite is a dev dependency). PGlite has a single connection: its
// transaction() holds it, and other queries wait until the transaction ends, so there is no real
// concurrency. The concurrency guarantees are tested against a real server.
import { PGlite, types } from "@electric-sql/pglite";
import { parseInt8, parseNumeric, wrapDb, type Db, type Queryable } from "../src/storage/postgres/db.js";

/** A PGlite with the same type parsing as the `pg` pool: int8 and numeric as numbers. */
export async function createPGlite(): Promise<PGlite> {
  return PGlite.create({ parsers: { [types.INT8]: parseInt8, [types.NUMERIC]: parseNumeric } });
}

type PGliteLike = Pick<PGlite, "query" | "exec">;

/**
 * Give the event loop a turn. PGlite runs PostgreSQL as WebAssembly in this thread, and its
 * queries resolve through microtasks only, so without this a test file's thousands of queries
 * never let the event loop run: the test worker couldn't answer vitest for over a minute (67 s
 * measured under coverage), and vitest reported a timeout. A real server's queries wait for the
 * network, which yields anyway.
 */
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

function queryable(pg: PGliteLike): Queryable {
  return {
    async query(sql, params) {
      await turn();
      const res = await pg.query(sql, params as unknown[] | undefined);
      // rowCount as pg means it: rows returned by a SELECT, rows changed by INSERT/UPDATE/DELETE.
      // (affectedRows is 0 for a SELECT.)
      const rowCount = (res as { rowCount?: number }).rowCount ?? res.affectedRows ?? res.rows.length;
      return { rows: res.rows as Record<string, unknown>[] as never[], rowCount };
    },
    async exec(sql) {
      await turn();
      await pg.exec(sql);
    },
  };
}

/**
 * A Db over `pg`. With `shared`, closing the Db doesn't close the PGlite (other stores in the
 * test file use it); every later call through this Db fails, as after closing a pool.
 */
export function pgliteDb(pg: PGlite, { shared = false } = {}): Db {
  let closed = false;
  const open = () => {
    if (closed) throw new Error("the database is closed");
  };
  const q = queryable(pg);
  return wrapDb({
    query: async (sql, params) => (open(), q.query(sql, params)),
    exec: async (sql) => (open(), q.exec(sql)),
    transaction: async (fn) => {
      open();
      return pg.transaction((tx) => fn(queryable(tx)));
    },
    close: async () => {
      closed = true;
      if (!shared) await pg.close();
    },
  });
}
