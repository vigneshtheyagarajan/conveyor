// A bounded check: on SQLite and PostgreSQL (PGlite), completing a batch's last job, cancelling a
// batch and reading a page of its jobs each run a number of SQL statements that doesn't grow with
// the batch's size. Statements are counted, not timed: every statement the store sends (SQLite:
// each run/get/all of a prepared statement and each exec; PostgreSQL: each query or exec on the
// pool or a transaction's client). The same operation on a batch of SMALL and of LARGE jobs must
// send the same number. (The counts are printed, and quoted in docs/architecture.md.)
import type { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Job, JobState } from "../../src/core/types.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { makeJob, T } from "./store-contract.js";

const SMALL = 50;
const LARGE = 5000;

interface Counter {
  on: boolean;
  n: number;
}

/** A SQLite store whose statements are counted while `counter.on`. */
function countedSqlite(counter: Counter): SqliteStore {
  const store = new SqliteStore(":memory:");
  const db = store.db as unknown as { prepare: (sql: string) => Record<string, unknown>; exec: (sql: string) => void };
  const prepare = db.prepare.bind(db);
  db.prepare = (sql: string) => {
    const st = prepare(sql);
    for (const m of ["run", "get", "all"]) {
      const f = (st[m] as (...a: unknown[]) => unknown).bind(st);
      st[m] = (...a: unknown[]) => {
        if (counter.on) counter.n++;
        return f(...a);
      };
    }
    return st;
  };
  const exec = db.exec.bind(db);
  db.exec = (sql: string) => {
    if (counter.on) counter.n++;
    return exec(sql);
  };
  return store;
}

/** A Db whose queries (on the pool and in transactions) are counted while `counter.on`. */
function countedDb(db: Db, counter: Counter): Db {
  const count = () => {
    if (counter.on) counter.n++;
  };
  const wrap = (q: Queryable): Queryable => ({
    query: async (sql, params) => (count(), q.query(sql, params)),
    exec: async (sql) => (count(), q.exec(sql)),
  });
  return { ...db, ...wrap(db), transaction: (fn) => db.transaction((tx) => fn(wrap(tx))) };
}

const backends: { name: string; open(counter: Counter): Promise<Store>; close(): Promise<void> }[] = [
  { name: "SQLite", open: async (c) => countedSqlite(c), close: async () => undefined },
  (() => {
    let pg: PGlite | undefined;
    return {
      name: "PostgreSQL (PGlite)",
      async open(c: Counter) {
        pg ??= await createPGlite();
        return new PostgresStore({ db: countedDb(pgliteDb(pg, { shared: true }), c), schema: `bounded_${Math.random().toString(36).slice(2, 8)}` });
      },
      close: async () => {
        await pg?.close();
      },
    };
  })(),
];

/** What each operation sent, by batch size. */
const results: Record<string, Record<string, Record<number, number>>> = {};

describe.each(backends)("bounded statements: $name", ({ name, open, close }) => {
  const counter: Counter = { on: false, n: 0 };
  let store: Store;

  beforeAll(async () => {
    store = await open(counter);
    await store.migrate();
  }, 120_000);
  afterAll(async () => {
    await store.close();
    await close();
    console.log(`[bounded] ${name}: ${JSON.stringify(results[name])}`);
  });

  /** Statements sent by `fn`. */
  async function counted(fn: () => Promise<unknown>): Promise<number> {
    counter.n = 0;
    counter.on = true;
    try {
      await fn();
    } finally {
      counter.on = false;
    }
    return counter.n;
  }
  const record = (op: string, size: number, n: number) => (((results[name] ??= {})[op] ??= {})[size] = n);

  /** A closed batch of `size` jobs, every one in `state` but the last, which is leased (active). */
  async function batchOf(size: number, state: JobState, tag: string): Promise<{ id: string; last: Job }> {
    const v = store.forTenant(DEFAULT_TENANT);
    const id = `b-${tag}-${size}`;
    const finished = state === "completed" ? { finishedAt: T } : {};
    const jobs = Array.from({ length: size }, (_, i) =>
      i === size - 1 ? makeJob({ queue: `${tag}${size}`, batchId: id, state: "active", leaseToken: "tok", leaseExpiresAt: T + 60_000, attempts: 1 }) : makeJob({ queue: `${tag}${size}`, batchId: id, state, ...finished }),
    );
    await v.createBatch({ id, name: tag, metadata: null, open: false, createdAt: T, jobs, events: [], callback: { queue: "done", name: "cb", data: {}, maxAttempts: 3, backoff: null } });
    return { id, last: jobs[size - 1]! };
  }

  it("completing the last job of a batch (its finish, event and callback included)", async () => {
    const v = store.forTenant(DEFAULT_TENANT);
    for (const size of [SMALL, LARGE]) {
      const { id, last } = await batchOf(size, "completed", "fin");
      await v.getBatch(id); // the view's tenant check, out of the count
      record("complete the last job", size, await counted(() => v.completeJob(last.id, "tok", null, T + 1)));
      expect((await v.getBatch(id))!.state).toBe("completed");
    }
    expect(results[name]!["complete the last job"]![LARGE]).toBe(results[name]!["complete the last job"]![SMALL]);
  }, 120_000);

  it("cancelling a batch: every unfinished job at once", async () => {
    const v = store.forTenant(DEFAULT_TENANT);
    for (const size of [SMALL, LARGE]) {
      const { id } = await batchOf(size, "waiting", "cancel");
      await v.getBatch(id);
      record("cancel the batch", size, await counted(() => v.cancelBatch(id, T + 1, { limit: 100_000 })));
      expect(await v.getBatch(id)).toMatchObject({ state: "cancelled", counts: { cancelled: size } });
    }
    expect(results[name]!["cancel the batch"]![LARGE]).toBe(results[name]!["cancel the batch"]![SMALL]);
  }, 120_000);

  it("reading a batch and a page of its jobs", async () => {
    const v = store.forTenant(DEFAULT_TENANT);
    for (const size of [SMALL, LARGE]) {
      const { id } = await batchOf(size, "waiting", "read");
      await v.getBatch(id);
      record("read the batch and a page of 50 jobs", size, await counted(async () => (await v.getBatch(id), v.listJobs({ batchId: id, limit: 50 }))));
    }
    expect(results[name]!["read the batch and a page of 50 jobs"]![LARGE]).toBe(results[name]!["read the batch and a page of 50 jobs"]![SMALL]);
  }, 120_000);
});
