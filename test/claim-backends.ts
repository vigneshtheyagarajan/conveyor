// The backends the claim tests (rate-limit.test.ts, job-groups.test.ts) run on, each able to open
// several stores (connections) on one database: SQLite files, PostgreSQL on PGlite, and a real
// PostgreSQL server. And, for SQLite, claims from several threads at once on one file.
//
// On the server each store has its own pool, and every statement in a transaction first waits a
// random 0-2 ms (as in postgres-races.test.ts), so a read and the write that depends on it are
// far apart. PGlite has one connection: there "at once" runs one claim after another, which
// checks the logic, not the locking.
import { Worker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import type { PGlite } from "@electric-sql/pglite";
import type { Db, Queryable } from "../src/storage/postgres/db.js";
import { connectPg } from "../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { Store } from "../src/storage/store.js";
import { tempDir } from "./helpers.js";
import { testSchema } from "./pg-schemas.js";
import { createPGlite, pgliteDb } from "./pglite-db.js";

export interface Backend {
  name: string;
  /** Whether claims on separate connections really run at the same time. */
  concurrent: boolean;
  prepare?(): Promise<void>;
  teardown?(): Promise<void>;
  /** `n` stores (connections) on one new, migrated database. */
  open(n: number): Promise<Store[]>;
  /** Close everything `open` made. */
  cleanup(): Promise<void>;
  /** Transactions begun so far by the stores `open` made, where they are counted (the server). */
  transactions?(): number;
}

export function sqliteBackend(): Backend {
  const done: (() => Promise<void>)[] = [];
  return {
    name: "SQLite",
    concurrent: true,
    async open(n) {
      const tmp = tempDir();
      const stores = Array.from({ length: n }, () => new SqliteStore(tmp.file()));
      done.push(async () => {
        for (const s of stores) await s.close();
        tmp.cleanup();
      });
      await stores[0]!.migrate();
      return stores;
    },
    async cleanup() {
      for (const d of done.splice(0)) await d();
    },
  };
}

export function pgliteBackend(): Backend {
  let pg: PGlite;
  let n = 0;
  const schemas: string[] = [];
  return {
    name: "PostgreSQL (PGlite)",
    concurrent: false,
    async prepare() {
      pg = await createPGlite();
    },
    async teardown() {
      await pg?.close();
    },
    async open(count) {
      const schema = `cb${++n}`;
      schemas.push(schema);
      const stores = Array.from({ length: count }, () => new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema }));
      await stores[0]!.migrate();
      return stores;
    },
    async cleanup() {
      for (const s of schemas.splice(0)) await pg.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    },
  };
}

/** Every statement in a transaction waits a random 0-2 ms first; `begun` is called as each transaction starts. */
function jittered(db: Db, begun: () => void = () => {}): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * 2));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => (begun(), db.transaction((tx) => fn(slow(tx)))) };
}

export function serverBackend(url: string): Backend {
  let admin: Db;
  let transactions = 0;
  const open: { stores: Store[]; schema: string }[] = [];
  return {
    name: "PostgreSQL (server)",
    transactions: () => transactions,
    concurrent: true,
    async prepare() {
      admin = await connectPg(url, { poolSize: 1 });
    },
    async teardown() {
      await admin?.close();
    },
    async open(n) {
      const schema = testSchema("cb");
      const stores: Store[] = [];
      for (let i = 0; i < n; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(url, { poolSize: 2 }), () => transactions++), schema }));
      open.push({ stores, schema });
      await stores[0]!.migrate();
      return stores;
    },
    async cleanup() {
      for (const { stores, schema } of open.splice(0)) {
        for (const s of stores) await s.close();
        await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      }
    },
  };
}

/** Whether at least two of the calls were in flight together. */
export const overlapping = (calls: { start: number; end: number }[]) => calls.some((a, i) => calls.some((b, j) => i < j && a.start < b.end && b.start < a.end));

export interface ThreadClaims {
  leased: string[];
  start: number;
  end: number;
}

/**
 * `threads` SQLite connections, each in a thread of its own (test/fixtures/rate-claim-thread.mjs),
 * on one new, migrated file; `store` is one more, in this thread, for setting up and checking.
 * Call start() in beforeAll and stop() in afterAll.
 */
export function claimThreads(threads: number) {
  const entry = fileURLToPath(new URL("./fixtures/rate-claim-thread.mjs", import.meta.url));
  const barrier = new SharedArrayBuffer(4);
  let tmp: ReturnType<typeof tempDir> | undefined;
  let main: SqliteStore | undefined;
  let workers: Worker[] = [];
  let round = 0;
  return {
    get store(): SqliteStore {
      return main!;
    },
    async start(): Promise<void> {
      tmp = tempDir();
      main = new SqliteStore(tmp.file());
      await main.migrate();
      workers = await Promise.all(
        Array.from({ length: threads }, async () => {
          const w = new Worker(entry, { workerData: { file: tmp!.file(), barrier, threads } });
          await new Promise<void>((resolve, reject) => {
            w.once("error", reject);
            w.once("message", (m) => (m === "ready" ? resolve() : reject(new Error(String(m)))));
          });
          return w;
        }),
      );
    },
    async stop(): Promise<void> {
      for (const w of workers) w.postMessage("close");
      await Promise.all(workers.map((w) => new Promise((r) => w.once("exit", r))));
      await main?.close();
      tmp?.cleanup();
    },
    /** Each thread makes `claims` claims of `queue` at `at` (the default tenant), all threads released together. */
    claimAtOnce(queue: string, at: number, claims = 2): Promise<ThreadClaims[]> {
      round++;
      return Promise.all(
        workers.map(
          (w, thread) =>
            new Promise<ThreadClaims>((resolve) => {
              w.once("message", resolve);
              w.postMessage({ round, thread, queue, at, claims });
            }),
        ),
      );
    },
  };
}
