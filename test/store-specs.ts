// The store backends the shared tests run against. A spec opens a new, empty store of its kind;
// tests that are not about one backend take a spec instead of constructing a store, so that
// they can run against every backend.
import type { PGlite } from "@electric-sql/pglite";
import type { Db } from "../src/storage/postgres/db.js";
import { connectPg } from "../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { Store } from "../src/storage/store.js";
import { tempDir } from "./helpers.js";
import { createPGlite, pgliteDb } from "./pglite-db.js";
import { testSchema } from "./pg-schemas.js";

export interface StoreHarness {
  store: Store;
  /** Close the store and remove everything the harness created. */
  cleanup(): Promise<void>;
}

export interface StoreSpec {
  /** Shown in test names. */
  name: string;
  backend: "sqlite" | "postgres";
  /** A new, empty store that has not been migrated yet. */
  create(): Promise<StoreHarness>;
  /** Run once before the tests that use this spec (slow setup shared by them), and after. */
  prepare?(): Promise<void>;
  teardown?(): Promise<void>;
}

/** SqliteStore on a file in a new temporary directory (WAL, as in production). */
export const sqliteFileSpec: StoreSpec = {
  name: "SqliteStore (temp file)",
  backend: "sqlite",
  async create() {
    const tmp = tempDir();
    const store = new SqliteStore(tmp.file());
    return {
      store,
      cleanup: async () => {
        await store.close();
        tmp.cleanup();
      },
    };
  },
};

/**
 * PostgresStore on PGlite, in this process. One PGlite per test file (it takes seconds to start),
 * and a new schema for each store, dropped by cleanup. Call once per test file.
 */
export function pgliteSpec(): StoreSpec {
  let pg: PGlite | undefined;
  let n = 0;
  return {
    name: "PostgresStore (PGlite)",
    backend: "postgres",
    async prepare() {
      pg = await createPGlite();
    },
    async teardown() {
      await pg?.close();
    },
    async create() {
      const schema = `t${++n}`;
      const store = new PostgresStore({ db: pgliteDb(pg!, { shared: true }), schema });
      return {
        store,
        cleanup: async () => {
          await store.close();
          await pg!.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        },
      };
    },
  };
}

/** The real PostgreSQL server tests may use, if CONVEYOR_TEST_DATABASE_URL is set. */
export const TEST_DATABASE_URL = process.env.CONVEYOR_TEST_DATABASE_URL || undefined;

/**
 * PostgresStore on the real server at `url`, with a `pg` pool per store and a new schema for
 * each (dropped by cleanup), so test files can run at the same time on one database.
 */
export function postgresSpec(url: string): StoreSpec {
  let admin: Db | undefined;
  let n = 0;
  return {
    name: "PostgresStore (server)",
    backend: "postgres",
    async prepare() {
      admin = await connectPg(url, { poolSize: 2 });
    },
    async teardown() {
      await admin?.close();
    },
    async create() {
      const schema = testSchema("ct");
      const store = await connectPostgresStore(url, { schema, poolSize: 5 });
      return {
        store,
        cleanup: async () => {
          await store.close();
          await admin!.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        },
      };
    },
  };
}
