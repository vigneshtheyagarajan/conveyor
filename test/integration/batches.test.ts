// The batch contract (batch-contract.ts) on every backend: SQLite, PostgreSQL on PGlite, and a
// real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set (where the tests of things
// happening at the same moment run in separate connections).
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeBatchContract } from "./batch-contract.js";

describeBatchContract(sqliteFileSpec);
describeBatchContract(pgliteSpec());
if (TEST_DATABASE_URL) describeBatchContract(postgresSpec(TEST_DATABASE_URL));
