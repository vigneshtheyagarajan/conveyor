// The circuit breaker's contract (breaker-contract.ts: storage, outcomes and claims) on SQLite, on
// PostgreSQL in PGlite, and on a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set.
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeBreakerContract } from "./breaker-contract.js";

describeBreakerContract(sqliteFileSpec);
describeBreakerContract(pgliteSpec());
if (TEST_DATABASE_URL) describeBreakerContract(postgresSpec(TEST_DATABASE_URL));
