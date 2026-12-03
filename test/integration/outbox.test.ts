// The event log contract (outbox-contract.ts) on every backend: SQLite, PostgreSQL on PGlite,
// and a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set.
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeOutboxContract } from "./outbox-contract.js";

describeOutboxContract(sqliteFileSpec);
describeOutboxContract(pgliteSpec());
if (TEST_DATABASE_URL) describeOutboxContract(postgresSpec(TEST_DATABASE_URL));
