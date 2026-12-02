// PostgresStore: the store contract on PGlite (always) and on a real PostgreSQL server (when
// CONVEYOR_TEST_DATABASE_URL is set; `scripts/pg-dev.sh` prints one).
import { pgliteSpec, postgresSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeStoreContract } from "./store-contract.js";

describeStoreContract(pgliteSpec());
if (TEST_DATABASE_URL) describeStoreContract(postgresSpec(TEST_DATABASE_URL));
