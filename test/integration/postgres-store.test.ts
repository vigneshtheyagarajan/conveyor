// PostgresStore: the store, tenant, fairness and retention contracts, on PGlite (always) and on a real
// PostgreSQL server (when CONVEYOR_TEST_DATABASE_URL is set; `scripts/pg-dev.sh` prints one).
import { pgliteSpec, postgresSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeStoreContract } from "./store-contract.js";
import { describeTenantContract } from "./tenant-contract.js";
import { describeFairnessContract } from "./fairness-contract.js";
import { describeRetentionContract } from "./retention-contract.js";

describeStoreContract(pgliteSpec());
describeTenantContract(pgliteSpec());
describeFairnessContract(pgliteSpec());
describeRetentionContract(pgliteSpec());
if (TEST_DATABASE_URL) {
  describeStoreContract(postgresSpec(TEST_DATABASE_URL));
  describeTenantContract(postgresSpec(TEST_DATABASE_URL));
  describeFairnessContract(postgresSpec(TEST_DATABASE_URL));
  describeRetentionContract(postgresSpec(TEST_DATABASE_URL));
}
