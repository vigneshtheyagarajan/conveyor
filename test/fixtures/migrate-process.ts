// Child process for test/integration/migrate-cli.test.ts: `conveyor migrate` released at the
// same moment as others (see test/process-harness.ts).
//
//   migrate-process.ts <env as JSON>
import { main } from "../../src/cli/index.js";
import { readyThenGo } from "../process-harness.js";

Object.assign(process.env, JSON.parse(process.argv[2]!));
await readyThenGo();
process.exitCode = await main(["migrate", "--json"]);
