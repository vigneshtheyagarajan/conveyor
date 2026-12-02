// Child process for test/integration/optional-pg.test.ts: Conveyor without the "pg" package.
// Prints one JSON line: what worked with SQLite, how many times "pg" was looked for by then, and
// what opening a PostgreSQL store said.
import { register } from "node:module";
import { MessageChannel } from "node:worker_threads";

const { port1, port2 } = new MessageChannel();
const lookups: string[] = [];
port1.on("message", (specifier: string) => lookups.push(specifier));
port1.unref();
register("./no-pg-hooks.mjs", import.meta.url, { data: { port: port2 }, transferList: [port2] });

const lib = await import("../../src/index.js");
const conveyor = new lib.Conveyor({ store: new lib.SqliteStore() });
await conveyor.init();
const job = await conveyor.enqueue({ queue: "q", name: "x" });
const lease = await new lib.Broker(conveyor).claim(["q"], "w");
const sqliteWorked = lease?.job.id === job.id;
await new Promise((r) => setTimeout(r, 50)); // let lookup messages arrive
const lookupsBeforePostgres = lookups.length;

const { connectPostgresStore } = await import("../../src/storage/postgres/postgres-store.js");
let postgresError: string | null = null;
try {
  await connectPostgresStore("postgres://localhost:1/none");
} catch (err) {
  postgresError = (err as Error).message;
}
// And the way a user meets it: the CLI, with CONVEYOR_DATABASE_URL set.
const { main } = await import("../../src/cli/index.js");
let cliStderr = "";
const write = process.stderr.write.bind(process.stderr);
process.stderr.write = ((chunk: string) => ((cliStderr += chunk), true)) as typeof process.stderr.write;
process.env.CONVEYOR_DATABASE_URL = "postgres://localhost:1/none";
const cliCode = await main(["jobs"]);
process.stderr.write = write;
await new Promise((r) => setTimeout(r, 50));
process.stdout.write(JSON.stringify({ sqliteWorked, lookupsBeforePostgres, lookups, postgresError, cliCode, cliStderr }) + "\n");
