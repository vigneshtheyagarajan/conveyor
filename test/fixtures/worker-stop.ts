// Child process for test/integration/runtime-stop.test.ts: a worker on PostgreSQL, listening
// for wake-ups, runs jobs, then stops. Prints one JSON line and must exit by itself: the
// listener connection, its reconnect timer or a pool connection left open would keep it alive.
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { connectPostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";

const store = await connectPostgresStore(process.env.CONVEYOR_DATABASE_URL!, { schema: process.env.CONVEYOR_DATABASE_SCHEMA! });
const conveyor = new Conveyor({ store });
await conveyor.init();
const handlers = new HandlerRegistry();
let done = 0;
handlers.register("x", async () => void done++);
const worker = new Worker(new Broker(conveyor), { queues: ["q"], handlers, concurrency: 2, pollMs: 60_000, maxPollMs: 60_000 });
worker.start();
await new Promise((r) => setTimeout(r, 300)); // listening, loops idle
for (let i = 0; i < 5; i++) await conveyor.enqueue({ queue: "q", name: "x" });
const deadline = Date.now() + 10_000;
while (done < 5 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
await worker.stop();
await store.close();
await new Promise((r) => setTimeout(r, 100)); // sockets closed just now finish closing
const left = process.getActiveResourcesInfo().filter((r) => !["TTYWrap", "PipeWrap"].includes(r));
process.stdout.write(JSON.stringify({ done, left }) + "\n");
