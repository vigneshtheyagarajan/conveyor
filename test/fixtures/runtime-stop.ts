// Child process for test/integration/runtime-stop.test.ts. Starts what `conveyor serve` runs
// (on SQLite at argv[2], or on PostgreSQL if CONVEYOR_DATABASE_URL is set), sends requests, and
// stops while they are still in flight. Prints one JSON line, and must then exit by itself:
// any handle left open (a pool connection, a timer, a socket) would keep it alive.
import { request } from "node:http";
import { createRuntime } from "../../src/runtime.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

const runtime = await createRuntime({ dbPath: process.argv[2]!, port: 0, logLevel: "silent", reaperIntervalMs: 50, schedulerIntervalMs: 20 });
await runtime.start();
const { createToken } = await import("../../src/api/auth.js");
const { secret } = await createToken(runtime.conveyor.store, "stop-test", ["jobs:write"]);
const addr = await new Promise<string>((resolve) => {
  const a = (runtime.api as unknown as { server: import("node:http").Server }).server.address() as import("node:net").AddressInfo;
  resolve(`http://127.0.0.1:${a.port}`);
});
// Some work for the timers to do while we stop: a schedule and delayed jobs.
await runtime.scheduler.create({ name: "tick", queue: "q", jobName: "x", cron: "* * * * *" });
for (let i = 0; i < 20; i++) await runtime.conveyor.enqueue({ queue: "q", name: "x", delayMs: 1 });

// node:http without an agent: no client-side connection pool that would outlive the requests
// and show up among the handles below (fetch keeps one).
function post(path: string, body: unknown): Promise<{ status: number; id: string | null }> {
  return new Promise((resolve) => {
    const req = request(`${addr}${path}`, { method: "POST", agent: false, headers: { "content-type": "application/json", authorization: `Bearer ${secret}` } }, (res) => {
      let data = "";
      res.on("data", (c) => (data += c));
      res.on("end", () => resolve({ status: res.statusCode ?? 0, id: res.statusCode === 201 ? (JSON.parse(data) as { id: string }).id : null }));
      res.on("error", () => resolve({ status: 0, id: null }));
    });
    req.on("error", () => resolve({ status: 0, id: null }));
    req.end(JSON.stringify(body));
  });
}
// Stop once 10 requests have reached the server: those are being handled (writing to the
// database) when stop() begins; later ones may be refused.
const server = (runtime.api as unknown as { server: import("node:http").Server }).server;
let received = 0;
const tenArrived = new Promise<void>((resolve) => server.on("request", () => ++received === 10 && resolve()));
const requests = Array.from({ length: 40 }, (_, i) => post("/v1/jobs", { queue: "http", name: `r${i}` }));
await tenArrived;
const stopping = runtime.stop();
const answered = await Promise.all(requests);
await stopping;
const created = answered.filter((a) => a.status === 201).map((a) => a.id!);

// Every job the API said it created must be stored: reopen the database and look.
const { createStore } = await import("../../src/storage/create-store.js");
const { loadConfig } = await import("../../src/core/config.js");
const { store } = await createStore(loadConfig(process.env, { dbPath: process.argv[2]! }));
const stored = (await store.forTenant(DEFAULT_TENANT).listJobs({ queue: "http", limit: 500 })).items.map((j) => j.id);
await store.close();

// Sockets closed just now finish closing on the next turns of the event loop.
await new Promise((r) => setTimeout(r, 100));
const left = process.getActiveResourcesInfo().filter((r) => !["TTYWrap", "PipeWrap"].includes(r));
process.stdout.write(JSON.stringify({ receivedBeforeStop: 10, created: created.length, refused: answered.length - created.length, lost: created.filter((id) => !stored.includes(id)), left }) + "\n");
