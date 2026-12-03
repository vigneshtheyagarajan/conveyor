// Event log retention under a steady load: does the log stay bounded? Opt-in; not part of
// `npm test`.
//
//   npx tsx stress/soak-retention.ts [--minutes 4] [--rate 40] [--retention-ms 15000]
//   CONVEYOR_DATABASE_URL=postgres://... npx tsx stress/soak-retention.ts ...
//
// Uses the compiled CLI (`npm run build` first). Runs one `serve` (webhook delivery to a receiver
// in this process, the metrics folder: both are event consumers) and two `conveyor worker`
// processes, with CONVEYOR_EVENT_RETENTION_MS set low, and enqueues `--rate` jobs a second for
// `--minutes`. Every 10 s it prints the event log's rows, its last position, and each consumer's
// backlog. Retention runs every minute in each process (Maintenance), deleting processed events
// older than the window, so the rows should level off near (window + a minute) x the event rate,
// not grow with the run. At the end: no job lost or left unfinished, no handler run twice, every
// event delivered to the webhook, and the rows left against that bound.
import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { Conveyor } from "../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../src/core/tenant.js";
import { connectPostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { Store } from "../src/storage/store.js";

const { values } = parseArgs({
  options: {
    minutes: { type: "string", default: "4" },
    rate: { type: "string", default: "40" },
    "retention-ms": { type: "string", default: "15000" },
  },
});
const MINUTES = Number(values.minutes);
const RATE = Number(values.rate);
const RETENTION = Number(values["retention-ms"]);
const URL_ = process.env.CONVEYOR_DATABASE_URL;
const BIN = fileURLToPath(new URL("../dist/cli/index.js", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../test/fixtures/cli-handlers.mjs", import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "conveyor-soak-"));
const SCHEMA = `soak_${Date.now()}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (...a: unknown[]) => console.log(new Date().toISOString().slice(11, 19), ...a);

const env: NodeJS.ProcessEnv = { ...process.env, CONVEYOR_LOG_LEVEL: "info", CONVEYOR_EVENT_RETENTION_MS: String(RETENTION), CONVEYOR_EVENT_POLL_MS: "100" };
delete env.CONVEYOR_PORT;
const dbArgs = URL_ ? [] : ["--db", join(dir, "soak.db")];
if (URL_) env.CONVEYOR_DATABASE_SCHEMA = SCHEMA;
else delete env.CONVEYOR_DATABASE_URL;

const store: Store = URL_ ? await connectPostgresStore(URL_, { schema: SCHEMA, poolSize: 4 }) : new SqliteStore(join(dir, "soak.db"));
const conveyor = new Conveyor({ store });
await conveyor.init();

const handled = new Set<string>();
let requests = 0;
const receiver = createServer((req, res) => {
  req.resume();
  req.on("end", () => {
    requests++;
    handled.add(String(req.headers["conveyor-event-id"]));
    res.writeHead(200).end();
  });
});
await new Promise<void>((r) => receiver.listen(0, "127.0.0.1", r));

const children: ChildProcess[] = [];
function start(args: string[]) {
  const child = spawn(process.execPath, [BIN, ...args, ...dbArgs], { env, stdio: ["ignore", "ignore", "pipe"] });
  children.push(child);
  let stderr = "";
  child.stderr!.on("data", (c) => (stderr += c));
  return {
    child,
    stderr: () => stderr,
    async line(msg: string) {
      for (const deadline = Date.now() + 30_000; Date.now() < deadline; await sleep(20)) {
        for (const l of stderr.split("\n")) if (l.startsWith("{") && (JSON.parse(l) as { msg: string }).msg === msg) return JSON.parse(l) as Record<string, unknown>;
      }
      throw new Error(`no "${msg}":\n${stderr}`);
    },
  };
}

let ok = true;
try {
  const serve = start(["serve", "--port", "0"]);
  const { url } = (await serve.line("conveyor listening")) as { url: string };
  const hook = await fetch(`${url}/v1/webhooks`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ url: `http://127.0.0.1:${(receiver.address() as { port: number }).port}/`, events: ["job.completed"] }),
  });
  if (hook.status !== 201) throw new Error(`webhook: ${hook.status}`);
  const workers = [start(["worker", "--handlers", HANDLERS, "--queues", "soak", "--concurrency", "4"]), start(["worker", "--handlers", HANDLERS, "--queues", "soak", "--concurrency", "4"])];
  for (const w of workers) await w.line("worker started");
  log(`${URL_ ? "PostgreSQL" : "SQLite"}: ${RATE} jobs/s for ${MINUTES} min, event retention ${RETENTION} ms (pruned every 60 s)`);

  const end = Date.now() + MINUTES * 60_000;
  let enqueued = 0;
  let nextReport = Date.now();
  const samples: number[] = [];
  while (Date.now() < end) {
    const t = Date.now();
    for (let i = 0; i < RATE / 10; i++) await conveyor.enqueue({ queue: "soak", name: "echo", payload: { i: enqueued++ } });
    if (Date.now() >= nextReport) {
      const s = await store.eventLogStats();
      samples.push(s.rows);
      log(`rows ${s.rows}, last position ${s.lastPosition}, oldest ${s.oldestPosition}, backlog ${s.consumers.map((c) => `${c.name}=${c.backlog}`).join(" ")}`);
      nextReport += 10_000;
    }
    await sleep(Math.max(0, 100 - (Date.now() - t)));
  }
  // Drain.
  for (const deadline = Date.now() + 60_000; ; await sleep(250)) {
    const counts = await store.forTenant(DEFAULT_TENANT).countJobs("soak");
    if (counts.completed === enqueued) break;
    if (Date.now() > deadline) throw new Error(`not drained: ${JSON.stringify(counts)}`);
  }
  await sleep(2000);
  const s = await store.eventLogStats();
  const metrics = await (await fetch(`${url}/metrics`)).text();
  for (const c of [serve, ...workers]) c.child.kill("SIGTERM");
  await sleep(1500);
  const runs = workers.flatMap((w) => w.stderr().split("\n")).filter((l) => l.includes('"msg":"job completed"')).map((l) => (JSON.parse(l) as { jobId: string }).jobId);
  const completed = (await store.forTenant(DEFAULT_TENANT).countJobs("soak")).completed;
  const bound = ((RETENTION + 60_000 + 10_000) / 1000) * RATE * 3; // three events a job
  const folded = Number(/conveyor_jobs_completed_total\{queue="soak"\} (\d+)/.exec(metrics)?.[1] ?? -1);
  const results: [string, boolean, string][] = [
    ["no job lost or unfinished", completed === enqueued, `${enqueued} enqueued, ${completed} completed`],
    ["no handler run twice", new Set(runs).size === runs.length && runs.length === enqueued, `${runs.length} runs, ${new Set(runs).size} distinct`],
    ["every job.completed delivered (deduped by event id)", handled.size === enqueued, `${handled.size} events, ${requests} requests`],
    ["folded metrics count every completion once", folded === enqueued, `conveyor_jobs_completed_total ${folded}`],
    ["event log bounded by retention", s.rows <= bound && Math.max(...samples) <= bound, `${s.rows} rows at the end, at most ${Math.max(...samples)} during the run, bound ${Math.round(bound)}; ${s.lastPosition} events written in all`],
  ];
  for (const [name, pass, detail] of results) {
    console.log(`${pass ? "PASS" : "FAIL"}  ${name}: ${detail}`);
    ok &&= pass;
  }
} catch (err) {
  console.error(err);
  ok = false;
} finally {
  for (const c of children) if (c.exitCode === null && c.signalCode === null) c.kill("SIGKILL");
  receiver.close();
  if (URL_) await (store as unknown as { db: { exec(sql: string): Promise<void> } }).db.exec(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`).catch(() => undefined);
  await store.close();
  rmSync(dir, { recursive: true, force: true });
}
console.log(ok ? "ALL CHECKS PASSED" : "SOME CHECKS FAILED");
process.exit(ok ? 0 : 1);
