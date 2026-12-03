// Several `serve` processes against one PostgreSQL schema, killed with SIGKILL one at a time, with
// a webhook receiver and an event-stream (SSE) client following along. Opt-in; not part of
// `npm test`.
//
//   CONVEYOR_DATABASE_URL=postgres://... npx tsx stress/kill-serves.ts [--rounds 50] [--serves 3]
//       [--jobs-per-round 8] [--seed n] [--keep]
//
// Uses the compiled CLI: run `npm run build` first (dist/cli/index.js).
//
// What runs:
// - `--serves` serve processes on free ports, and one `conveyor worker` (never killed) that runs
//   the jobs (test/fixtures/cli-handlers.mjs).
// - A webhook for every deliverable event, pointing at a receiver in this process. The receiver
//   answers after 0-400 ms, so a kill often lands while a request is out; it dedupes on the
//   conveyor-event-id header, as receivers are told to.
// - An SSE client on GET /v1/events (from position 0), reconnecting to another live serve with
//   Last-Event-Id whenever its serve dies.
// - Each round: enqueue jobs (this process writes them directly, like the CLI does), wait 0.3-1.5 s,
//   SIGKILL a random serve, start a new one in its place.
//
// At the end (after every delivery has succeeded and the metrics are folded) it checks, and exits
// 1 if any check fails:
// - every deliverable event is delivered at least once, nothing else is, and after deduping by
//   event id each event was handled once (raw repeats are reported: they are the at-least-once
//   re-sends after a kill);
// - positions in the log are 1..N with no gap and no event without one;
// - the SSE client saw exactly positions 1..N, in order, across every reconnect;
// - the folded metrics equal the events in the log (enqueued, completed) and the deliveries;
// - "overlap": rounds in which the kill cut a request off mid-delivery (the receiver saw the
//   connection drop before it answered).
import { spawn, type ChildProcess } from "node:child_process";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import pg from "pg";
import { createToken } from "../src/api/auth.js";
import { Conveyor } from "../src/core/conveyor.js";
import { connectPostgresStore } from "../src/storage/postgres/postgres-store.js";

const { values } = parseArgs({
  options: {
    rounds: { type: "string", default: "50" },
    serves: { type: "string", default: "3" },
    "jobs-per-round": { type: "string", default: "8" },
    seed: { type: "string" },
    keep: { type: "boolean", default: false },
  },
});
const URL_ = process.env.CONVEYOR_DATABASE_URL;
if (!URL_) throw new Error("set CONVEYOR_DATABASE_URL");
const ROUNDS = Number(values.rounds);
const SERVES = Number(values.serves);
const JOBS = Number(values["jobs-per-round"]);
let seed = Number(values.seed ?? Date.now() % 100_000);
const seedUsed = seed;
const random = () => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
const BIN = fileURLToPath(new URL("../dist/cli/index.js", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../test/fixtures/cli-handlers.mjs", import.meta.url));
const SCHEMA = `kill_${Date.now()}`;
const DELIVERABLE = ["job.enqueued", "job.completed", "job.failed", "job.retrying", "job.dead", "job.cancelled", "flow.completed", "flow.failed"];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (...a: unknown[]) => console.log(new Date().toISOString().slice(11, 23), ...a);

const env: NodeJS.ProcessEnv = {
  ...process.env,
  CONVEYOR_DATABASE_URL: URL_,
  CONVEYOR_DATABASE_SCHEMA: SCHEMA,
  CONVEYOR_LOG_LEVEL: "warn",
  CONVEYOR_EVENT_POLL_MS: "50",
  CONVEYOR_WEBHOOK_TIMEOUT_MS: "1000", // lease 3 s: a killed serve's delivery is taken over soon
  CONVEYOR_WEBHOOK_RETRY_BASE_MS: "100",
  CONVEYOR_STREAM_HEARTBEAT_MS: "1000",
  CONVEYOR_WEBHOOK_ALLOW_PRIVATE: "true", // the receiver is on 127.0.0.1
};
delete env.CONVEYOR_DB;
delete env.CONVEYOR_PORT;

// ---------------------------------------------------------------------------------------------
// The receiver

const received: { eventId: string; deliveryId: string; position: number; event: string }[] = [];
const handled = new Set<string>();
let inFlight = 0;
let cutOff = 0; // requests whose connection dropped before they were answered
const receiver = createServer((req: IncomingMessage, res: ServerResponse) => {
  let body = "";
  let answered = false;
  inFlight++;
  req.on("data", (c) => (body += c));
  res.on("close", () => {
    inFlight--;
    if (!answered) cutOff++;
  });
  req.on("end", () => {
    setTimeout(() => {
      if (res.destroyed) return;
      const b = JSON.parse(body) as { id: string; event: string; position: number };
      const eventId = String(req.headers["conveyor-event-id"]);
      received.push({ eventId, deliveryId: String(req.headers["conveyor-delivery"]), position: b.position, event: b.event });
      handled.add(eventId); // dedupe: a repeat is acknowledged and ignored
      answered = true;
      res.writeHead(200).end();
    }, Math.floor(random() * 400));
  });
});
await new Promise<void>((r) => receiver.listen(0, "127.0.0.1", r));
const receiverUrl = `http://127.0.0.1:${(receiver.address() as { port: number }).port}/hook`;

// ---------------------------------------------------------------------------------------------
// Serves

interface Serve {
  child: ChildProcess;
  url: string;
  exited: Promise<void>;
}
const serves: (Serve | undefined)[] = [];
const children: ChildProcess[] = [];

function startProcess(args: string[]): { child: ChildProcess; line: (msg: string) => Promise<Record<string, unknown>> } {
  const child = spawn(process.execPath, [BIN, ...args], { env: { ...env, CONVEYOR_LOG_LEVEL: "info" }, stdio: ["ignore", "ignore", "pipe"] });
  children.push(child);
  let stderr = "";
  child.stderr!.on("data", (c) => (stderr += c));
  return {
    child,
    async line(msg) {
      const deadline = Date.now() + 30_000;
      for (;;) {
        for (const l of stderr.split("\n")) {
          if (!l.startsWith("{")) continue;
          const rec = JSON.parse(l) as Record<string, unknown>;
          if (rec.msg === msg) return rec;
        }
        if (Date.now() > deadline || child.exitCode !== null) throw new Error(`no "${msg}":\n${stderr}`);
        await sleep(20);
      }
    },
  };
}

async function startServe(i: number): Promise<void> {
  const p = startProcess(["serve", "--port", "0"]);
  const { url } = (await p.line("conveyor listening")) as { url: string };
  serves[i] = { child: p.child, url, exited: new Promise((r) => p.child.on("exit", () => r())) };
}
const live = () => serves.filter((s): s is Serve => s !== undefined && s.child.exitCode === null && s.child.signalCode === null);

// ---------------------------------------------------------------------------------------------
// The SSE client

// The default tenant's token (the API refuses every request without one), made before the serves start.
let bearer = "";
const auth = () => ({ authorization: `Bearer ${bearer}` });
const streamed: number[] = [];
let reconnects = 0;
let streamDone = false;
async function follow(): Promise<void> {
  let last = 0;
  while (!streamDone) {
    const s = live()[Math.floor(random() * live().length)];
    if (!s) {
      await sleep(50);
      continue;
    }
    try {
      const res = await fetch(`${s.url}/v1/events`, { headers: { ...auth(), "last-event-id": String(last) } });
      if (res.status !== 200 || !res.body) {
        await sleep(100);
        continue;
      }
      let buf = "";
      const decoder = new TextDecoder();
      for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
        buf += decoder.decode(chunk, { stream: true });
        let i: number;
        while ((i = buf.indexOf("\n\n")) >= 0) {
          const block = buf.slice(0, i);
          buf = buf.slice(i + 2);
          const id = /^id: (\d+)$/m.exec(block)?.[1];
          const isEvent = /^event: /m.test(block) && !/^event: reset$/m.test(block);
          if (/^event: reset$/m.test(block)) throw new Error(`the stream reset (retention?): ${block}`);
          if (id !== undefined && isEvent) {
            streamed.push(Number(id));
            last = Number(id);
          }
          // A heartbeat's id is the position looked at; it is only a later resume point.
          else if (id !== undefined) last = Math.max(last, Number(id));
        }
        if (streamDone) break;
      }
    } catch (err) {
      if ((err as Error).message.startsWith("the stream reset")) throw err;
    }
    if (!streamDone) reconnects++;
  }
}

// ---------------------------------------------------------------------------------------------
// Run

const results: { name: string; ok: boolean; detail: string }[] = [];
const check = (name: string, ok: boolean, detail: string) => results.push({ name, ok, detail });
const admin = new pg.Client(URL_);
await admin.connect();
const q = async <T = Record<string, unknown>>(sql: string) => (await admin.query(sql)).rows as T[];
let exitCode = 0;
try {
  // Migrate once, then the serves and the worker.
  const store = await connectPostgresStore(URL_, { schema: SCHEMA, poolSize: 4 });
  const conveyor = new Conveyor({ store });
  await conveyor.init();
  bearer = (await createToken(conveyor.store, "kill-serves", ["jobs:read", "jobs:write", "admin", "metrics"])).secret;
  for (let i = 0; i < SERVES; i++) await startServe(i);
  const worker = startProcess(["worker", "--handlers", HANDLERS, "--queues", "a,b", "--concurrency", "4"]);
  await worker.line("worker started");
  const hookRes = await fetch(`${live()[0]!.url}/v1/webhooks`, {
    method: "POST",
    headers: { ...auth(), "content-type": "application/json" },
    body: JSON.stringify({ url: receiverUrl, events: ["*"], secret: "whsec_kill_serves_secret_0123456789abcdef" }),
  });
  if (hookRes.status !== 201) throw new Error(`webhook: ${hookRes.status} ${await hookRes.text()}`);
  const following = follow();
  log(`seed ${seedUsed}, schema ${SCHEMA}, ${SERVES} serves, ${ROUNDS} rounds`);

  const overlap: number[] = [];
  let jobs = 0;
  for (let round = 1; round <= ROUNDS; round++) {
    for (let j = 0; j < JOBS; j++) {
      await conveyor.enqueue({ queue: random() < 0.5 ? "a" : "b", name: "echo", payload: { round, j } });
      jobs++;
    }
    await sleep(300 + Math.floor(random() * 1200));
    const i = Math.floor(random() * SERVES);
    const victim = serves[i]!;
    const before = cutOff;
    const inFlightAtKill = inFlight;
    victim.child.kill("SIGKILL");
    await victim.exited;
    await sleep(50); // the receiver sees the dropped connections
    if (cutOff > before) overlap.push(round);
    log(`round ${round}: killed serve ${i} (${inFlightAtKill} requests in flight, ${cutOff - before} cut off)`);
    await startServe(i);
  }

  // Drain: every job finished, every event sequenced, every delivery settled, and both consumers
  // (the webhook's fan-out, the metrics folder) at the end of the log.
  const deadline = Date.now() + 120_000;
  for (;;) {
    const [st] = (await q<{ pending: string; unsequenced: string; unfinished: string; behind: string }>(
      `SELECT (SELECT count(*) FROM ${SCHEMA}.webhook_deliveries WHERE status = 'pending') AS pending,
              (SELECT count(*) FROM ${SCHEMA}.events WHERE position IS NULL) AS unsequenced,
              (SELECT count(*) FROM ${SCHEMA}.jobs WHERE state <> 'completed') AS unfinished,
              (SELECT count(*) FROM ${SCHEMA}.event_consumers c WHERE c.position < (SELECT COALESCE(max(position), 0) FROM ${SCHEMA}.events)) AS behind`,
    )) as [{ pending: string; unsequenced: string; unfinished: string; behind: string }];
    if (Number(st.pending) + Number(st.unsequenced) + Number(st.unfinished) + Number(st.behind) === 0) break;
    if (Date.now() > deadline) throw new Error(`not drained after 120 s: ${JSON.stringify(st)}`);
    await sleep(250);
  }
  await sleep(1500); // the stream catches up
  const metricsText = await (await fetch(`${live()[0]!.url}/metrics`, { headers: auth() })).text();
  streamDone = true;
  for (const s of live()) s.child.kill("SIGTERM");
  await Promise.race([following, sleep(3000)]);

  // Positions: 1..N, none missing.
  const events = await q<{ position: string; uid: string; type: string }>(`SELECT position, uid, type FROM ${SCHEMA}.events ORDER BY position`);
  const positions = events.map((e) => Number(e.position));
  const gapFree = positions.every((p, i) => p === i + 1);
  check("log positions are 1..N, gap-free", gapFree && events.length > 0, `${events.length} events, last position ${positions.at(-1)}`);

  // Deliveries.
  const expected = new Set(events.filter((e) => DELIVERABLE.includes(e.type)).map((e) => e.uid));
  // The webhook was created after the first serves started and before any job: every deliverable
  // event in the log is one it should get.
  const missing = [...expected].filter((id) => !handled.has(id));
  const unexpected = [...handled].filter((id) => !expected.has(id));
  const repeats = received.length - handled.size;
  check("every deliverable event delivered at least once", missing.length === 0, `${expected.size} expected, ${missing.length} missing`);
  check("nothing delivered that isn't one", unexpected.length === 0, `${unexpected.length} unexpected`);
  check(
    "after deduping on the event id, each event handled exactly once",
    handled.size === expected.size && missing.length === 0,
    `${received.length} requests answered, ${handled.size} distinct events, ${repeats} repeats (re-sends after a kill)`,
  );
  const [dupDeliveries] = (await q<{ n: string }>(
    `SELECT count(*) AS n FROM (SELECT event_uid FROM ${SCHEMA}.webhook_deliveries GROUP BY event_uid HAVING count(*) > 1) d`,
  )) as [{ n: string }];
  check("one delivery row per event (fan-out never duplicated)", Number(dupDeliveries.n) === 0, `${dupDeliveries.n} events with more than one delivery`);

  // The stream.
  const streamGapFree = streamed.length === positions.length && streamed.every((p, i) => p === i + 1);
  check(
    "SSE client saw positions 1..N exactly once, in order, across reconnects",
    streamGapFree,
    `${streamed.length} received, ${reconnects} reconnects, first gap/duplicate at index ${streamed.findIndex((p, i) => p !== i + 1)}`,
  );

  // Metrics (scraped once drained).
  const total = (name: string) =>
    metricsText
      .split("\n")
      .filter((l) => l.startsWith(`${name}{`) || l.startsWith(`${name} `))
      .reduce((n, l) => n + Number(l.split(" ").at(-1)), 0);
  const count = (type: string) => events.filter((e) => e.type === type).length;
  const [succeeded] = (await q<{ n: string }>(`SELECT count(*) AS n FROM ${SCHEMA}.webhook_deliveries WHERE status = 'succeeded'`)) as [{ n: string }];
  const pairs: [string, number, number][] = [
    ["conveyor_jobs_enqueued_total", total("conveyor_jobs_enqueued_total"), count("job.enqueued")],
    ["conveyor_jobs_completed_total", total("conveyor_jobs_completed_total"), count("job.completed")],
    ["conveyor_job_wait_seconds_count", total("conveyor_job_wait_seconds_count"), count("job.claimed")],
    ["conveyor_webhook_delivery_seconds_count", total("conveyor_webhook_delivery_seconds_count"), Number(succeeded.n)],
  ];
  for (const [name, got, want] of pairs) check(`metric ${name} equals the log`, got === want, `${got} (log: ${want})`);
  check("jobs enqueued", count("job.enqueued") === jobs, `${jobs} enqueued, ${count("job.enqueued")} job.enqueued events`);

  check("overlap: kills that cut a delivery off mid-request", overlap.length > 0, `${overlap.length} of ${ROUNDS} rounds (${cutOff} requests cut off): ${overlap.join(", ")}`);
  await store.close();
} catch (err) {
  console.error(err);
  exitCode = 1;
} finally {
  streamDone = true;
  for (const c of children) if (c.exitCode === null && c.signalCode === null) c.kill("SIGKILL");
  receiver.closeAllConnections?.();
  receiver.close();
  if (!values.keep) await admin.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`).catch(() => undefined);
  await admin.end();
}
for (const r of results) console.log(`${r.ok ? "PASS" : "FAIL"}  ${r.name}: ${r.detail}`);
if (results.some((r) => !r.ok)) exitCode = 1;
console.log(exitCode === 0 ? "ALL CHECKS PASSED" : "SOME CHECKS FAILED");
process.exit(exitCode);
