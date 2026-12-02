// Enqueue-to-start latency across two processes on PostgreSQL, with and without LISTEN/NOTIFY.
//
//   CONVEYOR_DATABASE_URL=postgres://... npx tsx bench/wakeup-latency.ts [--samples 20]
//
// A real `conveyor worker` process (default polling: 250 ms, backing off to 5 s while idle) runs
// one queue; this process enqueues one job at a time, after a random idle gap of 0.5-6 s (long
// enough for the worker's polling to back off, as it does in real use), and measures from the
// enqueue's commit to the handler starting. Both sides are on this host, so they share a clock.
import { spawn } from "node:child_process";
import { existsSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { Conveyor } from "../src/core/conveyor.js";
import { connectPostgresStore } from "../src/storage/postgres/postgres-store.js";

const { values } = parseArgs({ options: { samples: { type: "string", default: "20" } } });
const SAMPLES = Number(values.samples);
const DB_URL = process.env.CONVEYOR_DATABASE_URL;
if (!DB_URL) throw new Error("set CONVEYOR_DATABASE_URL");
const CLI = fileURLToPath(new URL("../src/cli/index.ts", import.meta.url));
const HANDLERS = fileURLToPath(new URL("./latency-handlers.mjs", import.meta.url));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function measure(listen: boolean): Promise<number[]> {
  const schema = `latency_${process.pid}_${listen ? "listen" : "poll"}`;
  const log = join(tmpdir(), `${schema}.jsonl`);
  rmSync(log, { force: true });
  const store = await connectPostgresStore(DB_URL!, { schema, poolSize: 2 });
  await store.db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  const conveyor = new Conveyor({ store });
  await conveyor.init();
  const worker = spawn(process.execPath, ["--import", "tsx", CLI, "worker", "--handlers", HANDLERS, "--queues", "lat"], {
    env: { ...process.env, CONVEYOR_DATABASE_SCHEMA: schema, CONVEYOR_DATABASE_LISTEN: String(listen), CONVEYOR_LATENCY_LOG: log, CONVEYOR_LOG_LEVEL: "info" },
    stdio: ["ignore", "ignore", "pipe"],
  });
  let stderr = "";
  worker.stderr!.on("data", (c) => (stderr += c));
  while (!stderr.includes('"worker started"')) await sleep(20);
  if (listen) while (!stderr.includes("LISTEN")) await sleep(20);
  const latencies: number[] = [];
  for (let i = 0; i < SAMPLES; i++) {
    await sleep(500 + Math.random() * 5500);
    const job = await conveyor.enqueue({ queue: "lat", name: "ping" });
    const committedAt = Date.now();
    for (;;) {
      const line = existsSync(log) ? readFileSync(log, "utf8").split("\n").find((l) => l.includes(job.id)) : undefined;
      if (line) {
        latencies.push((JSON.parse(line) as { startedAt: number }).startedAt - committedAt);
        break;
      }
      await sleep(2);
    }
  }
  worker.kill("SIGTERM");
  await new Promise((r) => worker.on("exit", r));
  await store.db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  await store.close();
  rmSync(log, { force: true });
  return latencies;
}

function summary(ms: number[]) {
  const s = [...ms].sort((a, b) => a - b);
  const at = (q: number) => s[Math.min(s.length - 1, Math.floor(q * s.length))]!;
  return { samples: s.length, p50: at(0.5), p90: at(0.9), max: s.at(-1)!, mean: Math.round(s.reduce((a, b) => a + b, 0) / s.length) };
}

const withListen = await measure(true);
const withoutListen = await measure(false);
console.log("enqueue-to-start latency, ms (worker in another process, idle gaps of 0.5-6 s)");
console.table({ "with LISTEN/NOTIFY": summary(withListen), "polling only (CONVEYOR_DATABASE_LISTEN=false)": summary(withoutListen) });
console.log(JSON.stringify({ withListen, withoutListen }));
