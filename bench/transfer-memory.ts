// Peak memory and time of `conveyor export` and `conveyor import` as the database grows.
//
//   CONVEYOR_DATABASE_URL=postgres://... npx tsx bench/transfer-memory.ts [--jobs 10000,100000]
//
// For each size: a SQLite database with that many jobs (mixed states, a ~300-byte payload each,
// two history events each, every tenth job blocked on the one before it, in a few queues), then
// the real CLI exports it to a file and imports it into a new PostgreSQL schema. Each process
// reports its own peak resident memory (bench/report-maxrss.mjs).
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { connectPg } from "../src/storage/postgres/pg-db.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";

const { values } = parseArgs({ options: { jobs: { type: "string", default: "10000,100000" } } });
const DB_URL = process.env.CONVEYOR_DATABASE_URL;
if (!DB_URL) throw new Error("set CONVEYOR_DATABASE_URL");
const CLI = fileURLToPath(new URL("../src/cli/index.ts", import.meta.url));
const RSS = fileURLToPath(new URL("./report-maxrss.mjs", import.meta.url));

async function makeSource(file: string, jobs: number): Promise<number> {
  const store = new SqliteStore(file);
  await store.migrate();
  await store.close();
  const db = new DatabaseSync(file);
  const payload = JSON.stringify({ to: "someone@example.test", subject: "x".repeat(200), items: [1, 2, 3], meta: { a: true, b: null } });
  const insJob = db.prepare(
    `INSERT INTO jobs (id, queue, name, payload, state, priority, attempts, max_attempts, run_at, created_at, updated_at, finished_at, result)
     VALUES (?, ?, 'work', ?, ?, 0, ?, 3, ?, ?, ?, ?, ?)`,
  );
  const insEvent = db.prepare("INSERT INTO job_events (job_id, type, data, at) VALUES (?, ?, ?, ?)");
  const insDep = db.prepare("INSERT INTO job_dependencies (child_id, parent_id, on_failure) VALUES (?, ?, 'fail')");
  const states = ["waiting", "completed", "completed", "delayed", "dead", "cancelled"];
  db.exec("BEGIN");
  const t0 = Date.UTC(2026, 0, 1);
  for (let i = 0; i < jobs; i++) {
    const id = `job-${String(i).padStart(9, "0")}`;
    const blocked = i % 10 === 9;
    const state = blocked ? "blocked" : states[i % states.length]!;
    const finished = ["completed", "dead", "cancelled"].includes(state);
    insJob.run(id, `q${i % 5}`, payload, state, finished ? 1 : 0, t0 + i, t0 + i, t0 + i, finished ? t0 + i + 5 : null, state === "completed" ? '{"ok":true}' : null);
    insEvent.run(id, "enqueued", `{"state":"${state}"}`, t0 + i);
    insEvent.run(id, finished ? state : "note", null, t0 + i + 5);
    if (blocked) insDep.run(id, `job-${String(i - 1).padStart(9, "0")}`);
  }
  db.exec("COMMIT");
  const rows = ["jobs", "job_events", "job_dependencies"].reduce((n, t) => n + Number((db.prepare(`SELECT count(*) AS n FROM ${t}`).get() as { n: number }).n), 0);
  db.close();
  return rows;
}

function cli(args: string[], env: NodeJS.ProcessEnv): Promise<{ ms: number; maxRssMb: number; code: number; stdout: string; stderr: string }> {
  const start = Date.now();
  return new Promise((resolve) =>
    execFile(process.execPath, ["--import", RSS, "--import", "tsx", CLI, ...args], { env: { ...process.env, ...env }, maxBuffer: 64 << 20 }, (err, stdout, stderr) =>
      resolve({ ms: Date.now() - start, maxRssMb: Number(/maxrss_mb=([\d.]+)/.exec(stderr)?.[1] ?? NaN), code: err ? 1 : 0, stdout, stderr }),
    ),
  );
}

const results = [];
for (const jobs of values.jobs!.split(",").map(Number)) {
  const dir = mkdtempSync(join(tmpdir(), "transfer-bench-"));
  const source = join(dir, "old.db");
  const dump = join(dir, "dump.jsonl");
  const schema = `bench_${process.pid}_${jobs}`;
  const rows = await makeSource(source, jobs);
  const exp = await cli(["export", "--db", source, "--out", dump], { CONVEYOR_DATABASE_URL: "" });
  if (exp.code !== 0) throw new Error(exp.stderr);
  const imp = await cli(["import", dump], { CONVEYOR_DATABASE_URL: DB_URL, CONVEYOR_DATABASE_SCHEMA: schema });
  if (imp.code !== 0) throw new Error(imp.stderr + imp.stdout);
  results.push({
    jobs,
    "rows (jobs+events+deps)": rows,
    "SQLite file MB": +(statSync(source).size / 2 ** 20).toFixed(1),
    "export file MB": +(statSync(dump).size / 2 ** 20).toFixed(1),
    "export peak RSS MB": exp.maxRssMb,
    "export s": +(exp.ms / 1000).toFixed(1),
    "import peak RSS MB": imp.maxRssMb,
    "import s": +(imp.ms / 1000).toFixed(1),
    verified: imp.stdout.includes("imported and verified"),
  });
  const admin = await connectPg(DB_URL, { poolSize: 1 });
  await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
  await admin.close();
  rmSync(dir, { recursive: true, force: true });
}
console.table(results);
