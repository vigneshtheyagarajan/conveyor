// Multi-process stress test. Opt-in, not part of `npm test`:
//
//   npm run stress -- [--seed n] [--workers 4] [--concurrency 4] [--jobs 3000] [--enqueue-ms 15000]
//                     [--kill-every-ms 1000] [--restart-after-ms 500] [--lease-ms 2000]
//                     [--heartbeat-ms 300] [--deadline-ms 180000] [--queue-concurrency 0]
//                     [--backend sqlite|postgres] [--keep]
//
// Several worker processes, a separate reaper process and an enqueuer share one SQLite file, or
// (--backend postgres, with CONVEYOR_DATABASE_URL) one PostgreSQL schema made for the run.
// The enqueuer adds jobs (normal, with unique keys, failing and retrying, timing out) while the
// workers run, and worker processes are killed with SIGKILL at random and restarted, so leases
// really expire and get reaped. Every handler run is logged. At the end it checks:
//
//   - every job ended completed or dead: none lost, none stuck
//   - no job completed twice
//   - no job ran twice for the same attempt (two workers holding it at once)
//   - no two runs of the same job overlapped in time
//   - no two jobs with the same unique key were unfinished at the same time
//   - each job's outcome matches how it was designed to behave
//   - with --queue-concurrency n: the queue never had more than n active jobs (sampled from the
//     database throughout the run) and never more than n handler runs in progress at once
//   - where the database has an event log (schema version 10 on): every event has its position,
//     positions run 1..n with no gap or duplicate, and each job's events tell the same story as
//     its job_events history, in the same order (every change recorded once, with its change)
//
// The seed decides the job mix and the kill schedule; it is printed so a failing run can be
// repeated (process scheduling still varies between runs). Exits 1 if any check fails.
import { spawn, type ChildProcess } from "node:child_process";
import { randomInt } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { cpus, tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { Store } from "../src/storage/store.js";
import { prng, QUEUE, type JobSpec, type StressLog, type StressOptions } from "./shared.js";
import { DEFAULT_TENANT } from "../src/core/tenant.js";

const ROOT = fileURLToPath(new URL("..", import.meta.url));
const ROLES = fileURLToPath(new URL("./roles.ts", import.meta.url));

const { values } = parseArgs({
  options: {
    seed: { type: "string" },
    workers: { type: "string", default: "4" },
    concurrency: { type: "string", default: "4" },
    jobs: { type: "string", default: "3000" },
    "enqueue-ms": { type: "string", default: "15000" },
    "kill-every-ms": { type: "string", default: "1000" },
    "restart-after-ms": { type: "string", default: "500" },
    "lease-ms": { type: "string", default: "2000" },
    "heartbeat-ms": { type: "string", default: "300" },
    "deadline-ms": { type: "string", default: "180000" },
    "queue-concurrency": { type: "string", default: "0" },
    backend: { type: "string", default: "sqlite" },
    keep: { type: "boolean", default: false },
  },
});
const int = (name: keyof typeof values, min = 0) => {
  const n = Number(values[name]);
  if (!Number.isInteger(n) || n < min) throw new Error(`--${name} must be an integer >= ${min}`);
  return n;
};
const seed = values.seed === undefined ? randomInt(2 ** 31) : int("seed");
const workers = int("workers", 1);
const killEveryMs = int("kill-every-ms");
const restartAfterMs = int("restart-after-ms");
const deadlineMs = int("deadline-ms", 1);
const queueConcurrency = int("queue-concurrency");
const backend = values.backend;
if (backend !== "sqlite" && backend !== "postgres") throw new Error("--backend must be sqlite or postgres");
if (backend === "postgres" && !process.env.CONVEYOR_DATABASE_URL) throw new Error("--backend postgres needs CONVEYOR_DATABASE_URL");
const options: StressOptions = {
  concurrency: int("concurrency", 1),
  leaseMs: int("lease-ms", 1),
  heartbeatMs: int("heartbeat-ms", 1),
  seed,
  jobs: int("jobs", 1),
  enqueueMs: int("enqueue-ms"),
};

console.log(`conveyor stress test, seed ${seed}`);
console.log(
  `  ${workers} workers x concurrency ${options.concurrency}, 1 reaper, ${options.jobs} jobs over ~${options.enqueueMs}ms, ` +
    `kill every ~${killEveryMs || "-"}ms (restart after ${restartAfterMs}ms), lease ${options.leaseMs}ms, heartbeat ${options.heartbeatMs}ms`,
);
const repeat = Object.entries(values)
  .filter(([name, value]) => name !== "seed" && name !== "keep" && value !== undefined)
  .map(([name, value]) => ` --${name} ${value}`)
  .join("");
console.log(`  backend ${backend}${queueConcurrency > 0 ? `, queue concurrency limit ${queueConcurrency}` : ""}`);
console.log(`  node ${process.version}, ${cpus().length} CPUs`);
console.log(`  repeat with: npm run stress -- --seed ${seed}${repeat}`);

const dir = mkdtempSync(join(tmpdir(), "conveyor-stress-"));
const db = join(dir, "stress.db");
// PostgreSQL: a schema of its own for this run, which every process is pointed at.
const schema = `stress_${seed}_${Date.now().toString(36)}`;
if (backend === "postgres") process.env.CONVEYOR_DATABASE_SCHEMA = schema;
else delete process.env.CONVEYOR_DATABASE_URL;
const openStore = async (): Promise<Store> =>
  backend === "postgres"
    ? (await import("../src/storage/postgres/postgres-store.js")).connectPostgresStore(process.env.CONVEYOR_DATABASE_URL!, { schema, poolSize: 2 })
    : new SqliteStore(db);
const setup = await openStore();
await setup.migrate();
if (queueConcurrency > 0) {
  await setup.forTenant(DEFAULT_TENANT).updateQueue(QUEUE, { concurrency: queueConcurrency, defaultMaxAttempts: 4 }, Date.now());
}

// --- processes ---------------------------------------------------------------------------

interface Proc {
  role: string;
  log: string;
  child: ChildProcess;
  ready: Promise<void>;
  exited: Promise<number | null>;
  stderr: () => string;
  killedAt: number | null;
}

let logSeq = 0;
function startProcess(role: "worker" | "reaper" | "enqueuer"): Proc {
  const log = join(dir, `${role}-${++logSeq}.jsonl`);
  const child = spawn(process.execPath, ["--import", "tsx", ROLES, role, db, log, JSON.stringify(options)], {
    cwd: ROOT,
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  child.stdout!.on("data", (c) => (stdout += c));
  child.stderr!.on("data", (c) => (stderr += c));
  const exited = new Promise<number | null>((resolve) => child.on("exit", (code) => resolve(code)));
  const ready = new Promise<void>((resolve, reject) => {
    child.stdout!.on("data", () => stdout.includes("ready\n") && resolve());
    child.on("exit", (code) => reject(new Error(`${role} exited (${code}) before it was ready:\n${stderr}`)));
  });
  return { role, log, child, ready, exited, stderr: () => stderr, killedAt: null };
}

const random = prng(seed);
const all: Proc[] = [];
const reaper = startProcess("reaper");
const slots: Proc[] = Array.from({ length: workers }, () => startProcess("worker"));
const enqueuer = startProcess("enqueuer");
all.push(reaper, enqueuer, ...slots);
await Promise.all(all.map((p) => p.ready));
const started = Date.now();
for (const p of all) p.child.stdin!.write("go\n");

let enqueuerDone = false;
let stopping = false;
const crashes: string[] = [];
void enqueuer.exited.then((code) => {
  if (code === 0) enqueuerDone = true;
  else crashes.push(`enqueuer exited with ${code}:\n${enqueuer.stderr()}`);
});
const watch = (p: Proc) =>
  void p.exited.then((code) => {
    if (p.killedAt === null && !stopping) crashes.push(`${p.role} (${p.log}) exited with ${code}:\n${p.stderr()}`);
  });
[reaper, ...slots].forEach(watch); // the enqueuer is watched above: it exits when done

// --- run: kill and restart workers until every job has finished -----------------------------

// Reading the database from here: the file directly, or PostgreSQL through the setup store.
const table = (name: string) => (backend === "postgres" ? `"${schema}".${name}` : name);
const reader = backend === "sqlite" ? new DatabaseSync(db) : undefined;
reader?.exec("PRAGMA busy_timeout = 5000");
const query = async <T>(sql: string): Promise<T[]> =>
  reader ? (reader.prepare(sql).all() as T[]) : ((await (setup as unknown as { db: { query(s: string): Promise<{ rows: T[] }> } }).db.query(sql)).rows as T[]);
const unfinished = async () =>
  Number((await query<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table("jobs")} WHERE state IN ('delayed', 'waiting', 'active')`))[0]!.n);
// The queue's active jobs, sampled throughout the run: never more than its concurrency limit.
let maxActive = 0;
const sampleActive = async () => {
  const n = Number((await query<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table("jobs")} WHERE queue = '${QUEUE}' AND state = 'active'`))[0]!.n);
  maxActive = Math.max(maxActive, n);
};

let kills = 0;
let restarts = 0;
let nextKill = killEveryMs > 0 ? started + killEveryMs * (0.5 + random()) : Infinity;
const pendingRestarts: Promise<void>[] = [];
let finishedAt: number | null = null;

while (Date.now() - started < deadlineMs && crashes.length === 0) {
  await sampleActive();
  if (enqueuerDone && (await unfinished()) === 0) {
    finishedAt = Date.now();
    break;
  }
  if (Date.now() >= nextKill) {
    const slot = Math.floor(random() * workers);
    const victim = slots[slot]!;
    if (victim.killedAt === null && victim.child.exitCode === null) {
      victim.killedAt = Date.now();
      victim.child.kill("SIGKILL");
      kills++;
      pendingRestarts.push(
        (async () => {
          await victim.exited;
          await new Promise((r) => setTimeout(r, restartAfterMs));
          if (stopping) return;
          const replacement = startProcess("worker");
          all.push(replacement);
          watch(replacement);
          await replacement.ready;
          replacement.child.stdin!.write("go\n");
          slots[slot] = replacement;
          restarts++;
        })(),
      );
    }
    nextKill = Date.now() + killEveryMs * (0.5 + random());
  }
  await new Promise((r) => setTimeout(r, 50));
}
const elapsedMs = (finishedAt ?? Date.now()) - started;

// --- clean shutdown ----------------------------------------------------------------------

stopping = true;
await Promise.all(pendingRestarts);
for (const p of all) if (p.child.exitCode === null && p.killedAt === null) p.child.stdin!.write("stop\n");
const shutdown = Promise.all(all.map((p) => p.exited));
const forced = await Promise.race([shutdown.then(() => false), new Promise<boolean>((r) => setTimeout(() => r(true), 15_000))]);
if (forced) for (const p of all) if (p.child.exitCode === null) p.child.kill("SIGKILL");

// --- checks ------------------------------------------------------------------------------

let malformed = 0;
const logLines = (p: Proc): StressLog[] =>
  existsSync(p.log)
    ? readFileSync(p.log, "utf8")
        .split("\n")
        .filter(Boolean)
        .flatMap((l) => {
          try {
            return [JSON.parse(l) as StressLog];
          } catch {
            malformed++; // a line cut short by SIGKILL
            return [];
          }
        })
    : [];

interface Run {
  jobId: string;
  attempt: number;
  start: number;
  end: number; // the kill time for a run in a killed process that never logged its end
  killed: boolean;
}
const runs: Run[] = [];
const completions = new Map<string, number>();
const enqueued: Extract<StressLog, { kind: "enqueued" }>[] = [];
for (const p of all) {
  const open = new Map<string, Extract<StressLog, { kind: "start" }>>();
  for (const line of logLines(p)) {
    if (line.kind === "start") open.set(line.run, line);
    else if (line.kind === "end") {
      const s = open.get(line.run);
      if (s) runs.push({ jobId: s.jobId, attempt: s.attempt, start: s.t, end: line.t, killed: false });
      open.delete(line.run);
    } else if (line.kind === "completed") completions.set(line.jobId, (completions.get(line.jobId) ?? 0) + 1);
    else if (line.kind === "enqueued") enqueued.push(line);
  }
  for (const s of open.values()) runs.push({ jobId: s.jobId, attempt: s.attempt, start: s.t, end: p.killedAt ?? Infinity, killed: p.killedAt !== null });
}

interface JobRow {
  id: string;
  queue: string;
  state: string;
  attempts: number;
  max_attempts: number;
  unique_key: string | null;
  payload: string;
  last_error: string | null;
  created_at: number;
  finished_at: number | null;
}
const jobs = await query<JobRow>(`SELECT id, queue, state, attempts, max_attempts, unique_key, payload, last_error, created_at, finished_at FROM ${table("jobs")}`);
const byId = new Map(jobs.map((j) => [j.id, j]));
const eventCounts = new Map<string, number>();
for (const e of await query<{ job_id: string; type: string }>(`SELECT job_id, type FROM ${table("job_events")}`)) {
  const k = `${e.job_id} ${e.type}`;
  eventCounts.set(k, (eventCounts.get(k) ?? 0) + 1);
}
const events = (jobId: string, type: string) => eventCounts.get(`${jobId} ${type}`) ?? 0;
const lifecycleEvents = await query<{ id: number; job_id: string; type: string; data: string | null }>(
  `SELECT id, job_id, type, data FROM ${table("job_events")} WHERE type IN ('enqueued', 'completed', 'dead', 'cancelled', 'lease_expired') ORDER BY id`,
);
const errorEvents = await query<{ data: string }>(`SELECT data FROM ${table("job_events")} WHERE type IN ('retry_scheduled', 'dead')`);
const errorsMatching = (re: RegExp) => errorEvents.filter((e) => re.test(e.data)).length;
const leaseExpiries = Number((await query<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table("job_events")} WHERE type = 'lease_expired'`))[0]!.n);

// The event log, where there is one. Every process has stopped; a sequencer killed with its
// process may have left events without positions, which the next one (here) numbers.
const hasEventLog =
  Number(
    (
      await query<{ n: number }>(
        backend === "postgres"
          ? `SELECT count(*) AS n FROM information_schema.tables WHERE table_schema = '${schema}' AND table_name = 'events'`
          : "SELECT count(*) AS n FROM sqlite_master WHERE type = 'table' AND name = 'events'",
      )
    )[0]!.n,
  ) > 0;
const eventLog = { events: 0, checked: false, problems: [] as string[] };
if (hasEventLog) {
  const sequence = (setup as unknown as { sequenceEvents?: (n: number) => Promise<number> }).sequenceEvents?.bind(setup);
  if (sequence) while ((await sequence(10_000)) > 0);
  const logged = await query<{ position: number | null; job_id: string | null; type: string }>(`SELECT position, job_id, type FROM ${table("events")} ORDER BY position`);
  const history = await query<{ job_id: string; type: string }>(`SELECT job_id, type FROM ${table("job_events")} ORDER BY id`);
  eventLog.events = logged.length;
  eventLog.checked = true;
  logged.forEach((e, i) => {
    if (Number(e.position) !== i + 1) eventLog.problems.push(`event ${i + 1} of ${logged.length} has position ${e.position}`);
  });
  // Each job's events, projected onto its history's types: the reaper's job.reaped is the
  // history's lease_expired (its job.failed / job.retrying / job.dead are part of it); otherwise
  // job.retrying is retry_scheduled and job.dead is dead. job.failed and job.promoted have no
  // history entry of their own.
  const projected = new Map<string, string[]>();
  const justReaped = new Set<string>(); // per job: its last event was job.reaped (or its job.failed)
  for (const e of logged) {
    if (!e.job_id) continue;
    const list = projected.get(e.job_id) ?? [];
    projected.set(e.job_id, list);
    const t = e.type;
    if (t === "job.reaped") {
      list.push("lease_expired");
      justReaped.add(e.job_id);
      continue;
    }
    if (t === "job.failed") continue;
    if (t === "job.retrying" || t === "job.dead") {
      if (!justReaped.has(e.job_id)) list.push(t === "job.retrying" ? "retry_scheduled" : "dead");
      justReaped.delete(e.job_id);
      continue;
    }
    justReaped.delete(e.job_id);
    if (t === "job.promoted") continue;
    list.push(t.slice("job.".length));
  }
  const historyOf = new Map<string, string[]>();
  for (const h of history) historyOf.set(h.job_id, [...(historyOf.get(h.job_id) ?? []), h.type]);
  for (const [jobId, types] of historyOf) {
    const mine = projected.get(jobId) ?? [];
    if (JSON.stringify(mine) !== JSON.stringify(types)) eventLog.problems.push(`${jobId}: history ${types.join(",")}; event log ${mine.join(",")}`);
  }
  for (const jobId of projected.keys()) if (!historyOf.has(jobId)) eventLog.problems.push(`${jobId}: events but no history`);
}
reader?.close();

const created = new Set(enqueued.filter((e) => e.created).map((e) => e.jobId));
const problems: Record<string, string[]> = {};
const report = (check: string, items: string[]) => (problems[check] = items);

// Every job the enqueuer created exists and finished.
report("lost jobs (created, but not in the database)", [...created].filter((id) => !byId.has(id)));
report(
  "stuck jobs (not completed or dead)",
  jobs.filter((j) => j.state !== "completed" && j.state !== "dead").map((j) => `${j.id} ${j.state} attempts=${j.attempts}`),
);
// Every enqueue got back a job that holds its key (its own, or an existing one with the same key).
report(
  "enqueues answered with a job that doesn't exist or has another key",
  enqueued.filter((e) => !byId.has(e.jobId) || byId.get(e.jobId)!.unique_key !== e.key).map((e) => `${e.nonce} -> ${e.jobId}`),
);

// No job completed twice: per the database's history, and per the workers' own events.
report(
  "jobs completed more than once",
  jobs.filter((j) => events(j.id, "completed") > 1 || (completions.get(j.id) ?? 0) > 1).map((j) => `${j.id} (${events(j.id, "completed")} completed events, ${completions.get(j.id) ?? 0} completions)`),
);

// No job ran twice for the same attempt: that is two workers holding the same claim.
const perAttempt = new Map<string, number>();
for (const r of runs) perAttempt.set(`${r.jobId} attempt ${r.attempt}`, (perAttempt.get(`${r.jobId} attempt ${r.attempt}`) ?? 0) + 1);
report("duplicate runs (same job, same attempt)", [...perAttempt].filter(([, n]) => n > 1).map(([k, n]) => `${k}: ${n} runs`));

// No two runs of a job overlapped in time.
const runsByJob = new Map<string, Run[]>();
for (const r of runs) runsByJob.set(r.jobId, [...(runsByJob.get(r.jobId) ?? []), r]);
const overlaps: string[] = [];
for (const [jobId, rs] of runsByJob) {
  rs.sort((a, b) => a.start - b.start);
  for (let i = 1; i < rs.length; i++) {
    const prev = rs[i - 1]!;
    if (rs[i]!.start < prev.end) overlaps.push(`${jobId}: attempt ${rs[i]!.attempt} started ${prev.end - rs[i]!.start}ms before attempt ${prev.attempt} ended`);
  }
}
report("overlapping runs of the same job", overlaps);

// Unique keys: no two jobs with the same queue and key were unfinished at the same time. Judged by
// the order things were written, not by timestamps: created_at and finished_at are taken by each
// process before its transaction runs (an enqueue that started before the holder finished can
// wait for the holder's completion to commit, and then insert, correctly). History ids come from
// one sequence, in the order rows are written: a job's terminal event is written in the
// transaction that finishes it, and a new job's "enqueued" event after its insert, which only
// succeeds once the holder's finish has committed. So two jobs overlapped exactly when the newer
// one's "enqueued" event was written before the older one's terminal event.
const enqueuedAt = new Map<string, number>();
const finishedAtEvent = new Map<string, number>();
for (const e of lifecycleEvents) {
  if (e.type === "enqueued" && !enqueuedAt.has(e.job_id)) enqueuedAt.set(e.job_id, Number(e.id));
  const terminal = e.type === "completed" || e.type === "dead" || e.type === "cancelled" || (e.type === "lease_expired" && /"outcome":"dead"/.test(e.data ?? ""));
  if (terminal) finishedAtEvent.set(e.job_id, Number(e.id));
}
const byKey = new Map<string, JobRow[]>();
for (const j of jobs) if (j.unique_key) byKey.set(`${j.queue} ${j.unique_key}`, [...(byKey.get(`${j.queue} ${j.unique_key}`) ?? []), j]);
const keyViolations: string[] = [];
for (const [key, js] of byKey) {
  js.sort((a, b) => (enqueuedAt.get(a.id) ?? 0) - (enqueuedAt.get(b.id) ?? 0));
  for (let i = 1; i < js.length; i++) {
    const prev = js[i - 1]!;
    const prevEnd = finishedAtEvent.get(prev.id) ?? Infinity;
    if (enqueuedAt.get(js[i]!.id)! < prevEnd) keyViolations.push(`${key}: ${js[i]!.id} enqueued (event ${enqueuedAt.get(js[i]!.id)}) before ${prev.id} finished (event ${prevEnd})`);
  }
}
report("unique key held by two unfinished jobs", keyViolations);

// Outcomes match the design. A job designed to succeed may still die of lease expiries (its
// worker was killed on its last attempts), but not of anything else.
const outcomes: string[] = [];
for (const j of jobs) {
  const spec = JSON.parse(j.payload) as JobSpec;
  const designedToDie = Math.max(spec.failUntil, spec.timeoutUntil) >= j.max_attempts;
  if (designedToDie && j.state === "completed") outcomes.push(`${j.id} (${spec.kind}) completed, but every attempt should fail`);
  if (!designedToDie && j.state === "dead" && !/lease expired/.test(j.last_error ?? "")) outcomes.push(`${j.id} (${spec.kind}) dead: ${j.last_error}`);
}
report("outcomes that don't match the job's design", outcomes);

// The queue's concurrency limit: from the database (sampled), and from the handler runs (a run
// in a killed process ends at the kill; its lease was then held until reaped, which the database
// sample counts).
let peakRuns = 0;
{
  const edges = runs.flatMap((r) => [
    { t: r.start, d: 1 },
    { t: r.end, d: -1 },
  ]);
  edges.sort((a, b) => a.t - b.t || a.d - b.d);
  let now = 0;
  for (const e of edges) peakRuns = Math.max(peakRuns, (now += e.d));
}
if (queueConcurrency > 0) {
  report(`more than ${queueConcurrency} active jobs in the queue at a sample (max seen ${maxActive})`, maxActive > queueConcurrency ? [`${maxActive} active`] : []);
  report(`more than ${queueConcurrency} handler runs at once (max seen ${peakRuns})`, peakRuns > queueConcurrency ? [`${peakRuns} runs at once`] : []);
}
if (crashes.length > 0) report("processes that crashed (not killed by the test)", crashes);
if (eventLog.checked) report("event log: positions, and each job's events against its history", eventLog.problems);

// --- report ------------------------------------------------------------------------------

const finished = jobs.filter((j) => j.state === "completed" || j.state === "dead").length;
const count = (state: string) => jobs.filter((j) => j.state === state).length;
const deadByLease = jobs.filter((j) => j.state === "dead" && /lease expired/.test(j.last_error ?? "")).length;
console.log("");
console.log(`  enqueue requests     ${enqueued.length} (${created.size} created, ${enqueued.length - created.size} returned an existing job with the same key)`);
console.log(`  jobs                 ${jobs.length}: ${count("completed")} completed, ${count("dead")} dead (${deadByLease} after lease expiries)`);
console.log(`  handler runs         ${runs.length} (${runs.filter((r) => r.killed).length} cut short by a kill)`);
console.log(`  kills / restarts     ${kills} / ${restarts}`);
console.log(`  leases reaped        ${leaseExpiries}`);
console.log(`  timed-out attempts   ${errorsMatching(/timed out/)}`);
console.log(`  planned failures     ${errorsMatching(/planned failure/)}`);
console.log(`  log lines cut short  ${malformed}`);
console.log(`  event log            ${eventLog.checked ? `${eventLog.events} events` : "none (schema before version 10)"}`);
console.log(`  elapsed              ${(elapsedMs / 1000).toFixed(1)}s${finishedAt === null ? " (deadline reached or a process crashed)" : ""}`);
console.log(`  throughput           ${Math.round(finished / (elapsedMs / 1000))} jobs/s (finished jobs / elapsed, while enqueueing and killing)`);
console.log(`  concurrency          at most ${maxActive} active jobs (database samples), ${peakRuns} handler runs at once${queueConcurrency > 0 ? ` (limit ${queueConcurrency})` : " (no limit)"}`);
console.log("");
let failed = false;
for (const [check, items] of Object.entries(problems)) {
  console.log(`  ${items.length === 0 ? "ok  " : "FAIL"} ${check}: ${items.length}`);
  for (const item of items.slice(0, 5)) console.log(`         ${item.split("\n")[0]}`);
  if (items.length > 5) console.log(`         ... and ${items.length - 5} more`);
  if (items.length > 0) failed = true;
}
console.log("");
console.log(failed ? `FAILED (seed ${seed})` : `passed (seed ${seed})`);
if (values.keep || failed) console.log(`  database and logs kept in ${dir}${backend === "postgres" ? ` (PostgreSQL schema ${schema})` : ""}`);
else {
  rmSync(dir, { recursive: true, force: true });
  if (backend === "postgres") await (setup as unknown as { db: { exec(s: string): Promise<void> } }).db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
}
await setup.close();
process.exit(failed ? 1 : 0);
