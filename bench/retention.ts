// Cost of retention cleanup (docs/retention.md): how long one cleanup pass (one batch) takes, and
// how many rows a second it removes, over a database of finished jobs. Opt-in, not part of `npm test`:
//
//   npm run bench:retention -- [--jobs 50000] [--batch 1000] [--backend sqlite,pglite,postgres] [--mode delete,archive]
//
// --backend postgres uses the server at CONVEYOR_DATABASE_URL, in a schema of its own (dropped after).
//
// For each backend and mode: a fresh database (SQLite: a file in a temporary directory, WAL, as in
// production; PGlite: in this process) with `--jobs` finished jobs past their queue's limits
// (completed, cancelled and dead, in 10 queues, each with a line of history), and 2000 waiting
// jobs beside them. Then cleanup passes, as the janitor runs them
// (SystemStore.deleteExpiredJobs with `--batch` as the limit), until a pass finds nothing. Reports
// per pass (= per batch): median, p95 and max time; the rows per second over the whole run; and
// the time of a pass with nothing to do. With --mode archive every queue archives, so each job is
// copied into job_archive in the transaction that deletes it.
//
// PGlite is PostgreSQL compiled to WebAssembly, in one process, with one connection: its numbers
// show the shape of the work, not what a PostgreSQL server does.
import { mkdtempSync, rmSync } from "node:fs";
import { cpus, tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { DEFAULT_TENANT } from "../src/core/tenant.js";
import type { Job } from "../src/core/types.js";
import { connectPg } from "../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { RetentionDefaults, Store } from "../src/storage/store.js";
import { createPGlite, pgliteDb } from "../test/pglite-db.js";

const { values } = parseArgs({
  options: {
    jobs: { type: "string", default: "50000" },
    batch: { type: "string", default: "1000" },
    backend: { type: "string", default: "sqlite,pglite" },
    mode: { type: "string", default: "delete,archive" },
  },
});
const jobs = Number(values.jobs);
const batch = Number(values.batch);
if (!Number.isInteger(jobs) || jobs < 1 || !Number.isInteger(batch) || batch < 1) throw new Error("--jobs and --batch must be positive integers");

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const DAY = 24 * 3600 * 1000;
const DEFAULTS: RetentionDefaults = { completedMaxAgeMs: 7 * DAY, cancelledMaxAgeMs: 7 * DAY, deadMaxAgeMs: 0 };
let seq = 0;

function job(over: Partial<Job>): Job {
  seq++;
  return {
    tenantId: DEFAULT_TENANT,
    id: `job-${String(seq).padStart(9, "0")}`,
    queue: "q0",
    name: "work",
    payload: { to: "someone@example.test", subject: "x".repeat(100), n: seq },
    state: "waiting",
    priority: 0,
    attempts: 1,
    maxAttempts: 3,
    backoff: null,
    timeoutMs: 0,
    runAt: T - 30 * DAY,
    createdAt: T - 30 * DAY,
    updatedAt: T - 20 * DAY,
    startedAt: null,
    finishedAt: null,
    workerId: null,
    leaseToken: null,
    leaseExpiresAt: null,
    progress: 0,
    result: null,
    lastError: null,
    uniqueKey: null,
    concurrencyKey: null,
    scheduleId: null,
    flowId: null,
    flowKey: null,
    terminatedBy: null,
    traceparent: null,
    expiresAt: null,
    expireAfterMs: null,
    batchId: null,
    tags: [],
    ...over,
  };
}

async function fill(store: Store, archive: boolean): Promise<void> {
  const view = store.forTenant(DEFAULT_TENANT);
  for (let q = 0; q < 10; q++) await view.updateQueueRetention(`q${q}`, { deadMaxAgeMs: 7 * DAY, archive }, T);
  const states = ["completed", "completed", "completed", "cancelled", "dead"] as const;
  for (let i = 0; i < jobs; i += 1000) {
    const chunk = Array.from({ length: Math.min(1000, jobs - i) }, (_, k) => {
      const n = i + k;
      const state = states[n % states.length]!;
      return job({ queue: `q${n % 10}`, state, finishedAt: T - 20 * DAY + n, startedAt: T - 21 * DAY, result: state === "completed" ? { ok: true } : null, lastError: state === "dead" ? "boom" : null });
    });
    await view.insertJobs(chunk, chunk.map((j) => ({ jobId: j.id, type: "completed", data: null, at: j.finishedAt! })));
  }
  await view.insertJobs(Array.from({ length: 2000 }, (_, k) => job({ queue: `q${k % 10}` })), []);
}

interface Run {
  backend: string;
  mode: string;
  passes: number[];
  rows: number;
  totalMs: number;
  idleMs: number;
}

async function run(backend: string, mode: string): Promise<Run> {
  const dir = mkdtempSync(join(tmpdir(), "conveyor-bench-retention-"));
  let store: Store;
  let closePg: (() => Promise<void>) | undefined;
  if (backend === "sqlite") store = new SqliteStore(join(dir, "bench.db"));
  else if (backend === "postgres") {
    const url = process.env.CONVEYOR_DATABASE_URL;
    if (!url) throw new Error("--backend postgres needs CONVEYOR_DATABASE_URL");
    const schema = `bench_retention_${process.pid}_${Date.now().toString(36)}`;
    const pgStore = await connectPostgresStore(url, { schema, poolSize: 2 });
    store = pgStore;
    closePg = async () => {
      const admin = await connectPg(url, { poolSize: 1 });
      await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await admin.close();
    };
  } else if (backend === "pglite") {
    const pg = await createPGlite();
    store = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "bench" });
    closePg = () => pg.close();
  } else throw new Error(`unknown backend ${backend}: use sqlite, pglite or postgres`);
  try {
    await store.migrate();
    await fill(store, mode === "archive");
    const passes: number[] = [];
    let rows = 0;
    const started = performance.now();
    for (;;) {
      const t = performance.now();
      const res = await store.deleteExpiredJobs(T, DEFAULTS, batch);
      const ms = performance.now() - t;
      if (res.deleted === 0) {
        return { backend, mode, passes, rows, totalMs: performance.now() - started - ms, idleMs: ms };
      }
      passes.push(ms);
      rows += res.deleted;
    }
  } finally {
    await store.close();
    await closePg?.();
    rmSync(dir, { recursive: true, force: true });
  }
}

const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor((xs.length - 1) * p))]!;
console.log(`retention cleanup: ${jobs} finished jobs (10 queues) + 2000 waiting, batch ${batch}; node ${process.version}, ${cpus().length} CPUs`);
for (const backend of values.backend.split(",")) {
  for (const mode of values.mode.split(",")) {
    const r = await run(backend.trim(), mode.trim());
    console.log(
      `${r.backend.padEnd(6)} ${r.mode.padEnd(7)}: ${r.passes.length} passes, ${r.rows} rows in ${(r.totalMs / 1000).toFixed(2)}s = ${Math.round(r.rows / (r.totalMs / 1000))} rows/s; ` +
        `per pass median ${pct(r.passes, 0.5).toFixed(1)} ms, p95 ${pct(r.passes, 0.95).toFixed(1)} ms, max ${Math.max(...r.passes).toFixed(1)} ms; idle pass ${r.idleMs.toFixed(1)} ms`,
    );
  }
}
