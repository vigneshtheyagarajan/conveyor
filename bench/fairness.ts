// Claim throughput of the fairness features, against a plain queue (docs/fairness.md, "What it
// costs"). Opt-in, not part of `npm test`:
//
//   npm run bench:fairness -- [--sqlite-jobs 3000] [--pglite-jobs 600]
//
// One process, one connection, in-process databases: SQLite on a temporary file (WAL, as in
// production) and PostgreSQL in PGlite (WebAssembly, in this process). These are NOT production
// PostgreSQL numbers: PGlite runs the same SQL on one connection with no network, and neither
// backend has other processes competing. Use them to compare the scenarios with each other.
//
// Each scenario fills one queue, then claims and completes every job, keeping up to 10 jobs running
// (so a group limit has something to count). Only the time spent in claimNext is measured.
import { mkdtempSync, rmSync } from "node:fs";
import { cpus, tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { DEFAULT_TENANT } from "../src/core/tenant.js";
import type { Job } from "../src/core/types.js";
import { PostgresStore } from "../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../src/storage/sqlite-store.js";
import type { ClaimResult, QueuePatch, Store, TenantStore } from "../src/storage/store.js";
import { createPGlite, pgliteDb } from "../test/pglite-db.js";

const { values } = parseArgs({ options: { "sqlite-jobs": { type: "string", default: "3000" }, "pglite-jobs": { type: "string", default: "600" } } });
const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const MINUTE = 60_000;
const HELD = 10;

interface Scenario {
  name: string;
  settings: QueuePatch;
  job: (i: number) => Partial<Job>;
}

const SCENARIOS: Scenario[] = [
  { name: "plain queue", settings: {}, job: () => ({}) },
  { name: "100 groups", settings: {}, job: (i) => ({ group: `g${i % 100}` }) },
  { name: "100 groups, group limit 2", settings: { groupConcurrency: 2 }, job: (i) => ({ group: `g${i % 100}` }) },
  // A third of the jobs ready for two minutes (aged, with a one-minute agingMs), priorities 0-4.
  { name: "aging (1/3 aged)", settings: { agingMs: MINUTE }, job: (i) => ({ priority: i % 5, ...(i % 3 === 0 ? { runAt: T - 2 * MINUTE } : {}) }) },
];

let seq = 0;
function job(queue: string, over: Partial<Job>): Job {
  seq++;
  return {
    tenantId: DEFAULT_TENANT, id: `job-${String(seq).padStart(9, "0")}`, queue, name: "noop", payload: null, state: "waiting", priority: 0,
    attempts: 0, maxAttempts: 3, backoff: null, timeoutMs: 0, runAt: T, createdAt: T, updatedAt: T, startedAt: null, finishedAt: null,
    workerId: null, leaseToken: null, leaseExpiresAt: null, progress: 0, result: null, lastError: null, uniqueKey: null, concurrencyKey: null, scheduleId: null,
    flowId: null, flowKey: null, terminatedBy: null, traceparent: null, expiresAt: null, expireAfterMs: null, batchId: null, tags: [], ...over,
  }; // prettier-ignore
}

/** Claims per second (claim time only) of one scenario on `t`. */
async function run(t: TenantStore, s: Scenario, jobs: number): Promise<{ perSecond: number; msPerClaim: number }> {
  const queue = `bench-${s.name.replace(/\W+/g, "-")}`;
  if (Object.keys(s.settings).length > 0) await t.updateQueue(queue, s.settings, T);
  for (let i = 0; i < jobs; i += 500) {
    await t.insertJobs(Array.from({ length: Math.min(500, jobs - i) }, (_, k) => job(queue, s.job(i + k))), []);
  }
  const held: ClaimResult[] = [];
  let claimed = 0;
  let claimMs = 0;
  let n = 0;
  while (claimed < jobs) {
    const start = performance.now();
    const c = await t.claimNext({ queues: [queue], workerId: "bench", leaseToken: `b${++n}`, leaseExpiresAt: T + 60 * MINUTE, now: T });
    claimMs += performance.now() - start;
    if (c) {
      claimed++;
      held.push(c);
    }
    // Keep up to HELD running; with nothing claimable (every group at its limit), finish one.
    if (held.length >= HELD || (!c && held.length > 0)) {
      const done = held.shift()!;
      await t.completeJob(done.job.id, done.job.leaseToken!, null, T);
    }
  }
  for (const h of held) await t.completeJob(h.job.id, h.job.leaseToken!, null, T);
  return { perSecond: (claimed / claimMs) * 1000, msPerClaim: claimMs / claimed };
}

async function bench(backend: string, store: Store, jobs: number): Promise<string[]> {
  await store.migrate();
  const t = store.forTenant(DEFAULT_TENANT);
  // A warm-up: statements prepared, caches filled.
  await run(t, { name: "warm-up", settings: {}, job: () => ({}) }, Math.min(200, jobs));
  const rows: string[] = [];
  let plain = 0;
  for (const s of SCENARIOS) {
    const r = await run(t, s, jobs);
    if (s.name === "plain queue") plain = r.perSecond;
    rows.push(`| ${backend} | ${s.name} | ${jobs} | ${Math.round(r.perSecond)} | ${r.msPerClaim.toFixed(3)} | ${(plain / r.perSecond).toFixed(2)}x |`);
    console.error(rows.at(-1));
  }
  return rows;
}

const started = performance.now();
console.log(`conveyor fairness bench: node ${process.version}, ${cpus().length} CPUs; in-process SQLite and PGlite, NOT production PostgreSQL`);
console.log("| Backend | Scenario | Jobs | Claims/s | ms per claim | Cost vs plain |");
console.log("| --- | --- | --- | --- | --- | --- |");
const dir = mkdtempSync(join(tmpdir(), "conveyor-fairness-bench-"));
try {
  const sqlite = new SqliteStore(join(dir, "bench.db"));
  for (const row of await bench("SQLite (file)", sqlite, Number(values["sqlite-jobs"]))) console.log(row);
  await sqlite.close();
  const pg = await createPGlite();
  const pgStore = new PostgresStore({ db: pgliteDb(pg), schema: "bench" });
  for (const row of await bench("PGlite", pgStore, Number(values["pglite-jobs"]))) console.log(row);
  await pgStore.close();
} finally {
  rmSync(dir, { recursive: true, force: true });
}
console.log(`(${((performance.now() - started) / 1000).toFixed(0)} s)`);
