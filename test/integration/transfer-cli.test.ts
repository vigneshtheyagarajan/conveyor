// The whole move through the CLI, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL):
// `conveyor export` from SQLite, `conveyor import` into PostgreSQL, then `conveyor serve` and a
// `conveyor worker` on PostgreSQL carry on with what was moved: a blocked flow runs to its end,
// an overdue schedule fires, waiting and delayed jobs run, and the job that was active on the
// old database is reaped.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { tempDir, withoutNodeWarnings } from "../helpers.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";
import { TABLES } from "../../src/storage/transfer.js";

const CLI = fileURLToPath(new URL("../../src/cli/index.ts", import.meta.url));
const MAKE = fileURLToPath(new URL("../fixtures/make-rich-source.ts", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../fixtures/transfer-handlers.mjs", import.meta.url));

function run(file: string, args: string[], env: NodeJS.ProcessEnv): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) =>
    execFile(process.execPath, ["--import", "tsx", file, ...args], { env: { ...process.env, ...env }, timeout: 120_000, maxBuffer: 64 << 20 }, (err, stdout, stderr) =>
      resolve({ code: err ? ((err as { code?: number }).code ?? 1) : 0, stdout, stderr: withoutNodeWarnings(stderr) }),
    ),
  );
}

describe.runIf(TEST_DATABASE_URL)("moving from SQLite to PostgreSQL with the CLI", () => {
  let tmp: ReturnType<typeof tempDir>;
  let admin: Db;
  const schema = testSchema("move");
  const pg = { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema, CONVEYOR_LOG_LEVEL: "info" };
  const children: ChildProcess[] = [];
  let made: { flowId: string; scheduleId: string; runningId: string; nextRunAt: number; waitingId: string; delayedId: string };

  beforeAll(async () => {
    tmp = tempDir();
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    made = JSON.parse((await run(MAKE, [tmp.file("old.db")], {})).stdout);
  }, 60_000);

  afterAll(async () => {
    for (const c of children) if (c.exitCode === null) c.kill("SIGKILL");
    await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin.close();
    tmp.cleanup();
  });

  it("refuses the wrong backend for each side", async () => {
    const exp = await run(CLI, ["export", "--out", tmp.file("x.jsonl")], pg);
    expect(exp.code).toBe(1);
    expect(exp.stderr).toContain("export reads a SQLite database: unset CONVEYOR_DATABASE_URL");
    const imp = await run(CLI, ["import", tmp.file("x.jsonl")], { CONVEYOR_DB: tmp.file("old.db") });
    expect(imp.code).toBe(1);
    expect(imp.stderr).toContain("import writes to PostgreSQL: set CONVEYOR_DATABASE_URL");
  }, 60_000);

  it("exports, imports and verifies; a second import into the same schema is refused", async () => {
    const dump = tmp.file("dump.jsonl");
    // The old deployment kept stale and left workers forever; the new one has the default (7 days).
    const exp = await run(CLI, ["export", "--db", tmp.file("old.db"), "--out", dump], { CONVEYOR_WORKER_RETENTION_MS: "0" });
    expect(exp.code).toBe(0);
    expect(exp.stderr).toContain("exported ");
    expect(exp.stderr).toContain("warning: 1 job was active (leased to a worker of the old database) when exported");
    const imp = await run(CLI, ["import", dump], pg);
    expect({ code: imp.code, stderr: imp.stderr.split("\n")[0] }).toEqual({ code: 0, stderr: expect.stringContaining("note: 1 job was active") });
    expect(imp.stdout).toContain("imported and verified");
    // Workers don't travel, and the retention setting is the deployment's: both said.
    expect(imp.stderr).toContain("note: workers are not imported (they are processes of the old database): start the workers against the new one and they register there\n");
    expect(imp.stderr).toContain(
      "note: the old deployment kept stale and left workers forever, this one for 604800000 ms: set CONVEYOR_WORKER_RETENTION_MS to keep the old setting",
    );
    // Every table the export carries, tenants, system tokens and the audit log included.
    for (const table of TABLES.map((t) => t.name)) {
      expect(imp.stdout).toMatch(new RegExp(`${table}\\s+\\d+\\s+\\d+\\s+[0-9a-f]{16}… same\\s+ok`));
    }
    console.log(`[transfer] conveyor import ${dump}\n${imp.stdout}`);
    const again = await run(CLI, ["import", dump], pg);
    expect(again.code).toBe(1);
    expect(again.stderr).toContain(`the target is not empty: ${schema}.queues has`);
    const verify = await run(CLI, ["import", dump, "--verify-only"], pg);
    expect({ code: verify.code, out: verify.stdout.trim().split("\n").at(-1) }).toEqual({ code: 0, out: "the target matches the export" });
    const dumpSize = readFileSync(dump).length;
    expect(dumpSize).toBeGreaterThan(0);
  }, 120_000);

  it("then serve and a worker on PostgreSQL carry on: waiting and delayed jobs run, the blocked flow finishes, the schedule fires, the stale lease is reaped", async () => {
    const start = (args: string[]) => {
      const child = spawn(process.execPath, ["--import", "tsx", CLI, ...args], {
        env: { ...process.env, ...pg, CONVEYOR_PORT: "0", CONVEYOR_REAPER_INTERVAL_MS: "200", CONVEYOR_SCHEDULER_INTERVAL_MS: "200" },
        stdio: ["ignore", "ignore", "pipe"],
      });
      children.push(child);
      let stderr = "";
      child.stderr!.on("data", (c) => (stderr += c));
      return { child, stderr: () => stderr };
    };
    const serve = start(["serve"]);
    const worker = start(["worker", "--handlers", HANDLERS, "--queues", "flow,sched,run,q", "--concurrency", "2"]);
    const q = async <T>(sql: string, params: unknown[] = []) => (await admin.query(sql, params)).rows as T[];
    const flowStates = () => q<{ flow_key: string; state: string }>(`SELECT flow_key, state FROM "${schema}".jobs WHERE flow_id = $1 ORDER BY flow_key`, [made.flowId]);
    const deadline = Date.now() + 60_000;
    for (;;) {
      const states = await flowStates();
      const fired = await q<{ n: number }>(`SELECT count(*) AS n FROM "${schema}".jobs WHERE schedule_id = $1 AND state = 'completed'`, [made.scheduleId]);
      const running = (await q<{ state: string; attempts: number }>(`SELECT state, attempts FROM "${schema}".jobs WHERE id = $1`, [made.runningId]))[0]!;
      const plain = await q<{ id: string; state: string }>(`SELECT id, state FROM "${schema}".jobs WHERE id = ANY($1::text[]) ORDER BY id`, [[made.waitingId, made.delayedId]]);
      if (states.every((s) => s.state === "completed") && fired[0]!.n >= 1 && running.state === "completed" && plain.every((p) => p.state === "completed")) break;
      if (Date.now() > deadline) throw new Error(`not done: ${JSON.stringify({ states, fired, running, plain })}\nserve: ${serve.stderr()}\nworker: ${worker.stderr()}`);
      await new Promise((r) => setTimeout(r, 200));
    }
    const flow = await q<{ event: string }>(`SELECT event FROM "${schema}".flow_events WHERE flow_id = $1`, [made.flowId]);
    const c = (await q<{ id: string }>(`SELECT id FROM "${schema}".jobs WHERE flow_id = $1 AND flow_key = 'c'`, [made.flowId]))[0]!;
    const cEvents = (await q<{ type: string }>(`SELECT type FROM "${schema}".job_events WHERE job_id = $1 ORDER BY id`, [c.id])).map((e) => e.type);
    const schedule = (await q<{ next_run_at: number; last_run_at: number }>(`SELECT next_run_at, last_run_at FROM "${schema}".schedules WHERE id = $1`, [made.scheduleId]))[0]!;
    const runningEvents = (await q<{ type: string }>(`SELECT type FROM "${schema}".job_events WHERE job_id = $1 ORDER BY id`, [made.runningId])).map((e) => e.type);
    const eventsOf = async (id: string) => (await q<{ type: string }>(`SELECT type FROM "${schema}".job_events WHERE job_id = $1 ORDER BY id`, [id])).map((e) => e.type);
    // The flow's blocked job was released once by its dependency's completion here, and ran once.
    expect(cEvents).toEqual(["enqueued", "unblocked", "claimed", "completed"]);
    expect(flow).toEqual([{ event: "flow.completed" }]);
    // The overdue schedule fired once (its missed slots collapse into one) and moved to a future slot.
    expect(schedule.last_run_at).toBe(made.nextRunAt);
    expect(schedule.next_run_at).toBeGreaterThan(Date.now() - 60_000);
    // The job active on the old database: its lease expired, the reaper here ended it (the attempt
    // counted), and it was retried and completed by the new worker.
    expect(runningEvents).toEqual(["enqueued", "claimed", "lease_expired", "claimed", "completed"]);
    // Plain jobs that were waiting (and delayed, now due) on SQLite are picked up and run once.
    expect(await eventsOf(made.waitingId)).toEqual(["enqueued", "claimed", "completed"]);
    // (The delayed one had a tag added, and removed, on SQLite: its history carries both changes.)
    expect(await eventsOf(made.delayedId)).toEqual(["enqueued", "tags_changed", "tags_changed", "claimed", "completed"]);
    const results = await q<{ id: string; result: unknown }>(`SELECT id, result FROM "${schema}".jobs WHERE id = ANY($1::text[])`, [[made.waitingId, made.delayedId]]);
    expect(results.map((r) => JSON.parse(r.result as string))).toEqual(["ok", "ok"]);
    console.log(`[transfer] after the import: flow c events ${cEvents.join(" > ")}; flow verdict ${flow[0]!.event}; schedule last_run_at ${new Date(schedule.last_run_at).toISOString()} -> next_run_at ${new Date(schedule.next_run_at).toISOString()}; stale active job: ${runningEvents.join(" > ")}`);
    for (const p of [serve, worker]) p.child.kill("SIGTERM");
  }, 120_000);
});
