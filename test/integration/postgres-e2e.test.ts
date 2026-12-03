// End to end on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL): the built `conveyor serve`
// and two `conveyor worker` processes, configured only with CONVEYOR_DATABASE_URL, run a diamond
// flow submitted over HTTP. Real processes and real time; every wait has a deadline.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { promisify } from "node:util";
import { readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { tempDir } from "../helpers.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";

const ROOT = fileURLToPath(new URL("../..", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../fixtures/e2e-handlers.mjs", import.meta.url));

describe.runIf(TEST_DATABASE_URL)("conveyor serve and workers on PostgreSQL (built binary)", () => {
  let build: ReturnType<typeof tempDir>;
  let bin: string;
  let admin: Db;
  const schema = testSchema("e2e");
  const runsFile = () => join(build.dir, "runs.jsonl");
  const children: ChildProcess[] = [];
  let api = "";

  function start(args: string[]) {
    const env: NodeJS.ProcessEnv = { ...process.env, CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema, CONVEYOR_PORT: "0", CONVEYOR_LOG_LEVEL: "info", CONVEYOR_E2E_LOG: runsFile() };
    delete env.CONVEYOR_DB;
    const child = spawn(process.execPath, [bin, ...args], { env, stdio: ["ignore", "pipe", "pipe"] });
    children.push(child);
    let stderr = "";
    let stdout = "";
    child.stderr!.on("data", (c) => (stderr += c));
    child.stdout!.on("data", (c) => (stdout += c));
    return {
      child,
      stderr: () => stderr,
      stdout: () => stdout,
      exited: new Promise<number | null>((resolve) => child.on("exit", resolve)),
      async logLine(msg: string, timeoutMs = 20_000): Promise<Record<string, unknown>> {
        const deadline = Date.now() + timeoutMs;
        for (;;) {
          for (const line of stderr.split("\n")) if (line.startsWith("{") && (JSON.parse(line) as { msg: string }).msg === msg) return JSON.parse(line);
          if (Date.now() > deadline || child.exitCode !== null) throw new Error(`no "${msg}" log line; stderr:\n${stderr}`);
          await new Promise((r) => setTimeout(r, 20));
        }
      },
    };
  }

  /** The API token, made with `conveyor token-create` (the API refuses every request without one). */
  let authorization = "";
  const http = async (method: string, path: string, body?: unknown) => {
    const headers: Record<string, string> = { authorization, ...(body ? { "content-type": "application/json" } : {}) };
    const res = await fetch(`${api}${path}`, { method, headers, body: body ? JSON.stringify(body) : undefined });
    return { status: res.status, body: (await res.json().catch(() => null)) as Record<string, unknown> & { jobs?: Record<string, unknown>[] } };
  };

  let serve: ReturnType<typeof start>;
  let workers: ReturnType<typeof start>[];

  beforeAll(async () => {
    build = tempDir("conveyor-build-");
    const tsc = createRequire(import.meta.url).resolve("typescript/bin/tsc");
    // Asynchronously: a synchronous build blocks this test worker for its whole run (several
  // seconds, much longer on a busy machine), and vitest gives up on a worker that doesn't answer.
  await promisify(execFile)(process.execPath, [tsc, "-p", join(ROOT, "tsconfig.build.json"), "--outDir", join(build.dir, "dist")], { cwd: ROOT });
    // As when installed: the package's dependencies (here pg) resolve from its node_modules.
    symlinkSync(join(ROOT, "node_modules"), join(build.dir, "node_modules"));
    bin = join(build.dir, "dist", "cli", "index.js");
    writeFileSync(runsFile(), "");
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
    await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    serve = start(["serve"]);
    const ready = await serve.logLine("database ready");
    expect(ready).toMatchObject({ backend: "postgres", location: expect.stringContaining(`(schema ${schema})`) });
    api = String((await serve.logLine("conveyor listening")).url);
    // The first token, from the CLI, while serve runs: the bootstrap every deployment does.
    const made = start(["token-create", "e2e", "--scopes", "admin", "--json"]);
    expect(await made.exited).toBe(0);
    authorization = `Bearer ${(JSON.parse(made.stdout()) as { secret: string }).secret}`;
    // One job at a time each: the two middle steps run in different processes, and whichever
    // finishes second releases the last one.
    workers = [0, 1].map(() => start(["worker", "--handlers", HANDLERS, "--queues", "e2e", "--concurrency", "1"]));
    for (const w of workers) await w.logLine("database ready");
  }, 180_000);

  afterAll(async () => {
    for (const c of children) if (c.exitCode === null) c.kill("SIGKILL");
    await admin?.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin?.close();
    build?.cleanup();
  });

  it("runs a diamond flow posted to /v1/flows: every node once, the last one once, after both middle ones", async () => {
    const res = await http("POST", "/v1/flows", {
      jobs: [
        { key: "start", queue: "e2e", name: "step" },
        // Longer than an idle worker's poll interval (up to 5 s; wake-ups are per process), so
        // while one worker runs one of them, the other worker finds the other.
        { key: "left", queue: "e2e", name: "step", dependsOn: ["start"], payload: { ms: 6000 } },
        { key: "right", queue: "e2e", name: "step", dependsOn: ["start"], payload: { ms: 6000 } },
        { key: "end", queue: "e2e", name: "join", dependsOn: ["left", "right"] },
      ],
    });
    expect(res.status).toBe(201);
    const flowId = String(res.body.id);
    let flow = res.body;
    const deadline = Date.now() + 30_000;
    while (flow.status !== "completed") {
      if (Date.now() > deadline) throw new Error(`flow not completed: ${JSON.stringify(flow)}`);
      await new Promise((r) => setTimeout(r, 100));
      flow = (await http("GET", `/v1/flows/${flowId}`)).body;
    }
    const runs = readFileSync(runsFile(), "utf8").trim().split("\n").map((l) => JSON.parse(l) as { id: string; key: string; pid: number; start: number; end: number });
    const byKey = Object.fromEntries(runs.map((r) => [r.key, r]));
    // Each node ran exactly once, the last one included.
    expect(runs.map((r) => r.key).sort()).toEqual(["end", "left", "right", "start"]);
    // In dependency order: the middle ones after the start, the end after both middle ones.
    expect(byKey.left!.start).toBeGreaterThanOrEqual(byKey.start!.end);
    expect(byKey.right!.start).toBeGreaterThanOrEqual(byKey.start!.end);
    expect(byKey.end!.start).toBeGreaterThanOrEqual(Math.max(byKey.left!.end, byKey.right!.end));
    // The middle steps ran in the two worker processes at the same time.
    expect(byKey.left!.pid).not.toBe(byKey.right!.pid);
    expect(byKey.left!.start).toBeLessThan(byKey.right!.end);
    expect(byKey.right!.start).toBeLessThan(byKey.left!.end);
    const end = flow.jobs!.find((j) => j.flowKey === "end")!;
    expect(end).toMatchObject({ state: "completed", attempts: 1, result: { joined: [{ step: "left" }, { step: "right" }] } });
    const history = (await http("GET", `/v1/jobs/${end.id}/events`)).body as unknown as { items?: { type: string }[] } | { type: string }[];
    const types = (Array.isArray(history) ? history : (history.items ?? [])).map((e) => e.type);
    expect(types).toEqual(["enqueued", "unblocked", "claimed", "completed"]);
    expect(flow.outcome).toMatchObject({ event: "flow.completed" });
    console.log(
      `[e2e] flow ${flowId} completed: ${["start", "left", "right", "end"].map((k) => `${k} (worker pid ${byKey[k]!.pid}, ${byKey[k]!.start}-${byKey[k]!.end})`).join(", ")}`,
    );
  }, 60_000);

  it("stores nothing for a flow with a bad reference", async () => {
    const count = async () => Number((await admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${schema}".jobs`)).rows[0]!.n);
    const before = await count();
    const unknownKey = await http("POST", "/v1/flows", {
      jobs: [
        { key: "a", queue: "e2e", name: "step" },
        { key: "b", queue: "e2e", name: "step", dependsOn: ["a", "missing"] },
      ],
    });
    expect(unknownKey.status).toBe(400);
    const unknownJob = await http("POST", "/v1/flows", {
      jobs: [
        { key: "a", queue: "e2e", name: "step" },
        { key: "b", queue: "e2e", name: "step", dependsOn: ["a", { jobId: "no-such-job" }] },
      ],
    });
    expect(unknownJob.status).toBe(400);
    expect(JSON.stringify(unknownJob.body)).toContain("dependency no-such-job not found");
    expect(await count()).toBe(before);
    console.log(`[e2e] bad references: ${unknownKey.status} ${JSON.stringify(unknownKey.body)} | ${unknownJob.status} ${JSON.stringify(unknownJob.body)} | jobs before ${before}, after ${await count()}`);
  }, 30_000);

  it("stops cleanly on SIGTERM: serve and workers exit 0", async () => {
    for (const p of [serve, ...workers]) p.child.kill("SIGTERM");
    expect(await Promise.all([serve, ...workers].map((p) => p.exited))).toEqual([0, 0, 0]);
  }, 30_000);
});
