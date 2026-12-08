// `conveyor logs`, `logs --follow` and `logs-summary` (src/cli/logs.ts): the printing and following
// on SQLite and PGlite (with a fake wait that drives the job, so following is deterministic), and
// the commands themselves through main() on a SQLite file: output, --json, usage errors, a real
// follow that stops on its own, and one that Ctrl-C stops (a real process).
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { main } from "../../src/cli/index.js";
import { followLogs, printLogs, printSummary, render, FOLLOW_POLL } from "../../src/cli/logs.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { JobLogInput, JobLogLevel } from "../../src/core/job-logs.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const iso = (ms: number) => new Date(ms).toISOString();

/** A Conveyor on a store, and a running job it can log to. */
async function world(h: StoreHarness) {
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store: h.store, clock });
  await conveyor.init();
  const broker = new Broker(conveyor);
  let n = 0;
  const running = async (maxAttempts = 3) => {
    const queue = `q${++n}`;
    const job = await conveyor.enqueue({ queue, name: "x", maxAttempts, backoff: { type: "fixed", delayMs: 0 } });
    const lease = (await broker.claim([queue], "w"))!;
    return { id: job.id, queue, token: lease.token };
  };
  return { conveyor, broker, clock, running };
}

const line = (message: string, level: JobLogLevel = "info", over: Partial<JobLogInput> = {}): JobLogInput => ({ level, message, at: T, ...over });

function capture() {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (s: string) => void out.push(s), err: (s: string) => void err.push(s) }, out, err };
}

describe.each([sqliteFileSpec, pgliteSpec()] as StoreSpec[])("logs from the command line: $name", (spec) => {
  let h: StoreHarness;
  beforeAll(async () => {
    await spec.prepare?.();
  }, 120_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  beforeEach(async () => {
    h = await spec.create();
  });
  afterEach(async () => {
    await h.cleanup();
  });

  it("prints each line for a terminal: time, level, attempt, seq, message and fields", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    await w.broker.appendLogs(id, token, [
      line("starting", "debug"),
      line("slow query", "warn", { fields: { ms: 5012.5, host: "db-1", note: "two words", empty: "", ok: true, none: null } }),
      line("stack:\n  at a()\n  at b()", "error"),
      line("colours \u001b[31mred\u001b[0m and a bell \u0007"),
    ]);
    const c = capture();
    await printLogs(w.conveyor, id, { json: false }, c.io);
    expect(c.out).toEqual([
      `${iso(T)}  DEBUG  a1 #1  starting`,
      `${iso(T)}  WARN   a1 #2  slow query  ms=5012.5 host=db-1 note="two words" empty="" ok=true none=null`,
      `${iso(T)}  ERROR  a1 #3  stack:\n      at a()\n      at b()`,
      `${iso(T)}  INFO   a1 #4  colours \\x1b[31mred\\x1b[0m and a bell \\x07`,
    ]);
    expect(c.err).toEqual([]);
  });

  it("--json: one object per line, as GET /v1/jobs/:id/logs shows a line", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    await w.broker.appendLogs(id, token, [line("a", "info", { fields: { k: 1 } }), line("b", "error")]);
    const c = capture();
    await printLogs(w.conveyor, id, { json: true }, c.io);
    expect(c.out.map((l) => JSON.parse(l))).toEqual([
      { seq: 1, attempt: 1, level: "info", message: "a", fields: { k: 1 }, at: iso(T) },
      { seq: 2, attempt: 1, level: "error", message: "b", fields: null, at: iso(T) },
    ]);
  });

  it("filters by attempt and minimum level, and prints every page (or the first --limit lines)", async () => {
    const w = await world(h);
    const { id, token, queue } = await w.running();
    await w.broker.appendLogs(id, token, Array.from({ length: 700 }, (_, i) => line(`one ${i}`, i % 2 ? "info" : "warn")));
    await w.broker.fail(id, token, new Error("boom"));
    await w.conveyor.system.promoteDelayed(T + 1, 10);
    const second = (await w.broker.claim([queue], "w"))!;
    await w.broker.appendLogs(id, second.token, [line("two", "error")]);
    const count = async (opts: Parameters<typeof printLogs>[2]) => {
      const c = capture();
      await printLogs(w.conveyor, id, opts, c.io);
      return c.out;
    };
    expect(await count({ json: false })).toHaveLength(701);
    expect(await count({ json: false, limit: 550 })).toHaveLength(550);
    expect(await count({ json: false, attempt: 2 })).toEqual([`${iso(T)}  ERROR  a2 #701  two`]);
    expect(await count({ json: false, minLevel: "warn" })).toHaveLength(351);
    expect(await count({ json: false, attempt: 1, minLevel: "error" })).toEqual([]);
  });

  it("following: prints what there is, then new lines as they come; waits 500 ms, doubling to 5 s while nothing comes; stops on its own once complete", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    await w.broker.appendLogs(id, token, [line("before")]);
    const waits: number[] = [];
    // Each wait is a moment in the job's life.
    const script: (() => Promise<unknown>)[] = [
      async () => {}, // nothing new
      async () => {},
      async () => {},
      async () => {},
      async () => {},
      async () => {}, // waits are 5 s by now
      () => w.broker.appendLogs(id, token, [line("later"), line("more")]),
      async () => {}, // back to 500 ms after lines
      () => w.broker.complete(id, token, null),
    ];
    const c = capture();
    const how = await followLogs(w.conveyor, id, { json: false }, c.io, {
      sleep: async (ms) => {
        waits.push(ms);
        await script.shift()?.();
      },
    });
    expect(how).toBe("complete");
    expect(c.out.map((l) => l.split("  ").at(-1))).toEqual(["before", "later", "more"]);
    expect(waits).toEqual([500, 500, 1000, 2000, 4000, 5000, 5000, 500, 500]);
    expect(FOLLOW_POLL).toEqual({ firstMs: 500, maxMs: 5000 });
  });

  it("following a finished job, or one with more than a page waiting: no wait at all; a job already pruned says so", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    for (const half of [0, 600]) await w.broker.appendLogs(id, token, Array.from({ length: 600 }, (_, i) => line(`m${half + i}`)));
    await w.broker.complete(id, token, null);
    const sleep = vi.fn(async () => {});
    const c = capture();
    expect(await followLogs(w.conveyor, id, { json: true }, c.io, { sleep })).toBe("complete");
    expect(c.out).toHaveLength(1200);
    expect(sleep).not.toHaveBeenCalled();
    // Pruned by retention: nothing printed, a note on stderr, complete.
    await w.conveyor.store.pruneJobLogs(T + 10 ** 9, T + 99, { jobs: 10, lines: 10_000 });
    const p = capture();
    expect(await followLogs(w.conveyor, id, { json: false }, p.io, { sleep })).toBe("complete");
    expect(p.out).toEqual([]);
    expect(p.err).toEqual([`(1200 lines of attempt 1 removed by retention at ${iso(T + 99)})`]);
    const q = capture();
    await printLogs(w.conveyor, id, { json: true }, q.io);
    expect([q.out, q.err]).toEqual([[], [`(1200 lines of attempt 1 removed by retention at ${iso(T + 99)})`]]);
  });

  it("--attempt: following an attempt stops once it is over, while the job goes on", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    await w.broker.appendLogs(id, token, [line("first")]);
    const c = capture();
    const how = await followLogs(w.conveyor, id, { json: false, attempt: 1 }, c.io, { sleep: async () => void (await w.broker.fail(id, token, new Error("boom"))) });
    expect(how).toBe("complete");
    expect((await w.conveyor.getJob(id)).state).toBe("delayed");
  });

  it("stops when told (Ctrl-C): the wait ends at once", async () => {
    const w = await world(h);
    const { id } = await w.running();
    const stop = new AbortController();
    const c = capture();
    let waited = 0;
    const following = followLogs(w.conveyor, id, { json: false }, c.io, {
      signal: stop.signal,
      poll: { firstMs: 60_000, maxMs: 60_000 },
      sleep: (ms, signal) =>
        new Promise<void>((resolve) => {
          waited++;
          const t = setTimeout(resolve, ms);
          signal!.addEventListener("abort", () => (clearTimeout(t), resolve()), { once: true });
        }),
    });
    await vi.waitFor(() => expect(waited).toBe(1));
    stop.abort();
    expect(await following).toBe("stopped");
  });

  it("the summary: readable, or (--json) as GET /v1/jobs/:id/logs/summary shows it", async () => {
    const w = await world(h);
    const { id, token } = await w.running();
    await w.broker.appendLogs(id, token, [line("a"), line("b", "warn"), line("c", "error", { message: "x".repeat(9000) })]);
    const text = capture();
    await printSummary(w.conveyor, id, false, text.io);
    expect(text.out[0]!.split("\n").slice(0, 4)).toEqual([
      `job ${id} (active)`,
      "lines: 2 kept (debug 0, info 1, warn 1, error 0), 130 B; 1 dropped",
      `first line: ${iso(T)}   last line: ${iso(T)}`,
      "caps: line 8.0 KiB; attempt 130 B of 1.0 MiB; job 130 B of 4.0 MiB; tenant 130 B of 1.0 GiB",
    ]);
    expect(text.out[0]).toMatch(/ATTEMPT\s+JOBATTEMPT\s+STARTEDAT\s+LINES\s+LEVELS\s+BYTES\s+DROPPED\s+PRUNEDAT\n1\s+1\s+\S+\s+2\s+0\/1\/1\/0\s+130 B\s+1\s+-/);
    const json = capture();
    await printSummary(w.conveyor, id, true, json.io);
    expect(JSON.parse(json.out[0]!)).toMatchObject({ jobId: id, lines: 2, dropped: 1, pruned: null, levels: { info: 1, warn: 1 }, caps: { job: { usedBytes: 130 } } });
    // The tenant's own caps where it set them, as the route shows them.
    await h.store.setTenantJobLogCaps(w.conveyor.tenant, { jobBytes: 100_000 }, T);
    const own = capture();
    await printSummary(w.conveyor, id, true, own.io);
    expect(JSON.parse(own.out[0]!).caps).toMatchObject({ line: { limitBytes: 8192 }, job: { limitBytes: 100_000, usedBytes: 130 } });
    await w.broker.complete(id, token, null);
    await w.conveyor.store.pruneJobLogs(T + 10 ** 9, T + 5, { jobs: 10, lines: 100 });
    const pruned = capture();
    await printSummary(w.conveyor, id, false, pruned.io);
    expect(pruned.out[0]).toContain(`pruned: 2 lines (130 B) of attempt 1, at ${iso(T + 5)}`);
    expect(pruned.out[0]).toContain("lines: 0 kept");
  });

  it("a job that doesn't exist (or is another tenant's) is an error", async () => {
    const w = await world(h);
    await expect(printLogs(w.conveyor, "no-such-job", { json: false }, capture().io)).rejects.toThrow("job no-such-job not found");
    await expect(followLogs(w.conveyor, "no-such-job", { json: false }, capture().io)).rejects.toThrow("job no-such-job not found");
    await expect(printSummary(w.conveyor, "no-such-job", false, capture().io)).rejects.toThrow("job no-such-job not found");
  });

  it("renders a line the same whatever its level's width", () => {
    expect(render({ jobId: "j", seq: 12, attempt: 3, level: "info", message: "m", fields: null, at: T, bytes: 65 }, false)).toBe(`${iso(T)}  INFO   a3 #12  m`);
  });
});

describe("conveyor logs, logs --follow, logs-summary (main, on a SQLite file)", () => {
  let tmp: ReturnType<typeof tempDir>;
  let db: string;
  let store: SqliteStore;
  let broker: Broker;
  let conveyor: Conveyor;

  beforeEach(async () => {
    vi.stubEnv("CONVEYOR_DB", "");
    vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
    vi.stubEnv("CONVEYOR_DATABASE_URL", "");
    vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
    tmp = tempDir();
    db = tmp.file();
    store = new SqliteStore(db);
    conveyor = new Conveyor({ store });
    await conveyor.init();
    broker = new Broker(conveyor);
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await store.close();
    tmp.cleanup();
  });

  async function cli(...args: string[]) {
    const out: string[] = [];
    const err: string[] = [];
    const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
    const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
    try {
      const code = await main([...args, "--db", db]);
      return { code, stdout: out.join(""), stderr: err.join("") };
    } finally {
      o.mockRestore();
      e.mockRestore();
    }
  }

  async function running() {
    const job = await conveyor.enqueue({ queue: "q", name: "x" });
    const lease = (await broker.claim(["q"], "w"))!;
    return { id: job.id, token: lease.token };
  }

  it("logs <id>: the lines; --json: NDJSON; --attempt, --min-level and --limit", async () => {
    const { id, token } = await running();
    await broker.appendLogs(id, token, [line("one"), line("two", "warn", { fields: { k: "v" } }), line("three", "error")]);
    const text = await cli("logs", id);
    expect(text.code).toBe(0);
    expect(text.stdout.trimEnd().split("\n").map((l) => l.slice(26))).toEqual(["INFO   a1 #1  one", "WARN   a1 #2  two  k=v", "ERROR  a1 #3  three"]);
    const json = await cli("logs", id, "--json", "--min-level", "warn", "--attempt", "1");
    expect(json.stdout.trimEnd().split("\n").map((l) => JSON.parse(l).message)).toEqual(["two", "three"]);
    expect((await cli("logs", id, "--limit", "1")).stdout.trimEnd().split("\n")).toHaveLength(1);
    expect((await cli("logs", id, "--attempt", "2")).stdout).toBe("");
  });

  it.each([
    [["--min-level", "loud"], 'error: --min-level must be one of debug, info, warn, error, got "loud"'],
    [["--attempt", "0"], 'error: --attempt must be a positive integer, got "0"'],
    [["--attempt", "x"], 'error: --attempt must be a positive integer, got "x"'],
    [["--limit", "0"], 'error: --limit must be a positive integer, got "0"'],
    // Plain numbers only, as the HTTP route's query (one parser: parseJobLogFilters).
    [["--attempt", "01"], 'error: --attempt must be a positive integer, got "01"'],
    [["--attempt", " 2"], 'error: --attempt must be a positive integer, got " 2"'],
    [["--limit", "1e2"], 'error: --limit must be a positive integer, got "1e2"'],
    [["--follow", "--limit", "5"], "error: --limit doesn't apply to --follow: it prints every line until the log is complete"],
  ])("refuses %j", async (flags, message) => {
    const { id } = await running();
    const res = await cli("logs", id, ...flags);
    expect(res.code).toBe(1);
    expect(res.stderr).toContain(message);
  });

  it("a job that doesn't exist: exit 1 with a message", async () => {
    for (const cmd of [["logs"], ["logs", "--follow"], ["logs-summary"]]) {
      const res = await cli(cmd[0]!, "no-such-job", ...cmd.slice(1));
      expect({ code: res.code, stderr: res.stderr }).toEqual({ code: 1, stderr: "error: job no-such-job not found\n" });
    }
    expect((await cli("logs")).stderr).toContain("error: job id is required");
  });

  it("logs --follow prints lines as another process writes them, and exits 0 by itself once the job completes", async () => {
    const { id, token } = await running();
    await broker.appendLogs(id, token, [line("first")]);
    const following = cli("logs", id, "--follow");
    await new Promise((r) => setTimeout(r, 100));
    await broker.appendLogs(id, token, [line("second")]);
    await new Promise((r) => setTimeout(r, 600));
    await broker.appendLogs(id, token, [line("third")]);
    await broker.complete(id, token, null);
    const res = await following;
    expect(res.code).toBe(0);
    expect(res.stdout.trimEnd().split("\n").map((l) => l.split("  ").at(-1))).toEqual(["first", "second", "third"]);
  }, 20_000);

  it("logs-summary: text and --json", async () => {
    const { id, token } = await running();
    await broker.appendLogs(id, token, [line("a"), line("b", "error")]);
    const text = await cli("logs-summary", id);
    expect(text.stdout).toContain(`job ${id} (active)`);
    expect(text.stdout).toContain("lines: 2 kept (debug 0, info 1, warn 0, error 1), 130 B; 0 dropped");
    const json = JSON.parse((await cli("logs-summary", id, "--json")).stdout);
    expect(json).toMatchObject({ jobId: id, jobState: "active", lines: 2, levels: { info: 1, error: 1 }, pruned: null });
  });

  it("--tenant: a job of another tenant isn't found", async () => {
    const { id, token } = await running();
    await broker.appendLogs(id, token, [line("secret")]);
    await store.insertTenant({ id: "acme" as never, name: "acme", status: "active", createdAt: T, updatedAt: T });
    const res = await cli("logs", id, "--tenant", "acme");
    expect({ code: res.code, stderr: res.stderr }).toEqual({ code: 1, stderr: `error: job ${id} not found\n` });
  });

  it("logs --follow in a real process: Ctrl-C stops it, with exit code 130", async () => {
    const { id, token } = await running();
    await broker.appendLogs(id, token, [line("before the signal")]);
    const cliFile = fileURLToPath(new URL("../../src/cli/index.ts", import.meta.url));
    const env = { ...process.env };
    for (const k of Object.keys(env)) if (k.startsWith("CONVEYOR_")) delete env[k];
    const child = spawn(process.execPath, ["--import", "tsx", cliFile, "logs", id, "--follow", "--db", db], { env, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    child.stdout!.on("data", (c) => (stdout += c));
    const exited = new Promise<number | null>((resolve) => child.on("exit", (code) => resolve(code)));
    try {
      await vi.waitFor(() => expect(stdout).toContain("before the signal"), { timeout: 15_000, interval: 50 });
      child.kill("SIGINT");
      expect(await exited).toBe(130);
    } finally {
      if (child.exitCode === null) child.kill("SIGKILL");
    }
    // The job is still running: nothing about it changed.
    expect((await conveyor.getJob(id)).state).toBe("active");
  }, 30_000);
});

// (So the default tenant stays the one every command above works in.)
void DEFAULT_TENANT;
