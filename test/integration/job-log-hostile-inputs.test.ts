// The same hostile inputs through every way into, and out of, a job's log, which must agree:
// - a line: the library's append (Broker.appendLogs, the store's check), POST /v1/jobs/:id/logs,
//   and an import of an export carrying it take the same lines and refuse the same ones;
// - a handler's ctx.log (in process, and in a worker over HTTP): whatever it is given, it never
//   throws, stores only lines every check above takes, and counts every line it didn't store;
// - the read filters: GET /v1/jobs/:id/logs and `conveyor logs` take and refuse the same text,
//   and what they take the library takes.
import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { main } from "../../src/cli/index.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ValidationError } from "../../src/core/errors.js";
import { checkJobLogLine, type JobLogInput } from "../../src/core/job-logs.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { exportSqlite, importPostgres } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { HttpLeaseSource } from "../../src/worker/http-lease-source.js";
import { Worker } from "../../src/worker/worker.js";
import { memoryLogger, tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { startApi, type Api } from "./api-harness.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

/** A line as the library takes it (at in ms), whatever its parts are. */
type RawLine = { level?: unknown; message?: unknown; fields?: unknown; at?: unknown };

const manyFields = (n: number) => Object.fromEntries(Array.from({ length: n }, (_, i) => [`f${i}`, i]));

/** Hostile lines, and whether every way in must take them. */
const LINES: [string, RawLine, boolean][] = [
  ["a plain line", { level: "info", message: "ok" }, true],
  ["an empty message", { level: "debug", message: "" }, true],
  ["NUL in the message (stored as U+FFFD)", { level: "info", message: "a\u0000b" }, true],
  ["control characters and escapes", { level: "warn", message: "\u001b[31mred\u001b[0m\r\n\t\u2028" }, true],
  ["emoji and combining marks", { level: "error", message: "💥 é\u0301 \ud83d\ude00" }, true],
  ["a lone surrogate", { level: "info", message: "\ud800" }, true],
  ["fields: null", { level: "info", message: "m", fields: null }, true],
  ["fields: {} (stored as none)", { level: "info", message: "m", fields: {} }, true],
  ["16 fields, the most", { level: "info", message: "m", fields: manyFields(16) }, true],
  ["a 64-character field name", { level: "info", message: "m", fields: { ["a".repeat(64)]: 1 } }, true],
  ["a field named __proto__", { level: "info", message: "m", fields: JSON.parse('{"__proto__": "x", "constructor": 1}') }, true],
  ["scalars of every kind", { level: "info", message: "m", fields: { s: "", n: -0.5, big: 1e300, t: true, f: false, z: null } }, true],
  ["NUL in a field's value", { level: "info", message: "m", fields: { v: "a\u0000b" } }, true],
  ["time 0", { level: "info", message: "m", at: 0 }, true],
  ["an unknown level", { level: "fatal", message: "m" }, false],
  ["a level in capitals", { level: "INFO", message: "m" }, false],
  ["no level", { message: "m" }, false],
  ["a number as the level", { level: 1, message: "m" }, false],
  ["no message", { level: "info" }, false],
  ["a number as the message", { level: "info", message: 5 }, false],
  ["null as the message", { level: "info", message: null }, false],
  ["an object as the message", { level: "info", message: { text: "m" } }, false],
  ["fields as an array", { level: "info", message: "m", fields: [1, 2] }, false],
  ["fields as a string", { level: "info", message: "m", fields: "a=1" }, false],
  ["a nested field", { level: "info", message: "m", fields: { a: { b: 1 } } }, false],
  ["an array field", { level: "info", message: "m", fields: { a: [1] } }, false],
  ["17 fields", { level: "info", message: "m", fields: manyFields(17) }, false],
  ["a field name starting with a digit", { level: "info", message: "m", fields: { "1x": 1 } }, false],
  ["a field name with a space", { level: "info", message: "m", fields: { "a b": 1 } }, false],
  ["an empty field name", { level: "info", message: "m", fields: { "": 1 } }, false],
  ["a 65-character field name", { level: "info", message: "m", fields: { ["a".repeat(65)]: 1 } }, false],
  ["a negative time", { level: "info", message: "m", at: -1 }, false],
  ["a fractional time", { level: "info", message: "m", at: 1.5 }, false],
  ["a time past the safe integers", { level: "info", message: "m", at: 2 ** 53 }, false],
];

/** The library's line: its `at`, or T. */
const libraryLine = (raw: RawLine) => ({ ...raw, at: "at" in raw ? raw.at : T }) as JobLogInput;
/** The same line over HTTP: `at` as ISO-8601. */
const httpLine = (raw: RawLine) => ({ ...raw, at: new Date("at" in raw ? (raw.at as number) : T).toISOString() });

describe("one line, three ways in: the library's append, POST /v1/jobs/:id/logs, and an import", () => {
  let api: Api;
  let n = 0;
  beforeAll(async () => {
    api = await startApi({ tokens: { worker: ["workers"] } });
  });
  afterAll(async () => {
    await api.close();
  });
  const leased = async () => {
    const queue = `q${++n}`;
    const job = await api.conveyor.enqueue({ queue, name: "x" });
    const lease = (await api.broker.claim([queue], "w"))!;
    return { id: job.id, token: lease.token };
  };

  it.each(LINES)("%s", async (_what, raw, valid) => {
    const lib = await leased();
    const library = await api.broker.appendLogs(lib.id, lib.token, [libraryLine(raw)]).then(
      () => "taken",
      (err: unknown) => (err instanceof ValidationError ? "refused" : `threw ${String(err)}`),
    );
    // A negative, fractional or huge time has no ISO-8601 form for HTTP to say (its own time
    // checks are in api-job-log-writes.test.ts): those cases are the library's and the import's.
    if ("at" in raw && !(Number.isSafeInteger(raw.at) && (raw.at as number) >= 0)) {
      expect(library).toBe(valid ? "taken" : "refused");
      return;
    }
    const http = await leased();
    const res = await api.req("POST", `/v1/jobs/${http.id}/logs`, { as: "worker", body: { leaseToken: http.token, lines: [httpLine(raw)] } });
    const overHttp = res.status === 200 ? "taken" : res.status === 400 ? "refused" : `status ${res.status}`;
    expect({ library, overHttp }).toEqual({ library: valid ? "taken" : "refused", overHttp: valid ? "taken" : "refused" });
    if (valid) {
      // Both stored the same line.
      const [a] = (await api.store.listJobLogs(lib.id))!.items;
      const [b] = (await api.store.listJobLogs(http.id))!.items;
      expect({ ...b!, jobId: a!.jobId }).toEqual(a);
      expect(() => checkJobLogLine(a! as JobLogInput)).not.toThrow();
    } else {
      expect((await api.store.listJobLogs(lib.id))!.items).toEqual([]);
      expect((await api.store.listJobLogs(http.id))!.items).toEqual([]);
    }
  });

  describe("an import", () => {
    let tmp: ReturnType<typeof tempDir>;
    let exported: string;
    let pg: Awaited<ReturnType<typeof createPGlite>>;
    let target: PostgresStore;
    let schemas = 0;
    beforeAll(async () => {
      // A source whose one job stored every line the library takes (so the file has them as stored).
      tmp = tempDir();
      const file = tmp.file();
      const store = new SqliteStore(file);
      const conveyor = new Conveyor({ store, clock: new ManualClock(T) });
      await conveyor.init();
      const broker = new Broker(conveyor);
      const job = await conveyor.enqueue({ queue: "q", name: "x" });
      const lease = (await broker.claim(["q"], "w"))!;
      await broker.appendLogs(job.id, lease.token, LINES.filter(([, , valid]) => valid).map(([, raw]) => libraryLine(raw)));
      await store.close();
      const db = new DatabaseSync(file, { readOnly: true });
      const out = new PassThrough();
      const chunks: Buffer[] = [];
      out.on("data", (c) => chunks.push(c));
      await exportSqlite(db, out);
      db.close();
      exported = Buffer.concat(chunks).toString("utf8");
      pg = await createPGlite();
      target = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "verify" });
      await target.migrate();
    }, 120_000);
    afterAll(async () => {
      await pg.close();
      tmp.cleanup();
    });

    it("takes a file with every line the library stored", async () => {
      const fresh = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `imp${++schemas}` });
      const report = await importPostgres(fresh, Readable.from([exported]));
      expect(report.ok).toBe(true);
      expect(report.tables.find((t) => t.table === "job_logs")!.target.rows).toBe(LINES.filter(([, , valid]) => valid).length);
    });

    /** The export with its first line replaced by `raw` as a row (job_id, seq, attempt, at, level, message, fields, bytes), checksums made to match. */
    const withLine = (raw: RawLine) => {
      const lines = exported.trimEnd().split("\n");
      const footer = JSON.parse(lines.pop()!);
      const hash = createHash("sha256");
      let rows = 0;
      const out = lines.map((l) => {
        const parsed = JSON.parse(l);
        if (parsed.t !== "job_logs") return l;
        const r = parsed.r as unknown[];
        if (r[1] === 1) {
          const fields = raw.fields === undefined || raw.fields === null ? null : JSON.stringify(raw.fields);
          r.splice(3, 4, "at" in raw ? raw.at : T, raw.level ?? null, raw.message ?? null, fields);
        }
        rows++;
        hash.update(JSON.stringify(r) + "\n");
        return JSON.stringify({ t: "job_logs", r });
      });
      footer.tables.job_logs = { rows, checksum: hash.digest("hex") };
      return [...out, JSON.stringify(footer)].join("\n") + "\n";
    };
    const LINE_REFUSED = /is not a line an append would store/;

    it.each(LINES.filter(([, , valid]) => !valid))("refuses a file carrying what the library refuses: %s", async (_what, raw) => {
      // (A level or message the schema can't hold would fail anyway; the check names the line first.)
      await expect(importPostgres(target, Readable.from([withLine(raw)]), { verifyOnly: true })).rejects.toThrow(LINE_REFUSED);
    });

    it("refuses what no append stores, though the library takes its input: a NUL (stored as U+FFFD), empty fields (stored as none)", async () => {
      for (const raw of [
        { level: "info", message: "a\u0000b" },
        { level: "info", message: "m", fields: {} },
      ]) {
        await expect(importPostgres(target, Readable.from([withLine(raw)]), { verifyOnly: true })).rejects.toThrow(LINE_REFUSED);
      }
      // A file changed only in ways an append could have stored gets past the line check (and is then refused for its checksums against this target).
      await expect(importPostgres(target, Readable.from([withLine({ level: "warn", message: "m", fields: { a: 1 } })]), { verifyOnly: true })).rejects.not.toThrow(LINE_REFUSED);
    });
  });
});

describe("ctx.log, whatever a handler gives it", () => {
  const circular: Record<string, unknown> = { a: 1 };
  circular.self = circular;
  const throwing = {
    get boom() {
      throw new Error("getter");
    },
  };
  /** Calls of ctx.log.info / warn... with hostile messages and fields: none may throw. */
  const CALLS: [unknown, unknown][] = [
    ...LINES.map(([, raw]) => [raw.message, raw.fields] as [unknown, unknown]),
    [undefined, undefined],
    [Symbol("s"), { s: Symbol("v") }],
    [10n, { big: 10n }],
    [{ toString: () => "custom" }, { fn: () => 1 }],
    [
      {
        toString() {
          throw new Error("no");
        },
      },
      null,
    ],
    ["circular fields", circular],
    ["a throwing getter", throwing],
    ["not finite", { nan: Number.NaN, inf: Number.POSITIVE_INFINITY }],
    ["x".repeat(100_000), { long: "y".repeat(100) }],
    ["fields too big for the line cap", { v: "z".repeat(20_000) }],
  ];

  async function run(worker: (registry: HandlerRegistry) => Promise<{ stop(): Promise<void> }>, api: Api) {
    const threw: unknown[] = [];
    const registry = new HandlerRegistry().register("hostile", async (ctx) => {
      const levels = ["debug", "info", "warn", "error"] as const;
      CALLS.forEach(([message, fields], i) => {
        try {
          (ctx.log[levels[i % 4]!] as (m: unknown, f?: unknown) => void)(message, fields);
        } catch (err) {
          threw.push(err);
        }
      });
      try {
        (ctx.log as unknown as (m: unknown) => void)("the plain call");
      } catch (err) {
        threw.push(err);
      }
    });
    const w = await worker(registry);
    try {
      const job = await api.conveyor.enqueue({ queue: "q", name: "hostile" });
      await vi.waitFor(async () => expect((await api.conveyor.getJob(job.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
      const lines = (await api.store.listJobLogs(job.id, { limit: 500 }))!.items;
      const [attempt] = (await api.store.listJobLogAttempts(job.id))!;
      return { threw, lines, attempt: attempt! };
    } finally {
      await w.stop();
    }
  }

  it.each(["in process", "over HTTP"] as const)("%s: never throws, stores only lines every check takes, counts every line it didn't store", async (how) => {
    const api = await startApi({ tokens: { worker: ["workers", "jobs:read"] } });
    try {
      const { logger } = memoryLogger("error");
      const { threw, lines, attempt } = await run(async (registry) => {
        const opts = { queues: ["q"], handlers: registry, pollMs: 5, maxPollMs: 20, jobLogs: { flushMs: 10 } };
        const w = how === "in process" ? new Worker(api.broker, opts) : new Worker(new HttpLeaseSource({ url: api.base, token: api.secrets.worker, logger }), opts);
        w.start();
        return w;
      }, api);
      expect(threw).toEqual([]);
      for (const l of lines) expect(() => checkJobLogLine(l as JobLogInput)).not.toThrow();
      // Every call is a line stored or a line counted.
      expect(attempt.lines + attempt.dropped).toBe(CALLS.length + 1);
      // Dropped by the writer: the line whose fields alone are past the line cap, and the one whose
      // fields threw when read (a getter).
      expect(attempt.dropped).toBe(2);
      expect(lines.find((l) => l.message === "circular fields")!.fields).toEqual({ a: 1, self: "[object Object]" });
      // A field named __proto__ is kept as a field, as every other way in keeps it.
      expect(lines.find((l) => l.fields !== null && Object.hasOwn(l.fields, "constructor"))!.fields).toEqual(JSON.parse('{"__proto__": "x", "constructor": 1}'));
      expect(lines.at(-1)!.message).toBe("the plain call");
    } finally {
      await api.close();
    }
  });
});

describe("the read filters as text: GET /v1/jobs/:id/logs and `conveyor logs` take and refuse the same", () => {
  const TEXT: [string, string, boolean][] = [
    ["attempt", "1", true],
    ["attempt", "12", true],
    ["attempt", "999999999999999", true],
    ["attempt", "0", false],
    ["attempt", "-1", false],
    ["attempt", "01", false],
    ["attempt", " 1", false],
    ["attempt", "1 ", false],
    ["attempt", "+1", false],
    ["attempt", "1.0", false],
    ["attempt", "1e2", false],
    ["attempt", "0x1", false],
    ["attempt", "1000000000000000", false],
    ["attempt", "١", false],
    ["attempt", "", false],
    ["limit", "1", true],
    ["limit", "100000", true],
    ["limit", "1e2", false],
    ["limit", "0", false],
    ["limit", "10.5", false],
    ["limit", "Infinity", false],
    ["limit", "", false],
    ["minLevel", "debug", true],
    ["minLevel", "error", true],
    ["minLevel", "ERROR", false],
    ["minLevel", " warn", false],
    ["minLevel", "warning", false],
    ["minLevel", "", false],
  ];
  const FLAG: Record<string, string> = { attempt: "--attempt", limit: "--limit", minLevel: "--min-level" };

  let api: Api;
  let httpJob: string;
  let tmp: ReturnType<typeof tempDir>;
  let db: string;
  let cliJob: string;
  let local: Conveyor;
  let localStore: SqliteStore;
  beforeAll(async () => {
    // The CLI reads its settings from the environment: none of the test run's.
    vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
    vi.stubEnv("CONVEYOR_DATABASE_URL", "");
    vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
    api = await startApi({ tokens: { reader: ["jobs:read"] }, config: { jobLogReadsPerSecond: 1_000_000 } });
    httpJob = (await api.conveyor.enqueue({ queue: "q", name: "x" })).id;
    tmp = tempDir();
    db = tmp.file();
    localStore = new SqliteStore(db);
    local = new Conveyor({ store: localStore });
    await local.init();
    cliJob = (await local.enqueue({ queue: "q", name: "x" })).id;
  });
  afterAll(async () => {
    await api.close();
    await localStore.close();
    tmp.cleanup();
    vi.unstubAllEnvs();
  });

  async function cli(...args: string[]) {
    const err: string[] = [];
    const o = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
    try {
      return { code: await main([...args, "--db", db]), stderr: err.join("") };
    } finally {
      o.mockRestore();
      e.mockRestore();
    }
  }

  it.each(TEXT)("%s=%j", async (name, text, valid) => {
    const res = await api.req("GET", `/v1/jobs/${httpJob}/logs?${name}=${encodeURIComponent(text)}`, { as: "reader" });
    const viaCli = await cli("logs", cliJob, `${FLAG[name]}=${text}`);
    expect({ http: res.status, cli: viaCli.code }).toEqual(valid ? { http: 200, cli: 0 } : { http: 400, cli: 1 });
    if (!valid) {
      expect(res.body.error.message).toBe(`${name} must be ${name === "minLevel" ? "one of debug, info, warn, error" : "a positive integer"}, got ${JSON.stringify(text)}`);
      expect(viaCli.stderr.split("\n")[0]).toBe(`error: ${FLAG[name]} must be ${name === "minLevel" ? "one of debug, info, warn, error" : "a positive integer"}, got ${JSON.stringify(text)}`);
    } else {
      // What they take, the library takes.
      const value = name === "minLevel" ? text : Number(text);
      await expect(api.conveyor.jobLogs(httpJob, { [name]: value })).resolves.toBeDefined();
    }
  });

  it.each([
    ["attempt", 0],
    ["attempt", -1],
    ["attempt", 1.5],
    ["attempt", Number.NaN],
    ["attempt", 2 ** 53],
    ["limit", 0],
    ["limit", 2.5],
    ["limit", Number.POSITIVE_INFINITY],
    ["minLevel", "INFO"],
    ["minLevel", ""],
  ])("the library refuses %s=%s, which has no text either takes", async (name, value) => {
    await expect(api.conveyor.jobLogs(httpJob, { [name]: value })).rejects.toBeInstanceOf(ValidationError);
  });
});
