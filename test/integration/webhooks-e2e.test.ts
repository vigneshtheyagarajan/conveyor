// Webhooks end to end with the real binary (was KB-23): `serve` and `conveyor worker` as separate
// processes, a local receiver, on SQLite and (with CONVEYOR_TEST_DATABASE_URL) PostgreSQL.
//
// A job enqueued by the CLI and completed by a `conveyor worker` process produces exactly one
// signed delivery. `serve` is needed: webhooks are delivered by `serve` only (workers record the
// events; serve reads them from the event log, fans them out and sends them), so that only serve
// needs network access to the receivers and several serves never send one delivery twice.
//
// beforeAll compiles the package (as `npm run build` does) into a temp directory.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { symlinkSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { EVENT_ID_HEADER } from "../../src/webhooks/dispatcher.js";
import { SIGNATURE_HEADER, verify } from "../../src/webhooks/signing.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const ROOT = fileURLToPath(new URL("../..", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../fixtures/cli-handlers.mjs", import.meta.url));
const run = promisify(execFile);

let build: ReturnType<typeof tempDir>;
let bin: string;

beforeAll(async () => {
  build = tempDir("conveyor-build-");
  const tsc = createRequire(import.meta.url).resolve("typescript/bin/tsc");
  await run(process.execPath, [tsc, "-p", join(ROOT, "tsconfig.build.json"), "--outDir", join(build.dir, "dist")], { cwd: ROOT });
  // As when installed: the package's dependencies (here pg) resolve from its node_modules.
  symlinkSync(join(ROOT, "node_modules"), join(build.dir, "node_modules"));
  bin = join(build.dir, "dist", "cli", "index.js");
}, 120_000);

afterAll(() => build.cleanup());

interface Received {
  headers: IncomingMessage["headers"];
  body: string;
  /** Whether the receiver answered it 2xx. */
  acknowledged: boolean;
}

/** A local webhook receiver: `answer` decides each request's fate (a status, or "hold": never answer). */
async function receiver(answer: (n: number) => number | "hold") {
  const received: Received[] = [];
  const held: ServerResponse[] = [];
  let arrived: (() => void)[] = [];
  const server: Server = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      const fate = answer(received.length + 1);
      const r: Received = { headers: req.headers, body, acknowledged: false };
      received.push(r);
      if (fate === "hold") held.push(res);
      else {
        r.acknowledged = fate >= 200 && fate < 300;
        res.writeHead(fate).end();
      }
      for (const a of arrived.splice(0)) a();
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const url = `http://127.0.0.1:${(server.address() as { port: number }).port}/hook`;
  return {
    url,
    received,
    /** Wait until `n` requests have arrived. */
    async waitFor(n: number, ms = 20_000) {
      const deadline = Date.now() + ms;
      while (received.length < n) {
        if (Date.now() > deadline) throw new Error(`only ${received.length} of ${n} webhook requests arrived`);
        await new Promise<void>((r) => {
          arrived.push(r);
          setTimeout(r, 100);
        });
      }
    },
    close: () => {
      for (const res of held) res.destroy();
      arrived = [];
      return new Promise<void>((r) => server.close(() => r()));
    },
  };
}

const backends: { name: string; env(): Promise<{ env: NodeJS.ProcessEnv; args: string[]; cleanup(): Promise<void> }> }[] = [
  {
    name: "SQLite",
    env: async () => {
      const tmp = tempDir();
      return { env: {}, args: ["--db", tmp.file()], cleanup: async () => tmp.cleanup() };
    },
  },
];
if (TEST_DATABASE_URL) {
  backends.push({
    name: "PostgreSQL",
    env: async () => {
      const schema = testSchema("hooks");
      return {
        env: { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema },
        args: [],
        cleanup: async () => {
          const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
          await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
          await admin.close();
        },
      };
    },
  });
}

describe.each(backends)("webhooks end to end on $name (was KB-23)", ({ env: backendEnv }) => {
  let backend: Awaited<ReturnType<(typeof backends)[number]["env"]>>;
  const children: ChildProcess[] = [];

  /** The bearer token of the default tenant, made with the CLI (the API refuses every request until one exists). */
  let token = "";

  beforeEach(async () => {
    backend = await backendEnv();
    token = "";
  });

  afterEach(async () => {
    for (const c of children.splice(0)) if (c.exitCode === null && c.signalCode === null) c.kill("SIGKILL");
    await backend.cleanup();
  });

  /** Settings for every process: fast polling, quick retries, short webhook timeout (lease 3 s). */
  const env = (over: NodeJS.ProcessEnv = {}) => {
    const e: NodeJS.ProcessEnv = {
      ...process.env,
      CONVEYOR_LOG_LEVEL: "info",
      CONVEYOR_EVENT_POLL_MS: "50",
      CONVEYOR_WEBHOOK_RETRY_BASE_MS: "100",
      CONVEYOR_WEBHOOK_TIMEOUT_MS: "1000",
      CONVEYOR_WEBHOOK_ALLOW_PRIVATE: "true", // the receiver is on 127.0.0.1
      ...backend.env,
      ...over,
    };
    for (const k of ["CONVEYOR_DB", "CONVEYOR_PORT", "CONVEYOR_HOST"]) delete e[k];
    return e;
  };

  function start(args: string[]) {
    const child = spawn(process.execPath, [bin, ...args, ...backend.args], { env: env(), stdio: ["ignore", "pipe", "pipe"] });
    children.push(child);
    let stderr = "";
    child.stderr!.on("data", (c) => (stderr += c));
    const exited = new Promise<number | null>((resolve) => child.on("exit", (code) => resolve(code)));
    return {
      child,
      exited,
      /** The first JSON log line whose msg is `msg`. */
      async logLine(msg: string, ms = 20_000): Promise<Record<string, unknown>> {
        const deadline = Date.now() + ms;
        for (;;) {
          for (const l of stderr.split("\n")) {
            if (!l.startsWith("{")) continue;
            const rec = JSON.parse(l) as Record<string, unknown>;
            if (rec.msg === msg) return rec;
          }
          if (Date.now() > deadline || child.exitCode !== null) throw new Error(`no "${msg}" log line:\n${stderr}`);
          await new Promise((r) => setTimeout(r, 20));
        }
      },
    };
  }

  const cli = async (args: string[]) => (await run(process.execPath, [bin, ...args, ...backend.args], { env: env() })).stdout;

  async function serve() {
    if (!token) {
      const made = await cli(["tokens", "create", "e2e", "--scopes", "jobs:read,jobs:write,workers,metrics,admin", "--json"]);
      token = (JSON.parse(made) as { secret: string }).secret;
    }
    const s = start(["serve", "--port", "0"]);
    const { url } = (await s.logLine("conveyor listening")) as { url: string };
    return { ...s, url };
  }

  async function api(base: string, method: string, path: string, body?: unknown) {
    const res = await fetch(`${base}${path}`, { method, headers: { "content-type": "application/json", authorization: `Bearer ${token}` }, body: body === undefined ? undefined : JSON.stringify(body) });
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    return { status: res.status, body: (res.status === 204 ? undefined : await res.json()) as any };
  }

  /** A webhook for job.completed, a job enqueued by the CLI, and a `conveyor worker` that runs it. */
  async function jobCompletedByACliWorker(base: string, hookUrl: string) {
    const hook = (await api(base, "POST", "/v1/webhooks", { url: hookUrl, events: ["job.completed"], secret: "whsec_test_secret_0123456789abcdef" })).body as { id: string };
    const enqueued = await cli(["enqueue", "q", "echo", "--payload", '{"n":7}', "--json"]);
    const job = JSON.parse(enqueued) as { id: string };
    const worker = start(["worker", "--handlers", HANDLERS, "--queues", "q"]);
    await worker.logLine("worker started");
    return { hook, job, worker };
  }

  function expectSigned(r: Received) {
    const header = String(r.headers[SIGNATURE_HEADER]);
    const t = Number(/t=(\d+)/.exec(header)![1]);
    expect(verify("whsec_test_secret_0123456789abcdef", r.body, header, t)).toBe(true);
  }

  it("a job completed by a CLI worker produces exactly one signed delivery, with the event's id and position", async () => {
    const rec = await receiver(() => 200);
    try {
      const s = await serve();
      const { hook, job, worker } = await jobCompletedByACliWorker(s.url, rec.url);
      await rec.waitFor(1);
      // Long enough for a second delivery to show up, if there were one.
      await new Promise((r) => setTimeout(r, 1000));
      expect(rec.received).toHaveLength(1);
      const [r] = rec.received;
      expectSigned(r!);
      const body = JSON.parse(r!.body) as { id: string; event: string; position: number; data: { id: string; state: string; result: unknown } };
      expect(body).toMatchObject({ event: "job.completed", data: { id: job.id, state: "completed", result: { echo: { n: 7 } } } });
      expect(body.position).toBeGreaterThan(0);
      expect(r!.headers[EVENT_ID_HEADER]).toBe(body.id);
      const deliveries = (await api(s.url, "GET", `/v1/webhooks/${hook.id}/deliveries`)).body.items;
      expect(deliveries).toEqual([expect.objectContaining({ status: "succeeded", attempts: 1, eventId: body.id, position: body.position })]);
      worker.child.kill("SIGTERM");
      s.child.kill("SIGTERM");
      expect(await worker.exited).toBe(0);
      expect(await s.exited).toBe(0);
    } finally {
      await rec.close();
    }
  }, 60_000);

  // Trace ids and metrics across processes: the trace given to `conveyor enqueue` reaches the
  // worker's log (another process) and the webhook request (a third), and both serves' /metrics
  // show the job and the delivery once, whichever of them folded the events.
  it("a trace given on enqueue reaches the worker's log and the webhook; every serve's /metrics counts the job once", async () => {
    const TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const rec = await receiver(() => 200);
    try {
      const a = await serve();
      const b = await serve();
      await api(a.url, "POST", "/v1/webhooks", { url: rec.url, events: ["job.completed"], secret: "whsec_test_secret_0123456789abcdef" });
      const job = JSON.parse(await cli(["enqueue", "q", "echo", "--payload", "{}", "--traceparent", TP, "--json"])) as { id: string; traceparent: string };
      expect(job.traceparent).toBe(TP);
      const worker = start(["worker", "--handlers", HANDLERS, "--queues", "q"]);
      expect(await worker.logLine("job completed")).toMatchObject({ jobId: job.id, traceparent: TP });
      await rec.waitFor(1);
      const header = String(rec.received[0]!.headers.traceparent);
      expect(header).toMatch(/^00-4bf92f3577b34da6a3ce929d0e0e4736-[0-9a-f]{16}-01$/);
      expect(header).not.toBe(TP);
      const metric = async (base: string, prefix: string) =>
        (await (await fetch(`${base}/metrics`, { headers: { authorization: `Bearer ${token}` } })).text()).split("\n").find((l) => l.startsWith(prefix));
      // Its success is recorded just after the request is answered.
      const deadline = Date.now() + 10_000;
      while (!(await metric(a.url, 'conveyor_webhook_delivery_seconds_count{queue="q"}')) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 100));
      for (const base of [a.url, b.url]) {
        expect(await metric(base, 'conveyor_jobs_enqueued_total{queue="q"}')).toBe('conveyor_jobs_enqueued_total{queue="q"} 1');
        expect(await metric(base, 'conveyor_jobs_completed_total{queue="q"}')).toBe('conveyor_jobs_completed_total{queue="q"} 1');
        expect(await metric(base, 'conveyor_job_duration_seconds_count{queue="q"}')).toBe('conveyor_job_duration_seconds_count{queue="q"} 1');
        expect(await metric(base, 'conveyor_webhook_delivery_seconds_count{queue="q"}')).toBe('conveyor_webhook_delivery_seconds_count{queue="q"} 1');
      }
    } finally {
      await rec.close();
    }
  }, 60_000);

  it("a receiver that fails twice, then succeeds: three attempts of one delivery, acknowledged once", async () => {
    const rec = await receiver((n) => (n <= 2 ? 503 : 200));
    try {
      const s = await serve();
      const { hook } = await jobCompletedByACliWorker(s.url, rec.url);
      await rec.waitFor(3);
      await new Promise((r) => setTimeout(r, 1000));
      expect(rec.received.map((r) => r.acknowledged)).toEqual([false, false, true]);
      rec.received.forEach(expectSigned);
      expect(new Set(rec.received.map((r) => r.headers[EVENT_ID_HEADER])).size).toBe(1);
      expect(new Set(rec.received.map((r) => r.headers["conveyor-delivery"])).size).toBe(1);
      const deliveries = (await api(s.url, "GET", `/v1/webhooks/${hook.id}/deliveries`)).body.items;
      expect(deliveries).toEqual([expect.objectContaining({ status: "succeeded", attempts: 3, lastStatusCode: 200 })]);
    } finally {
      await rec.close();
    }
  }, 60_000);

  it("a dispatcher killed while sending: another serve takes the delivery over once its lease expires, and it is acknowledged once", async () => {
    // The first request is held (never answered); the second is answered.
    const rec = await receiver((n) => (n === 1 ? "hold" : 200));
    try {
      const first = await serve();
      const { hook, worker } = await jobCompletedByACliWorker(first.url, rec.url);
      await rec.waitFor(1);
      // Killed mid-delivery: the request is out, its outcome never recorded.
      first.child.kill("SIGKILL");
      await first.exited;
      const second = await serve();
      // Its lease (2 x webhookTimeoutMs + 1 s = 3 s) runs out, then the second serve sends it.
      await rec.waitFor(2, 30_000);
      await new Promise((r) => setTimeout(r, 1000));
      expect(rec.received).toHaveLength(2);
      expect(rec.received.map((r) => r.acknowledged)).toEqual([false, true]);
      rec.received.forEach(expectSigned);
      // The same delivery of the same event, both times: a receiver that dedupes by event id
      // handles it once, and there is no second delivery.
      expect(new Set(rec.received.map((r) => r.headers[EVENT_ID_HEADER])).size).toBe(1);
      expect(new Set(rec.received.map((r) => r.headers["conveyor-delivery"])).size).toBe(1);
      const deliveries = (await api(second.url, "GET", `/v1/webhooks/${hook.id}/deliveries`)).body.items;
      expect(deliveries).toEqual([expect.objectContaining({ status: "succeeded", attempts: 2, lastStatusCode: 200 })]);
      worker.child.kill("SIGTERM");
      second.child.kill("SIGTERM");
      expect(await second.exited).toBe(0);
    } finally {
      await rec.close();
    }
  }, 90_000);
});
