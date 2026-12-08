// A Worker whose jobs come from a server over HTTP (HttpLeaseSource, src/worker/http-lease-source.ts):
// the same loop and handler context as in process, ctx.log included. Its lines go through the same
// JobLogWriter, written with POST /v1/jobs/:id/logs, under the tenant's caps (from the lease), in
// requests small enough for the server's body limit; a lost lease (409) ends the run's log.
import { afterEach, describe, expect, it, vi } from "vitest";
import { UnrecoverableError, RateLimitedError, LeaseLostError, NotFoundError } from "../../src/core/errors.js";
import { checkJobLogLine, type JobLogInput } from "../../src/core/job-logs.js";
import { HandlerRegistry, type JobContext } from "../../src/worker/handlers.js";
import { HttpLeaseSource, type HttpLeaseSourceOptions } from "../../src/worker/http-lease-source.js";
import { Worker } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";
import { startApi, type Api } from "./api-harness.js";

let api: Api;
let worker: Worker | undefined;
afterEach(async () => {
  await worker?.stop();
  worker = undefined;
  await api.close();
});

const FAST = { pollMs: 5, maxPollMs: 20, heartbeatMs: 50, jobLogs: { flushMs: 10 } };

async function start(handlers: HandlerRegistry, opts: { source?: Partial<HttpLeaseSourceOptions> } = {}) {
  api = await startApi({ tokens: { worker: ["workers", "jobs:read"], reader: ["jobs:read"] } });
  const { logger } = memoryLogger("warn");
  const source = new HttpLeaseSource({ url: api.base, token: api.secrets.worker, logger, ...opts.source });
  worker = new Worker(source, { queues: ["q"], handlers, ...FAST });
  worker.start();
  return source;
}

describe("a Worker over HTTP (HttpLeaseSource)", () => {
  it("runs jobs and records their results; the handler's ctx.log lines are stored with the job and its attempt", async () => {
    const seen: JobContext["job"][] = [];
    const handlers = new HandlerRegistry().register("greet", async (ctx) => {
      seen.push(ctx.job);
      ctx.log("starting", { who: (ctx.job.payload as { who: string }).who });
      ctx.log.debug("details", { n: 1, ok: true, none: null });
      await ctx.progress(0.5);
      ctx.log.warn("almost");
      return { hello: (ctx.job.payload as { who: string }).who };
    });
    await start(handlers);
    const job = await api.conveyor.enqueue({ queue: "q", name: "greet", payload: { who: "ada" } });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(job.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    expect((await api.conveyor.getJob(job.id)).result).toEqual({ hello: "ada" });
    const lines = (await api.store.listJobLogs(job.id))!.items;
    expect(lines.map((l) => [l.seq, l.attempt, l.level, l.message, l.fields])).toEqual([
      [1, 1, "info", "starting", { who: "ada" }],
      [2, 1, "debug", "details", { n: 1, ok: true, none: null }],
      [3, 1, "warn", "almost", null],
    ]);
    // The job the handler saw, from the lease's view of it.
    expect(seen[0]).toMatchObject({ id: job.id, tenantId: "default", queue: "q", name: "greet", payload: { who: "ada" }, state: "active", attempts: 1 });
    expect(typeof seen[0]!.createdAt).toBe("number");
  });

  it("failures: a thrown error retries (its lines kept, the retry's in attempt 2), an UnrecoverableError is dead at once", async () => {
    let runs = 0;
    const handlers = new HandlerRegistry()
      .register("flaky", async (ctx) => {
        runs++;
        ctx.log(`run ${runs}`);
        if (runs === 1) throw new Error("first time fails");
        return "ok";
      })
      .register("hopeless", async (ctx) => {
        ctx.log.error("giving up");
        throw new UnrecoverableError("no way");
      });
    await start(handlers);
    const flaky = await api.conveyor.enqueue({ queue: "q", name: "flaky", backoff: { type: "fixed", delayMs: 0 } });
    const hopeless = await api.conveyor.enqueue({ queue: "q", name: "hopeless", maxAttempts: 5 });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(hopeless.id)).state).toBe("dead"), { timeout: 5000, interval: 10 });
    expect((await api.conveyor.getJob(hopeless.id)).lastError).toBe("no way");
    // The retry waits until promoted (the server's clock is a manual one, and nothing promotes).
    await vi.waitFor(async () => expect((await api.conveyor.getJob(flaky.id)).state).toBe("delayed"), { timeout: 5000, interval: 10 });
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    await vi.waitFor(async () => expect((await api.conveyor.getJob(flaky.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    expect((await api.store.listJobLogs(flaky.id))!.items.map((l) => [l.attempt, l.message])).toEqual([
      [1, "run 1"],
      [2, "run 2"],
    ]);
    expect((await api.store.listJobLogs(hopeless.id))!.items.map((l) => l.message)).toEqual(["giving up"]);
  });

  it("cuts long messages to the tenant's own line cap, which the lease brings", async () => {
    const handlers = new HandlerRegistry().register("chatty", async (ctx) => {
      ctx.log("x".repeat(5000));
    });
    await start(handlers);
    await api.system.setTenantJobLogCaps(api.conveyor.tenant, { lineBytes: 300 }, api.clock.now());
    const job = await api.conveyor.enqueue({ queue: "q", name: "chatty" });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(job.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    const [line] = (await api.store.listJobLogs(job.id))!.items;
    expect(line!.message.endsWith(" [truncated]")).toBe(true);
    expect(line!.bytes).toBeLessThanOrEqual(300);
    expect((await api.store.listJobLogAttempts(job.id))![0]).toMatchObject({ lines: 1, dropped: 0 });
  });

  it("writes in requests of at most logBatchBytes, every line once and in order", async () => {
    const handlers = new HandlerRegistry().register("many", async (ctx) => {
      for (let i = 0; i < 40; i++) ctx.log(`line ${i} `.padEnd(200, "."));
    });
    const bodies: number[] = [];
    const counting: typeof fetch = async (url, init) => {
      if (String(url).endsWith("/logs")) bodies.push(JSON.parse(String(init!.body)).lines.length);
      return fetch(url, init);
    };
    await start(handlers, { source: { logBatchBytes: 1024, fetch: counting } });
    const job = await api.conveyor.enqueue({ queue: "q", name: "many" });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(job.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    const lines = (await api.store.listJobLogs(job.id, { limit: 500 }))!.items;
    expect(lines.map((l) => l.message.split(" ")[1])).toEqual(Array.from({ length: 40 }, (_, i) => String(i)));
    // 264 bytes a line as counted: 3 fit 1024.
    expect(Math.max(...bodies)).toBeLessThanOrEqual(3);
    expect(bodies.reduce((a, b) => a + b, 0)).toBe(40);
  });

  it("a lease lost while the handler runs (409): its later lines go nowhere, nothing throws, the worker goes on", async () => {
    let release!: () => void;
    const cancelled = new Promise<void>((r) => (release = r));
    const handlers = new HandlerRegistry()
      .register("long", async (ctx) => {
        ctx.log("before");
        await cancelled;
        // The heartbeat (or this write) finds the lease gone: the writer stops.
        await vi.waitFor(() => expect(ctx.signal.aborted).toBe(true), { timeout: 5000, interval: 10 });
        for (let i = 0; i < 10; i++) ctx.log(`after ${i}`);
      })
      .register("next", async (ctx) => ctx.log("next job"));
    await start(handlers);
    const job = await api.conveyor.enqueue({ queue: "q", name: "long" });
    await vi.waitFor(async () => expect((await api.store.listJobLogs(job.id))!.items).toHaveLength(1), { timeout: 5000, interval: 10 });
    await api.conveyor.cancel(job.id);
    release();
    const next = await api.conveyor.enqueue({ queue: "q", name: "next" });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(next.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    expect((await api.store.listJobLogs(job.id))!.items.map((l) => l.message)).toEqual(["before"]);
    expect((await api.conveyor.getJob(job.id)).state).toBe("cancelled");
  });

  it("reads its dependencies' results over HTTP (ctx.dependencies(), ctx.dependency())", async () => {
    const got: unknown[] = [];
    const handlers = new HandlerRegistry()
      .register("first", async () => ({ n: 41 }))
      .register("second", async (ctx) => {
        got.push(await ctx.dependency<{ n: number }>(first.id), (await ctx.dependencies()).map((d) => [d.id, d.state, d.result]));
      });
    let first!: { id: string };
    await start(handlers);
    first = await api.conveyor.enqueue({ queue: "q", name: "first" });
    const second = await api.conveyor.enqueue({ queue: "q", name: "second", dependsOn: [first.id] });
    await vi.waitFor(async () => expect((await api.conveyor.getJob(second.id)).state).toBe("completed"), { timeout: 5000, interval: 10 });
    expect(got).toEqual([{ n: 41 }, [[first.id, "completed", { n: 41 }]]]);
  });
});

describe("HttpLeaseSource's errors", () => {
  const answer = (status: number, body?: unknown) => async () => new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

  it("maps the API's errors to the worker's: 409 lease_lost, 404 not_found, 429 rate_limited", async () => {
    const at = (status: number, error: object) => new HttpLeaseSource({ url: "http://x", fetch: answer(status, { error }) as typeof fetch });
    const line: JobLogInput = { level: "info", message: "x", at: 0 };
    await expect(at(409, { code: "lease_lost", message: "m" }).heartbeat("j1", "t")).rejects.toBeInstanceOf(LeaseLostError);
    await expect(at(404, { code: "not_found", message: "job j1 not found" }).appendLogs("j1", "t", [line], 0)).rejects.toBeInstanceOf(NotFoundError);
    const limited = at(429, { code: "rate_limited", message: "m", limit: "jobLogAppendsPerSecond", perSecond: 2, retryAfterMs: 1 });
    await expect(limited.appendLogs("j1", "t", [line], 0)).rejects.toBeInstanceOf(RateLimitedError);
    await expect(new HttpLeaseSource({ url: "http://x", fetch: (async () => new Response("<html>bad gateway</html>", { status: 502 })) as typeof fetch }).heartbeat("j", "t")).rejects.toThrow("HTTP 502: <html>bad gateway</html>");
  });

  it("a log append refused for the tenant's rate is sent again after Retry-After (at most twice more); nothing else is retried", async () => {
    const calls: string[] = [];
    const responses = [
      { status: 429, body: { error: { code: "rate_limited", message: "m", limit: "l", perSecond: 1, retryAfterMs: 5 } } },
      { status: 200, body: { attempt: 1, stored: 1, dropped: 0 } },
    ];
    const fake = (async (url: string) => {
      calls.push(url);
      const r = responses.shift()!;
      return new Response(JSON.stringify(r.body), { status: r.status });
    }) as unknown as typeof fetch;
    const source = new HttpLeaseSource({ url: "http://x/", fetch: fake });
    expect(await source.appendLogs("j1", "t", [{ level: "info", message: "x", at: 0 }], 0)).toEqual({ attempt: 1, stored: 1, dropped: 0 });
    expect(calls).toEqual(["http://x/v1/jobs/j1/logs", "http://x/v1/jobs/j1/logs"]);
    let n = 0;
    const always429 = (async () => (n++, new Response(JSON.stringify({ error: { code: "rate_limited", message: "m", retryAfterMs: 1 } }), { status: 429 }))) as unknown as typeof fetch;
    await expect(new HttpLeaseSource({ url: "http://x", fetch: always429 }).appendLogs("j1", "t", [], 3)).rejects.toBeInstanceOf(RateLimitedError);
    expect(n).toBe(3);
    n = 0;
    await expect(new HttpLeaseSource({ url: "http://x", fetch: always429 }).heartbeat("j1", "t")).rejects.toBeInstanceOf(RateLimitedError);
    expect(n).toBe(1);
  });

  it("every line it sends is one the server's check takes", async () => {
    let sent: { lines: { level: string; message: string; fields?: object; at: string }[] } | undefined;
    const fake = (async (_url: string, init: RequestInit) => {
      sent = JSON.parse(String(init.body));
      return new Response(JSON.stringify({ attempt: 1, stored: 1, dropped: 0 }), { status: 200 });
    }) as unknown as typeof fetch;
    await new HttpLeaseSource({ url: "http://x", fetch: fake }).appendLogs("j", "t", [{ level: "warn", message: "m", fields: { a: 1 }, at: 1234 }], 2);
    expect(sent).toEqual({ leaseToken: "t", lines: [{ level: "warn", message: "m", fields: { a: 1 }, at: "1970-01-01T00:00:01.234Z" }], droppedBefore: 2 });
    expect(() => checkJobLogLine({ ...sent!.lines[0]!, at: Date.parse(sent!.lines[0]!.at) } as JobLogInput)).not.toThrow();
  });
});
