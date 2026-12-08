// Limits on what a caller can make Conveyor store or do in one request: the queues of a claim,
// results and error text, schedule payloads, webhook registrations, and JSON that can't be stored.
import { afterEach, describe, expect, it, vi } from "vitest";
import { ConflictError, ValidationError } from "../../src/core/errors.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";

/** The documented limits (README, "Limits"). */
const MAX_CLAIM_QUEUES = 100;
const MAX_ERROR_BYTES = 8 * 1024;
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { setup } from "../helpers.js";
import { startApi, type Api } from "./api-harness.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

let api: Api | undefined;
afterEach(async () => {
  await api?.close();
  api = undefined;
});

const queues = (n: number) => Array.from({ length: n }, (_, i) => `q${i}`);

describe("the queues of a claim", () => {
  it("POST /v1/leases refuses more than 100 queues (400) before reading any queue's settings", async () => {
    api = await startApi();
    await api.conveyor.enqueue({ queue: "busy", name: "x" });
    const getQueue = vi.spyOn(api.store, "getQueue");
    const started = Date.now();
    const res = await api.req("POST", "/v1/leases", { body: { queues: ["busy", ...queues(20_000)], workerId: "w" } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe(`queues can list at most ${MAX_CLAIM_QUEUES} queues, got 20001`);
    expect(getQueue).not.toHaveBeenCalled();
    expect(Date.now() - started).toBeLessThan(2000);
    expect((await api.conveyor.getJob((await api.conveyor.listJobs({})).items[0]!.id)).state).toBe("waiting");
  });

  it("accepts exactly 100 entries (the limit is on the list as sent, repeats included)", async () => {
    api = await startApi();
    await api.conveyor.enqueue({ queue: "q99", name: "x" });
    expect((await api.req("POST", "/v1/leases", { body: { queues: queues(100), workerId: "w" } })).status).toBe(201);
    expect((await api.req("POST", "/v1/leases", { body: { queues: [...queues(99), "q1"], workerId: "w" } })).status).toBe(204);
    expect((await api.req("POST", "/v1/leases", { body: { queues: [...queues(100), "q1"], workerId: "w" } })).status).toBe(400);
  });

  it.each([
    ["a name with a space", "bad name"],
    ["an empty name", ""],
    ["a name with a slash", "a/b"],
    ["a 129-character name", "q".repeat(129)],
  ])("refuses %s (400)", async (_label, name) => {
    api = await startApi();
    const res = await api.req("POST", "/v1/leases", { body: { queues: ["ok", name], workerId: "w" } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe(`invalid queue name ${JSON.stringify(name)}`);
  });

  it("is checked by Broker.claim, by a Worker when it is built, and by the stores", async () => {
    const { broker, store } = await setup();
    await expect(broker.claim(queues(101), "w")).rejects.toThrow(ValidationError);
    await expect(broker.claim(["bad name"], "w")).rejects.toThrow("invalid queue name");
    expect(() => new Worker(broker, { queues: queues(101), handlers: new HandlerRegistry() })).toThrow(ValidationError);
    await expect(store.forTenant(DEFAULT_TENANT).claimNext({ queues: queues(101), workerId: "w", leaseToken: "t", leaseExpiresAt: 1, now: 0 })).rejects.toThrow(
      `a claim can name at most ${MAX_CLAIM_QUEUES} queues`,
    );
  });
});

describe("results", () => {
  it("a result over maxResultBytes is refused (400) and the job stays leased, so the worker can fail it", async () => {
    api = await startApi({ config: { maxResultBytes: 1024 } });
    await api.conveyor.enqueue({ queue: "q", name: "x" });
    const lease = (await api.req("POST", "/v1/leases", { body: { queues: ["q"], workerId: "w" } })).body;
    const res = await api.req("POST", `/v1/jobs/${lease.job.id}/complete`, { body: { leaseToken: lease.leaseToken, result: "x".repeat(2000) } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe("result is 2002 bytes; limit is 1024");
    expect(await api.conveyor.getJob(lease.job.id)).toMatchObject({ state: "active", result: null });
    const failed = await api.req("POST", `/v1/jobs/${lease.job.id}/fail`, { body: { leaseToken: lease.leaseToken, error: "result too large" } });
    expect(failed.body).toMatchObject({ state: "delayed", lastError: "result too large" });
    // The default is the payload limit (256 KiB).
    expect((await setup()).conveyor.config.maxResultBytes).toBe(256 * 1024);
  });

  it("an in-process handler returning too large a result fails its job (retried), rather than leaving it running", async () => {
    const { conveyor, broker } = await setup({ config: { maxResultBytes: 100 } });
    const job = await conveyor.enqueue({ queue: "q", name: "big" });
    const worker = new Worker(broker, { queues: ["q"], handlers: new HandlerRegistry().register("big", async () => "y".repeat(500)), pollMs: 10 });
    worker.start();
    try {
      await vi.waitFor(async () => expect((await conveyor.getJob(job.id)).state).toBe("delayed"), { timeout: 5000 });
    } finally {
      await worker.stop();
    }
    expect((await conveyor.getJob(job.id)).lastError).toBe("result is 502 bytes; limit is 100");
  });
});

describe("error text", () => {
  it(`is cut to ${MAX_ERROR_BYTES} bytes, marked, in the job and its history`, async () => {
    api = await startApi();
    await api.conveyor.enqueue({ queue: "q", name: "x", maxAttempts: 1 });
    const lease = (await api.req("POST", "/v1/leases", { body: { queues: ["q"], workerId: "w" } })).body;
    const res = await api.req("POST", `/v1/jobs/${lease.job.id}/fail`, { body: { leaseToken: lease.leaseToken, error: "é".repeat(100_000) } });
    expect(res.status).toBe(200);
    const job = await api.conveyor.getJob(lease.job.id);
    expect(Buffer.byteLength(job.lastError!)).toBeLessThanOrEqual(MAX_ERROR_BYTES);
    expect(job.lastError!.endsWith("é [truncated]")).toBe(true);
    const dead = (await api.conveyor.jobEvents(lease.job.id)).find((e) => e.type === "dead")!;
    expect((dead.data as { error: string }).error).toBe(job.lastError);
  });

  it("leaves shorter text alone", async () => {
    const { conveyor, broker } = await setup();
    const job = await conveyor.enqueue({ queue: "q", name: "x" });
    const lease = (await broker.claim(["q"], "w"))!;
    await broker.fail(job.id, lease.token, "e".repeat(MAX_ERROR_BYTES));
    expect((await conveyor.getJob(job.id)).lastError).toBe("e".repeat(MAX_ERROR_BYTES));
  });
});

describe("schedules", () => {
  it("refuses a payload over maxPayloadBytes on create and on update (400)", async () => {
    api = await startApi({ config: { maxPayloadBytes: 1024 } });
    const big = { blob: "x".repeat(2000) };
    const created = await api.req("POST", "/v1/schedules", { body: { name: "s", queue: "q", jobName: "j", cron: "* * * * *", payload: big } });
    expect(created.status).toBe(400);
    expect(created.body.error.message).toBe("payload is 2011 bytes; limit is 1024");
    const ok = await api.req("POST", "/v1/schedules", { body: { name: "s", queue: "q", jobName: "j", cron: "* * * * *", payload: { small: 1 } } });
    expect(ok.status).toBe(201);
    expect((await api.req("PATCH", `/v1/schedules/${ok.body.id}`, { body: { payload: big } })).status).toBe(400);
  });

  it("answers 409, not 500, when another request takes the name between the check and the insert", async () => {
    api = await startApi();
    expect((await api.req("POST", "/v1/schedules", { body: { name: "nightly", queue: "q", jobName: "j", cron: "0 3 * * *" } })).status).toBe(201);
    // The race, made certain: the name check sees nothing, as it would if both requests checked first.
    vi.spyOn(api.store, "getScheduleByName").mockResolvedValue(undefined);
    const second = await api.req("POST", "/v1/schedules", { body: { name: "nightly", queue: "q", jobName: "j", cron: "0 4 * * *" } });
    expect(second.status).toBe(409);
    expect(second.body.error).toEqual({ code: "conflict", message: "schedule nightly already exists" });
    expect(await api.scheduler.list()).toHaveLength(1);
  });

  it("two creates of one name at once: one is created, the other is a ConflictError", async () => {
    const { conveyor } = await setup();
    const scheduler = new Scheduler(conveyor);
    const input = { name: "dup", queue: "q", jobName: "j", cron: "* * * * *" };
    const results = await Promise.allSettled([scheduler.create(input), scheduler.create(input)]);
    expect(results.map((r) => r.status).sort()).toEqual(["fulfilled", "rejected"]);
    expect((results.find((r) => r.status === "rejected") as PromiseRejectedResult).reason).toBeInstanceOf(ConflictError);
  });
});

describe("webhook registration", () => {
  it.each<[string, Record<string, unknown>, string]>([
    ["a URL over 2048 characters", { url: `https://example.test/${"a".repeat(2040)}` }, "url must be at most 2048 characters"],
    ["a repeated event", { events: ["job.completed", "job.completed"] }, "events must not repeat an event"],
    // 21 events (9 of jobs and flows, 4 of batches, job.released, 5 of workers, 2 of groups) and "*".
    ["more events than exist", { events: [...Array(22).fill("job.completed"), "*"] }, "events can list at most 22 events"],
    ["more than 100 queues", { queues: queues(101) }, "queues can list at most 100 queues"],
    ["an invalid queue name", { queues: ["ok", "not ok"] }, 'invalid queue name "not ok"'],
    ["a repeated queue", { queues: ["a", "a"] }, "queues must not repeat a queue"],
    ["a secret under 32 bytes", { secret: "short" }, "secret must be at least 32 bytes, got 5"],
    ["an empty secret", { secret: "" }, "secret must be at least 32 bytes, got 0"],
    ["a secret over 256 bytes", { secret: "s".repeat(257) }, "secret must be at most 256 bytes, got 257"],
  ])("refuses %s (400)", async (_label, patch, message) => {
    api = await startApi();
    const res = await api.req("POST", "/v1/webhooks", { body: { url: "https://example.test/h", events: ["*"], ...patch } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe(message);
    expect(await api.webhooks.list()).toEqual([]);
  });
});

describe("JSON that can't be stored", () => {
  it("a payload nested too deeply is a 400, not a 500", async () => {
    api = await startApi();
    const deep = "[".repeat(100_000) + "]".repeat(100_000);
    const res = await api.req("POST", "/v1/jobs", { body: `{"queue":"q","name":"x","payload":${deep}}` });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe("payload can't be stored as JSON: nested too deeply");
  });
});

describe("concurrency keys and group limits", () => {
  const K256 = "k".repeat(256);
  const K257 = "k".repeat(257);
  const group = (key: string) => `/v1/queues/q/group-limit?key=${encodeURIComponent(key)}`;

  it("a key of 256 characters is accepted everywhere a key is given; 257 is a 400 everywhere", async () => {
    api = await startApi();
    expect((await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", concurrencyKey: K256 } })).status).toBe(201);
    expect((await api.req("PUT", group(K256), { body: { limit: 1 } })).status).toBe(200);
    expect((await api.req("POST", "/v1/schedules", { body: { name: "s", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: K256 } })).status).toBe(201);
    expect((await api.req("GET", `/v1/jobs?concurrencyKey=${K256}`)).body.items).toHaveLength(1);
    for (const [method, path, body] of [
      ["POST", "/v1/jobs", { queue: "q", name: "x", concurrencyKey: K257 }],
      ["PUT", group(K257), { limit: 1 }],
      ["GET", group(K257), undefined],
      ["DELETE", group(K257), undefined],
      ["POST", "/v1/schedules", { name: "t", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: K257 }],
      ["GET", `/v1/jobs?concurrencyKey=${K257}`, undefined],
    ] as const) {
      const res = await api.req(method, path, { body });
      expect({ method, path: path.slice(0, 40), status: res.status }).toEqual({ method, path: path.slice(0, 40), status: 400 });
      expect(res.body.error.message).toMatch(/(concurrencyKey|key) must be 1-256 characters/);
    }
  });

  it("limit goes up to the largest safe integer; the held-back view's limit to 500 and count cap to 100,000; a list page to 500", async () => {
    api = await startApi();
    expect((await api.req("PUT", group("k"), { body: { limit: Number.MAX_SAFE_INTEGER } })).body.limit).toBe(Number.MAX_SAFE_INTEGER);
    expect((await api.req("PUT", group("k"), { body: { limit: Number.MAX_SAFE_INTEGER + 1 } })).status).toBe(400);
    expect((await api.req("GET", "/v1/queues/q/held?limit=500&countCap=100000")).status).toBe(200);
    expect((await api.req("GET", "/v1/queues/q/held?limit=501")).status).toBe(400);
    expect((await api.req("GET", "/v1/queues/q/held?countCap=100001")).status).toBe(400);
    expect((await api.req("GET", `/v1/queues/q/held?limit=${"9".repeat(16)}`)).status).toBe(400);
    for (let i = 0; i < 501; i++) await api.conveyor.setGroupLimit("q", `k${String(i).padStart(3, "0")}`, 1);
    const page = await api.req("GET", "/v1/group-limits?limit=100000");
    expect(page.body.items).toHaveLength(500);
    expect(page.body.nextCursor).not.toBeNull();
  });
});
