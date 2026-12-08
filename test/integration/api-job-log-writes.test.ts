// Writing job logs over HTTP, and the bounds on reading them (docs/job-logs.md, "Writing from an
// HTTP worker" and "Costs and bounds"): POST /v1/jobs/:id/logs with the lease (the same append,
// caps and checks as an in-process worker's), the caps a lease comes with, the per-tenant rates of
// reads and appends (429 with Retry-After), and a page's byte budget.
import { afterEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { jobLogSize, type JobLogInput } from "../../src/core/job-logs.js";
import { tenantId } from "../../src/core/tenant.js";
import type { ConveyorConfig } from "../../src/core/config.js";
import { Broker } from "../../src/broker/broker.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

let api: Api;
afterEach(async () => {
  await api.close();
});

const BRAVO = tenantId("bravo");

async function start(config: Partial<ConveyorConfig> = {}) {
  api = await startApi({ tokens: { worker: ["workers"], reader: ["jobs:read"], writer: ["jobs:write"] }, config: { jobLogReadsPerSecond: 1_000_000, ...config } });
  return api;
}

let n = 0;
/** A job of the default tenant, claimed over HTTP as a worker would. */
async function leased(maxAttempts = 3) {
  const queue = `q${++n}`;
  const job = await api.conveyor.enqueue({ queue, name: "x", maxAttempts, backoff: { type: "fixed", delayMs: 0 } });
  const res = await api.req("POST", "/v1/leases", { as: "worker", body: { queues: [queue], workerId: "w1" } });
  expect(res.status).toBe(201);
  return { id: job.id, queue, token: res.body.leaseToken as string, lease: res.body };
}

const post = (id: string, body: unknown, as = "worker") => api.req("POST", `/v1/jobs/${id}/logs`, { as, body });
const iso = (ms: number) => new Date(ms).toISOString();
const stored = async (id: string) => (await api.store.listJobLogs(id, { limit: 500 }))!.items;

describe("POST /v1/jobs/:id/logs", () => {
  it("stores the lines of the lease's attempt, in order, with their levels, fields and times (the server's time if none)", async () => {
    await start();
    const { id, token } = await leased();
    const at = api.clock.now() - 5000;
    const res = await post(id, {
      leaseToken: token,
      lines: [
        { level: "debug", message: "starting", fields: { step: 1, ok: true, note: null }, at: iso(at) },
        { level: "error", message: "boom" },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ attempt: 1, stored: 2, dropped: 0 });
    expect((await stored(id)).map((l) => [l.seq, l.attempt, l.level, l.message, l.fields, l.at])).toEqual([
      [1, 1, "debug", "starting", { step: 1, ok: true, note: null }, at],
      [2, 1, "error", "boom", null, api.clock.now()],
    ]);
    // Read back over HTTP, as a reader sees them.
    const read = await api.req("GET", `/v1/jobs/${id}/logs`, { as: "reader" });
    expect(read.body.items.map((l: { message: string }) => l.message)).toEqual(["starting", "boom"]);
  });

  it("holds the lines to the tenant's caps, counting what doesn't fit and what the worker says it dropped", async () => {
    await start();
    await api.system.setTenantJobLogCaps(api.conveyor.tenant, { lineBytes: 256, attemptBytes: 300 }, api.clock.now());
    const { id, token, lease } = await leased();
    // The lease says which caps apply, so the worker can cut messages to the line cap.
    expect(lease.jobLogCaps).toEqual({ maxLineBytes: 256, maxAttemptBytes: 300, maxJobBytes: 4 * 1024 * 1024, maxTenantBytes: 1024 * 1024 * 1024 });
    expect(lease.tenantId).toBe("default");
    const line = (m: string) => ({ level: "info", message: m });
    const res = await post(id, { leaseToken: token, lines: [line("x".repeat(300)), line("a".repeat(100)), line("b".repeat(100)), line("c".repeat(100))], droppedBefore: 7 });
    // Too long for the line cap (364 bytes); one of 164 fits the attempt's 300, the next two don't.
    expect(res.body).toEqual({ attempt: 1, stored: 1, dropped: 3 });
    expect(jobLogSize({ message: "a".repeat(100) })).toBe(164);
    const [attempt] = (await api.store.listJobLogAttempts(id))!;
    expect(attempt).toMatchObject({ lines: 1, dropped: 3 + 7 });
  });

  it("a lost lease is 409 and stores nothing; an unknown job, or another tenant's, is 404 with the same body", async () => {
    await start();
    const { id, token } = await leased();
    const body = { leaseToken: token, lines: [{ level: "info", message: "late" }] };
    expect((await post(id, { ...body, leaseToken: "not-the-lease" })).body).toEqual(errorBody("lease_lost"));
    await api.conveyor.cancel(id);
    const lost = await post(id, body);
    expect({ status: lost.status, body: lost.body }).toEqual({ status: 409, body: errorBody("lease_lost", `lease for job ${id} is no longer held`) });
    expect(await stored(id)).toEqual([]);

    const missing = await post("no-such-job", body);
    expect({ status: missing.status, body: missing.body }).toEqual({ status: 404, body: errorBody("not_found", "job no-such-job not found") });
    // Another tenant's running job: as missing as one that doesn't exist, even with its lease.
    await api.system.insertTenant({ id: BRAVO, name: "bravo", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
    const theirs = api.conveyor.sibling(BRAVO);
    const job = await theirs.enqueue({ queue: "q", name: "x" });
    const theirLease = (await new Broker(theirs).claim(["q"], "w"))!;
    const cross = await post(job.id, { leaseToken: theirLease.token, lines: [{ level: "info", message: "sneaky" }] });
    expect({ status: cross.status, body: cross.body }).toEqual({ status: 404, body: errorBody("not_found", `job ${job.id} not found`) });
    expect((await api.system.forTenant(BRAVO).listJobLogs(job.id))!.items).toEqual([]);
  });

  it("needs the workers scope", async () => {
    await start();
    const { id, token } = await leased();
    for (const as of ["reader", "writer"]) expect((await post(id, { leaseToken: token, lines: [] }, as)).status).toBe(403);
    expect((await api.req("POST", `/v1/jobs/${id}/logs`, { body: { leaseToken: token, lines: [] } })).status).toBe(401);
  });

  it.each([
    [{ lines: [] }, "leaseToken is required"],
    [{ leaseToken: "t" }, "lines must be an array"],
    [{ leaseToken: "t", lines: "x" }, "lines must be an array"],
    [{ leaseToken: "t", lines: [{ level: "info", message: "ok" }, { level: "loud", message: "x" }] }, 'lines[1]: log level must be one of debug, info, warn, error, got "loud"'],
    [{ leaseToken: "t", lines: [{ level: "info", message: 5 }] }, "lines[0]: a log line's message must be a string"],
    [{ leaseToken: "t", lines: [{ level: "info", message: "x", fields: { a: { b: 1 } } }] }, "lines[0]: log field a must be a string, a finite number, a boolean or null"],
    [{ leaseToken: "t", lines: [{ level: "info", message: "x", at: 12345 }] }, "lines[0].at must be an ISO-8601 time"],
    [{ leaseToken: "t", lines: [{ level: "info", message: "x", at: "yesterday" }] }, "lines[0].at must be an ISO-8601 time"],
    [{ leaseToken: "t", lines: [null] }, "lines[0] must be an object"],
    [{ leaseToken: "t", lines: [], droppedBefore: -1 }, /^droppedBefore must be a whole number from 0 to 4294967296, got -1$/],
    [{ leaseToken: "t", lines: [], droppedBefore: null }, /^droppedBefore must be a whole number from 0 to 4294967296, got null$/],
    [{ leaseToken: "t", lines: [], droppedBefore: 2 ** 32 + 1 }, /^droppedBefore must be a whole number/],
  ])("refuses %j (400), storing nothing of it", async (body, message) => {
    await start();
    const { id, token } = await leased();
    const res = await post(id, { ...body, ...("leaseToken" in body ? { leaseToken: token } : {}) });
    expect({ status: res.status, body: res.body }).toEqual({ status: 400, body: errorBody("validation_error", message) });
    expect(await stored(id)).toEqual([]);
  });

  it("at most 1000 lines a request", async () => {
    await start();
    const { id, token } = await leased();
    const lines = Array.from({ length: 1001 }, () => ({ level: "info", message: "x" }));
    expect((await post(id, { leaseToken: token, lines })).body).toEqual(errorBody("validation_error", "at most 1000 log lines at a time, got 1001"));
    expect((await post(id, { leaseToken: token, lines: lines.slice(1) })).body).toEqual({ attempt: 1, stored: 1000, dropped: 0 });
  });

  it("a retried job's HTTP lines go to its new attempt", async () => {
    await start();
    const { id, queue, token } = await leased();
    await post(id, { leaseToken: token, lines: [{ level: "info", message: "first run" }] });
    expect((await api.req("POST", `/v1/jobs/${id}/fail`, { as: "worker", body: { leaseToken: token, error: "boom" } })).status).toBe(200);
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    const second = await api.req("POST", "/v1/leases", { as: "worker", body: { queues: [queue], workerId: "w2" } });
    expect((await post(id, { leaseToken: second.body.leaseToken, lines: [{ level: "info", message: "second run" }] })).body).toMatchObject({ attempt: 2, stored: 1 });
    expect((await stored(id)).map((l) => [l.attempt, l.message])).toEqual([
      [1, "first run"],
      [2, "second run"],
    ]);
  });
});

describe("per-tenant request rates of one API process (429 with Retry-After)", () => {
  it("appends: jobLogAppendsPerSecond a second per tenant; nothing is stored past it; another tenant has its own", async () => {
    await start({ jobLogAppendsPerSecond: 2 });
    const { id, token } = await leased();
    const body = { leaseToken: token, lines: [{ level: "info", message: "x" }] };
    expect((await post(id, body)).status).toBe(200);
    expect((await post(id, body)).status).toBe(200);
    const refused = await post(id, body);
    expect(refused.status).toBe(429);
    expect(refused.headers.get("retry-after")).toBe("1");
    expect(refused.body).toEqual({
      error: { code: "rate_limited", message: expect.stringMatching(/^too many requests: jobLogAppendsPerSecond is 2 a second per tenant/), limit: "jobLogAppendsPerSecond", perSecond: 2, retryAfterMs: 500 },
    });
    expect(await stored(id)).toHaveLength(2);
    // Another tenant's appends aren't held up by this one's.
    await api.system.insertTenant({ id: BRAVO, name: "bravo", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
    const bravoWorker = (await createToken(api.system.forTenant(BRAVO), "w", ["workers"], api.clock.now())).secret;
    const theirs = api.conveyor.sibling(BRAVO);
    const job = await theirs.enqueue({ queue: "q", name: "x" });
    const lease = await api.req("POST", "/v1/leases", { token: bravoWorker, body: { queues: ["q"], workerId: "w" } });
    expect((await api.req("POST", `/v1/jobs/${job.id}/logs`, { token: bravoWorker, body: { ...body, leaseToken: lease.body.leaseToken } })).status).toBe(200);
    // Half a second later, one more of this tenant's.
    api.clock.advance(500);
    expect((await post(id, body)).status).toBe(200);
    expect((await post(id, body)).status).toBe(429);
  });

  it("reads: jobLogReadsPerSecond a second per tenant, the page and the summary together", async () => {
    await start({ jobLogReadsPerSecond: 3 });
    const { id } = await leased();
    const get = (path: string) => api.req("GET", path, { as: "reader" });
    expect((await get(`/v1/jobs/${id}/logs`)).status).toBe(200);
    expect((await get(`/v1/jobs/${id}/logs/summary`)).status).toBe(200);
    expect((await get(`/v1/jobs/${id}/logs`)).status).toBe(200);
    const refused = await get(`/v1/jobs/${id}/logs/summary`);
    expect({ status: refused.status, retryAfter: refused.headers.get("retry-after"), code: refused.body.error.code, limit: refused.body.error.limit }).toEqual({
      status: 429,
      retryAfter: "1",
      code: "rate_limited",
      limit: "jobLogReadsPerSecond",
    });
    // Other reads of the job are not limited by it.
    expect((await get(`/v1/jobs/${id}`)).status).toBe(200);
    api.clock.advance(1000);
    expect((await get(`/v1/jobs/${id}/logs`)).status).toBe(200);
  });
});

describe("a page's byte budget (jobLogPageMaxBytes)", () => {
  it("a page stops before the line that would pass it, with a cursor to go on; a line larger than the budget comes alone", async () => {
    await start({ jobLogPageMaxBytes: 1024 });
    const { id, token } = await leased();
    // 300 bytes each as counted (236 of text), then one of 2000, then small ones.
    const big = (c: string) => ({ level: "info", message: c.repeat(236) });
    const lines = [big("a"), big("b"), big("c"), big("d"), { level: "info", message: "e".repeat(1936) }, { level: "info", message: "f" }, { level: "info", message: "g" }];
    expect((await post(id, { leaseToken: token, lines })).body).toMatchObject({ stored: 7 });
    const pages: string[][] = [];
    let cursor = "";
    for (let i = 0; i < 10; i++) {
      const res = await api.req("GET", `/v1/jobs/${id}/logs?limit=500${cursor && `&cursor=${cursor}`}`, { as: "reader" });
      if (res.body.items.length === 0) break;
      pages.push(res.body.items.map((l: { message: string }) => l.message[0]));
      cursor = res.body.nextCursor;
    }
    // 3 × 300 = 900 fit 1024, a fourth doesn't; the 2000-byte line alone; then the rest.
    expect(pages).toEqual([["a", "b", "c"], ["d"], ["e"], ["f", "g"]]);
  });

  it("the store's own default is 1 MiB, and a caller may ask for less, never more than the setting", async () => {
    await start({ jobLogPageMaxBytes: 2048 });
    const { id, token } = await leased();
    const lines: JobLogInput[] = Array.from({ length: 20 }, (_, i) => ({ level: "info", message: String(i).padEnd(200, "."), at: 0 }));
    await api.broker.appendLogs(id, token, lines);
    // 264 bytes each: 7 fit 2048.
    expect((await api.conveyor.jobLogs(id, { limit: 500 })).page.items).toHaveLength(7);
    expect((await api.conveyor.jobLogs(id, { limit: 500, maxBytes: 600 })).page.items).toHaveLength(2);
    expect((await api.conveyor.jobLogs(id, { limit: 500, maxBytes: 1_000_000 })).page.items).toHaveLength(7);
    expect((await api.store.listJobLogs(id, { limit: 500 }))!.items).toHaveLength(20);
    expect((await api.store.listJobLogs(id, { limit: 500, maxBytes: 264 * 3 }))!.items).toHaveLength(3);
  });
});
