// Reading job logs over HTTP (docs/job-logs.md, "Reading over HTTP"): GET /v1/jobs/:id/logs (a
// page at a time, by a signed cursor bound to the tenant, the job and the filters; following a
// running job's log) and GET /v1/jobs/:id/logs/summary. Lines are written through the broker,
// with the server's caps, as a worker's would be.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { INVALID_CURSOR } from "../../src/api/cursor.js";
import type { JobLogInput, JobLogLevel } from "../../src/core/job-logs.js";
import { jobLogSize } from "../../src/core/job-logs.js";
import { tenantId } from "../../src/core/tenant.js";
import { createToken } from "../../src/api/auth.js";
import { raw } from "../raw-sql.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

let api: Api;
let bravoReader = "";
beforeAll(async () => {
  // The read rate is its own test's (api-job-log-writes.test.ts): here, reads are unlimited.
  api = await startApi({
    tokens: { admin: ["admin"], reader: ["jobs:read"], writer: ["jobs:write"], worker: ["workers"] },
    systemTokens: ["ops"],
    config: { jobLogReadsPerSecond: 1_000_000 },
  });
  await api.system.insertTenant({ id: tenantId("bravo"), name: "bravo", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
  bravoReader = (await createToken(api.system.forTenant(tenantId("bravo")), "reader", ["jobs:read"], api.clock.now())).secret;
});
afterAll(async () => {
  await api.close();
});

let n = 0;
/** A job of the default tenant, claimed: its id, queue and lease token. */
async function running(maxAttempts = 3) {
  const queue = `logs-${++n}`;
  const job = await api.conveyor.enqueue({ queue, name: "x", maxAttempts, backoff: { type: "fixed", delayMs: 0 } });
  const lease = (await api.broker.claim([queue], "w"))!;
  return { id: job.id, queue, token: lease.token };
}
const line = (message: string, level: JobLogLevel = "info", over: Partial<JobLogInput> = {}): JobLogInput => ({ level, message, at: api.clock.now(), ...over });
const write = (id: string, token: string, lines: JobLogInput[]) => api.broker.appendLogs(id, token, lines);
const get = (path: string, as = "reader") => api.req("GET", path, { as });
const messages = (res: { body: { items: { message: string }[] } }) => res.body.items.map((l) => l.message);

describe("GET /v1/jobs/:id/logs", () => {
  it("lists a job's lines in order, each with its attempt, level, message, fields and time", async () => {
    const { id, token } = await running();
    await write(id, token, [line("starting", "debug", { fields: { step: 1 } }), line("careful", "warn", { fields: { ms: 12.5, ok: false, note: null } }), line("done")]);
    const res = await get(`/v1/jobs/${id}/logs`);
    expect(res.status).toBe(200);
    const at = new Date(api.clock.now()).toISOString();
    expect(res.body).toEqual({
      items: [
        { seq: 1, attempt: 1, level: "debug", message: "starting", fields: { step: 1 }, at },
        { seq: 2, attempt: 1, level: "warn", message: "careful", fields: { ms: 12.5, ok: false, note: null }, at },
        { seq: 3, attempt: 1, level: "info", message: "done", fields: null, at },
      ],
      nextCursor: expect.stringMatching(/^c1\./),
      complete: false,
      jobState: "active",
      pruned: null,
    });
  });

  it("pages with the cursor it gives (the limit may change between pages); 100 lines by default, at most 500", async () => {
    const { id, token } = await running();
    await write(id, token, Array.from({ length: 600 }, (_, i) => line(`m${i + 1}`)));
    const first = await get(`/v1/jobs/${id}/logs?limit=2`);
    expect(messages(first)).toEqual(["m1", "m2"]);
    const second = await get(`/v1/jobs/${id}/logs?limit=3&cursor=${first.body.nextCursor}`);
    expect(messages(second)).toEqual(["m3", "m4", "m5"]);
    expect((await get(`/v1/jobs/${id}/logs`)).body.items).toHaveLength(100);
    const big = await get(`/v1/jobs/${id}/logs?limit=10000&cursor=${second.body.nextCursor}`);
    expect(big.body.items).toHaveLength(500);
    expect(big.body.items[0].seq).toBe(6);
  });

  it("filters by attempt and from a level up; the cursor is bound to the filters", async () => {
    const { id, token, queue } = await running();
    await write(id, token, [line("1d", "debug"), line("1i"), line("1w", "warn"), line("1e", "error")]);
    await api.broker.fail(id, token, new Error("boom"));
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    const second = (await api.broker.claim([queue], "w"))!;
    await write(id, second.token, [line("2e", "error"), line("2d", "debug"), line("2w", "warn")]);
    expect(messages(await get(`/v1/jobs/${id}/logs?attempt=2`))).toEqual(["2e", "2d", "2w"]);
    expect(messages(await get(`/v1/jobs/${id}/logs?minLevel=warn`))).toEqual(["1w", "1e", "2e", "2w"]);
    expect(messages(await get(`/v1/jobs/${id}/logs?attempt=1&minLevel=error`))).toEqual(["1e"]);
    expect(messages(await get(`/v1/jobs/${id}/logs?minLevel=debug`))).toHaveLength(7);
    // Paging inside a filter, by the filter's own cursor.
    const p1 = await get(`/v1/jobs/${id}/logs?minLevel=warn&limit=3`);
    expect(messages(p1)).toEqual(["1w", "1e", "2e"]);
    expect(messages(await get(`/v1/jobs/${id}/logs?minLevel=warn&limit=3&cursor=${p1.body.nextCursor}`))).toEqual(["2w"]);
    // With other filters, the same cursor is refused.
    for (const q of ["", "minLevel=error&", "minLevel=warn&attempt=1&"]) {
      expect((await get(`/v1/jobs/${id}/logs?${q}cursor=${p1.body.nextCursor}`)).body).toEqual(errorBody("validation_error", INVALID_CURSOR));
    }
  });

  it.each([
    ["attempt=0", "attempt must be a positive integer"],
    ["attempt=-1", "attempt must be a positive integer"],
    ["attempt=1.5", "attempt must be a positive integer"],
    ["attempt=abc", "attempt must be a positive integer"],
    ["attempt=", "attempt must be a positive integer"],
    ["attempt=99999999999999999999", "attempt must be a positive integer"],
    ["minLevel=loud", "minLevel must be one of debug, info, warn, error"],
    ["minLevel=INFO", "minLevel must be one of debug, info, warn, error"],
    ["minLevel=", "minLevel must be one of debug, info, warn, error"],
    ["limit=0", "limit must be a positive integer"],
    ["limit=-5", "limit must be a positive integer"],
    ["limit=1.5", "limit must be a positive integer"],
    ["limit=ten", "limit must be a positive integer"],
    // Plain numbers only, as the CLI's flags (one parser: parseJobLogFilters).
    ["attempt=01", "attempt must be a positive integer"],
    ["attempt=%202", "attempt must be a positive integer"],
    ["attempt=2.0", "attempt must be a positive integer"],
    ["limit=1e2", "limit must be a positive integer"],
    ["limit=0x10", "limit must be a positive integer"],
    ["limit=%2B5", "limit must be a positive integer"],
  ])("refuses %s (400)", async (q, message) => {
    const { id } = await running();
    const res = await get(`/v1/jobs/${id}/logs?${q}`);
    expect({ status: res.status, body: res.body }).toEqual({ status: 400, body: errorBody("validation_error", new RegExp(`^${message}, got "`)) });
  });

  it("refuses a cursor of another job, of another tenant, edited, or that isn't one (400)", async () => {
    const [one, two] = [await running(), await running()];
    await write(one.id, one.token, [line("a"), line("b")]);
    const cursor = (await get(`/v1/jobs/${one.id}/logs?limit=1`)).body.nextCursor as string;
    expect(messages(await get(`/v1/jobs/${one.id}/logs?cursor=${cursor}`))).toEqual(["b"]);
    const refused = errorBody("validation_error", INVALID_CURSOR);
    const edited = cursor.replace(/\.[^.]+\./, `.${Buffer.from("0").toString("base64url")}.`);
    const jobsCursor = (await get("/v1/jobs?limit=1")).body.nextCursor as string;
    for (const [path, token] of [
      [`/v1/jobs/${two.id}/logs?cursor=${cursor}`, undefined],
      [`/v1/jobs/${one.id}/logs?cursor=${edited}`, undefined],
      [`/v1/jobs/${one.id}/logs?cursor=${cursor.slice(0, -3)}`, undefined],
      [`/v1/jobs/${one.id}/logs?cursor=1`, undefined],
      [`/v1/jobs/${one.id}/logs?cursor=${jobsCursor}`, undefined],
      // Another tenant's reader, with this tenant's cursor (refused before the job is looked up).
      [`/v1/jobs/${one.id}/logs?cursor=${cursor}`, bravoReader],
    ] as const) {
      const res = await api.req("GET", path, token ? { token } : { as: "reader" });
      expect({ path, status: res.status, body: res.body }).toEqual({ path, status: 400, body: refused });
    }
  });

  it("another tenant's job answers exactly like a job that doesn't exist (404), on both routes", async () => {
    const { id, token } = await running();
    await write(id, token, [line("secret")]);
    for (const path of [(j: string) => `/v1/jobs/${j}/logs`, (j: string) => `/v1/jobs/${j}/logs?attempt=1&minLevel=info`, (j: string) => `/v1/jobs/${j}/logs/summary`]) {
      const theirs = await api.req("GET", path(id), { token: bravoReader });
      const missing = await api.req("GET", path("no-such-job"), { token: bravoReader });
      expect({ status: theirs.status, body: JSON.parse(theirs.text.split(id).join("<id>")) }).toEqual({
        status: missing.status,
        body: JSON.parse(missing.text.split("no-such-job").join("<id>")),
      });
      expect(theirs.status).toBe(404);
    }
  });

  it("needs jobs:read, as reading a job does", async () => {
    const { id } = await running();
    for (const path of [`/v1/jobs/${id}/logs`, `/v1/jobs/${id}/logs/summary`]) {
      expect((await get(path, "reader")).status).toBe(200);
      expect((await get(path, "admin")).status).toBe(200);
      for (const as of ["writer", "worker"]) expect((await get(path, as)).body, `${as} ${path}`).toEqual(errorBody("forbidden", "token lacks scope jobs:read"));
      expect((await get(path, "ops")).status).toBe(403);
      expect((await api.req("GET", path)).status).toBe(401);
    }
  });
});

describe("following a running job's log", () => {
  it("the cursor of the last page brings only newer lines; an empty page says complete once the job has finished", async () => {
    const { id, token } = await running();
    // Nothing yet: an empty page, not complete, with a cursor to wait on.
    const empty = await get(`/v1/jobs/${id}/logs`);
    expect(empty.body).toMatchObject({ items: [], complete: false, jobState: "active" });
    await write(id, token, [line("one"), line("two")]);
    const p1 = await get(`/v1/jobs/${id}/logs?cursor=${empty.body.nextCursor}`);
    expect(p1.body).toMatchObject({ complete: false });
    expect(messages(p1)).toEqual(["one", "two"]);
    // Nothing new: the same cursor comes back.
    const idle = await get(`/v1/jobs/${id}/logs?cursor=${p1.body.nextCursor}`);
    expect(idle.body).toMatchObject({ items: [], complete: false, nextCursor: p1.body.nextCursor });
    await write(id, token, [line("three")]);
    await api.broker.complete(id, token, null);
    // The last lines and the end together: no need for one more request.
    const last = await get(`/v1/jobs/${id}/logs?cursor=${idle.body.nextCursor}`);
    expect(last.body).toMatchObject({ complete: true, jobState: "completed" });
    expect(messages(last)).toEqual(["three"]);
    expect((await get(`/v1/jobs/${id}/logs?cursor=${last.body.nextCursor}`)).body).toMatchObject({ items: [], complete: true });
    // A full page of a finished job isn't complete while lines remain after it.
    expect((await get(`/v1/jobs/${id}/logs?limit=2`)).body.complete).toBe(false);
    expect((await get(`/v1/jobs/${id}/logs?limit=3`)).body.complete).toBe(true);
  });

  it("complete for an attempt once it is over, for the whole log once the job is finished (dead too)", async () => {
    const { id, token, queue } = await running(2);
    await write(id, token, [line("first")]);
    await api.broker.fail(id, token, new Error("boom"));
    // Waiting for its retry: attempt 1 is over, but the job's log isn't.
    const complete = async (q = "") => (await get(`/v1/jobs/${id}/logs${q}`)).body.complete as boolean;
    expect([await complete(), await complete("?attempt=1"), await complete("?attempt=2")]).toEqual([false, true, false]);
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    const second = (await api.broker.claim([queue], "w"))!;
    await write(id, second.token, [line("second")]);
    // Running attempt 2: attempt 1 is over, attempt 2 isn't, nor is one that hasn't started.
    expect([await complete(), await complete("?attempt=1"), await complete("?attempt=2"), await complete("?attempt=3")]).toEqual([false, true, false, false]);
    await api.broker.fail(id, second.token, new Error("boom again"));
    expect((await get(`/v1/jobs/${id}/logs`)).body.jobState).toBe("dead");
    expect([await complete(), await complete("?attempt=1"), await complete("?attempt=2"), await complete("?attempt=3")]).toEqual([true, true, true, true]);
  });

  it("a job that hasn't run yet: an empty page, not complete", async () => {
    const job = await api.conveyor.enqueue({ queue: "later", name: "x" });
    expect((await get(`/v1/jobs/${job.id}/logs`)).body).toMatchObject({ items: [], complete: false, jobState: "waiting" });
  });
});

describe("a log pruned by retention reads as pruned, not as empty", () => {
  it("the page: no lines, `pruned` with when and how many, complete; the summary: nothing kept, what was pruned, every attempt's counts", async () => {
    const { id, token, queue } = await running(2);
    await write(id, token, [line("one"), line("two", "warn"), line("x".repeat(9000), "error")]);
    await api.broker.fail(id, token, new Error("boom"));
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    const second = (await api.broker.claim([queue], "w"))!;
    await write(id, second.token, [line("three", "error")]);
    await api.broker.fail(id, second.token, new Error("boom again"));
    const size = jobLogSize({ message: "one" });
    const prunedAt = api.clock.now() + 1000;
    // (Earlier tests' finished jobs are pruned too: the server is shared.)
    for (let more = true; more; ) more = (await api.store.pruneJobLogs(prunedAt, prunedAt, { jobs: 100, lines: 100_000 })).more;
    const page = await get(`/v1/jobs/${id}/logs`);
    expect(page.body).toEqual({
      items: [],
      nextCursor: expect.stringMatching(/^c1\./),
      complete: true,
      jobState: "dead",
      pruned: { at: new Date(prunedAt).toISOString(), lines: 3, bytes: 3 * size + 2, attempts: [1, 2] },
    });
    // One attempt's: its own.
    expect((await get(`/v1/jobs/${id}/logs?attempt=2`)).body.pruned).toEqual({ at: new Date(prunedAt).toISOString(), lines: 1, bytes: size + 2, attempts: [2] });
    const summary = (await get(`/v1/jobs/${id}/logs/summary`)).body;
    expect(summary).toMatchObject({
      lines: 0,
      levels: { debug: 0, info: 0, warn: 0, error: 0 },
      bytes: 0,
      dropped: 1,
      pruned: { at: new Date(prunedAt).toISOString(), lines: 3, bytes: 3 * size + 2, attempts: [1, 2] },
      firstAt: null,
      lastAt: null,
      caps: { attempt: { usedBytes: 0 }, job: { usedBytes: 0 } },
    });
    expect(summary.attempts.map((a: { attempt: number; lines: number; dropped: number; prunedAt: string }) => [a.attempt, a.lines, a.dropped, a.prunedAt])).toEqual([
      [1, 2, 1, new Date(prunedAt).toISOString()],
      [2, 1, 0, new Date(prunedAt).toISOString()],
    ]);
    // A job that simply never logged: not pruned, just empty.
    const quiet = await api.conveyor.enqueue({ queue: "quiet2", name: "x" });
    expect((await get(`/v1/jobs/${quiet.id}/logs`)).body.pruned).toBeNull();
  });
});

describe("GET /v1/jobs/:id/logs/summary", () => {
  it("counts lines per level, dropped lines per attempt, bytes against each cap, and the first and last line's times", async () => {
    const { id, token, queue } = await running();
    const t0 = api.clock.now();
    await write(id, token, [line("a", "info", { at: t0 + 1 }), line("b", "warn"), line("too long", "error", { message: "x".repeat(9000) })]);
    await api.broker.fail(id, token, new Error("boom"));
    await api.system.promoteDelayed(api.clock.now() + 1, 10);
    const second = (await api.broker.claim([queue], "w"))!;
    await write(id, second.token, [line("c", "debug"), line("d", "error", { at: t0 + 9 })]);
    const res = await get(`/v1/jobs/${id}/logs/summary`);
    expect(res.status).toBe(200);
    const size = jobLogSize({ message: "a" });
    const tenantBytes = Number((await raw(api.system, "SELECT bytes FROM {job_log_usage} WHERE tenant_id = 'default'"))[0]!.bytes);
    expect(res.body).toEqual({
      jobId: id,
      jobState: "active",
      lines: 4,
      levels: { debug: 1, info: 1, warn: 1, error: 1 },
      dropped: 1,
      bytes: 4 * size,
      pruned: null,
      firstAt: new Date(t0 + 1).toISOString(),
      lastAt: new Date(t0 + 9).toISOString(),
      attempts: [
        { attempt: 1, jobAttempt: 1, startedAt: expect.any(String), lines: 2, levels: { debug: 0, info: 1, warn: 1, error: 0 }, bytes: 2 * size, dropped: 1, prunedAt: null },
        { attempt: 2, jobAttempt: 2, startedAt: expect.any(String), lines: 2, levels: { debug: 1, info: 0, warn: 0, error: 1 }, bytes: 2 * size, dropped: 0, prunedAt: null },
      ],
      caps: {
        line: { limitBytes: 8192 },
        attempt: { limitBytes: 1_048_576, usedBytes: 2 * size },
        job: { limitBytes: 4_194_304, usedBytes: 4 * size },
        tenant: { limitBytes: 1_073_741_824, usedBytes: tenantBytes },
      },
    });
    expect(tenantBytes).toBeGreaterThanOrEqual(4 * size);
  });

  it("caps: the tenant's own where it set them, the server's settings for the rest", async () => {
    await api.system.setTenantJobLogCaps(tenantId("bravo"), { lineBytes: 300, tenantBytes: 5_000_000 }, api.clock.now());
    const job = await api.conveyor.sibling(tenantId("bravo")).enqueue({ queue: "q", name: "x" });
    const res = await api.req("GET", `/v1/jobs/${job.id}/logs/summary`, { token: bravoReader });
    expect(res.body.caps).toEqual({
      line: { limitBytes: 300 },
      attempt: { limitBytes: 1_048_576, usedBytes: 0 },
      job: { limitBytes: 4_194_304, usedBytes: 0 },
      tenant: { limitBytes: 5_000_000, usedBytes: 0 },
    });
  });

  it("a job without lines: zeros and no times; no such job: 404", async () => {
    const job = await api.conveyor.enqueue({ queue: "quiet", name: "x" });
    expect((await get(`/v1/jobs/${job.id}/logs/summary`)).body).toMatchObject({ lines: 0, dropped: 0, bytes: 0, levels: { debug: 0, info: 0, warn: 0, error: 0 }, firstAt: null, lastAt: null, attempts: [] });
    expect((await get("/v1/jobs/no-such-job/logs/summary")).body).toEqual(errorBody("not_found", "job no-such-job not found"));
  });

  it("comes from the counters, not from reading the lines: lines removed behind the store's back are still counted", async () => {
    const { id, token } = await running();
    await write(id, token, Array.from({ length: 50 }, (_, i) => line(`m${i}`, i % 2 ? "info" : "debug")));
    await raw(api.system, `DELETE FROM {job_logs} WHERE job_id = '${id}'`);
    const summary = (await get(`/v1/jobs/${id}/logs/summary`)).body;
    expect(summary).toMatchObject({ lines: 50, levels: { debug: 25, info: 25, warn: 0, error: 0 }, firstAt: null, lastAt: null });
    expect((await get(`/v1/jobs/${id}/logs`)).body.items).toEqual([]);
  });
});
