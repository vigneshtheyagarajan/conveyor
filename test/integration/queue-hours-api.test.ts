// Queue hours next to everything else a queue does, and through the HTTP API and the CLI.
//
// On every backend (SQLite, PGlite, a real server with CONVEYOR_TEST_DATABASE_URL): a closed
// queue still has its due delayed and retrying jobs promoted (they wait, unclaimed); the reaper
// ends expired leases and the retry path runs as usual; a running job finishes normally after the
// close; a closed queue takes no concurrency slot and no rate-limit token, and at the opening its
// waiting jobs go out in their usual order, within the concurrency limit.
//
// The API (SQLite): hours on PUT /v1/queues/:name, GET and DELETE /v1/queues/:name/hours, the
// queue view's open state (from the clock, never written), GET /v1/queues/:name/hours/preview,
// tenants kept apart, changes audited. The CLI: queue-hours, -set (a file or flags), -clear,
// -preview, each printing JSON, each with --tenant.
import { writeFileSync } from "node:fs";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { main } from "../../src/cli/index.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { QueueHoursInput } from "../../src/core/hours.js";
import type { TenantId } from "../../src/core/tenant.js";
import type { QueueSettings } from "../../src/core/types.js";
import { LocalRateLimiter, type RateLimiter } from "../../src/ratelimit/limiter.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { startApi, type Api } from "./api-harness.js";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const at = (iso: string) => Date.parse(iso);
const LONDON_OFFICE: QueueHoursInput = { timezone: "Europe/London", weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" }] };
const LONDON_OFFICE_STORED = { timezone: "Europe/London", weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" }], blackouts: [] };

/** Move a ManualClock forward to `when` (it only goes forward). */
function to(clock: ManualClock, when: string): void {
  const ms = at(when) - clock.now();
  if (ms < 0) throw new Error(`the clock is already past ${when}`);
  clock.advance(ms);
}

/** A rate limiter that records every queue it was asked for a token. */
class RecordingLimiter implements RateLimiter {
  readonly asked: string[] = [];
  constructor(private inner: RateLimiter) {}
  async acquire(tenant: TenantId, queue: QueueSettings) {
    this.asked.push(queue.name);
    return this.inner.acquire(tenant, queue);
  }
  release(tenant: TenantId, queue: string) {
    return this.inner.release(tenant, queue);
  }
  retryAfterMs(tenant: TenantId, queue: string) {
    return this.inner.retryAfterMs(tenant, queue);
  }
}

// ---------------------------------------------------------------------------------------------
// Next to promotion, the reaper, leases, concurrency and rate limits: on every backend

const SPECS: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

describe.each(SPECS)("queue hours next to the rest of a queue on $name", (spec) => {
  const harnesses: StoreHarness[] = [];
  beforeAll(async () => {
    await spec.prepare?.();
  }, 60_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  afterEach(async () => {
    for (const h of harnesses.splice(0)) await h.cleanup();
  });

  async function setup(start: string, leaseMs = HOUR) {
    const harness = await spec.create();
    harnesses.push(harness);
    const clock = new ManualClock(at(start));
    const conveyor = new Conveyor({ store: harness.store, clock, config: { leaseMs } });
    await conveyor.init();
    const limiter = new RecordingLimiter(new LocalRateLimiter(clock));
    const broker = new Broker(conveyor, { rateLimiter: limiter, random: () => 0.5 });
    const maintenance = new Maintenance(conveyor, { random: () => 0.5 });
    const job = async (id: string) => (await conveyor.getJob(id))!;
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    return { clock, conveyor, broker, limiter, maintenance, job };
  }

  it("a closed queue still has its due delayed and retrying jobs promoted: they wait, and go out in order at the opening", async () => {
    // Monday 2 March 2026, 16:58 GMT: open until 17:00.
    const { clock, conveyor, broker, maintenance, job } = await setup("2026-03-02T16:58:00Z");
    const retrying = await conveyor.enqueue({ queue: "office", name: "x" });
    const lease = await broker.claim(["office"], "w");
    await broker.fail(lease!.job.id, lease!.token, new Error("flaky"), { retryInMs: MINUTE }); // due 16:59
    const delayed = await conveyor.enqueue({ queue: "office", name: "x", delayMs: 4 * MINUTE }); // due 17:02
    expect((await job(retrying.id)).state).toBe("delayed");
    to(clock, "2026-03-02T17:05:00Z"); // closed
    expect(await maintenance.promote()).toBe(2);
    expect(await job(retrying.id)).toMatchObject({ state: "waiting", attempts: 1, lastError: "flaky" });
    expect(await job(delayed.id)).toMatchObject({ state: "waiting", attempts: 0 });
    expect(await broker.claim(["office"], "w")).toBeUndefined();
    to(clock, "2026-03-03T09:00:00Z");
    expect((await broker.claim(["office"], "w"))?.job).toMatchObject({ id: retrying.id, attempts: 2 }); // due first
    expect((await broker.claim(["office"], "w"))?.job).toMatchObject({ id: delayed.id, attempts: 1 });
  });

  it("the reaper ends an expired lease while the queue is closed; the retry waits for the opening", async () => {
    const { clock, conveyor, broker, maintenance, job } = await setup("2026-03-02T16:30:00Z", 45 * MINUTE);
    const j = await conveyor.enqueue({ queue: "office", name: "x" });
    expect((await broker.claim(["office"], "w"))?.job.id).toBe(j.id); // lease until 17:15
    to(clock, "2026-03-02T17:20:00Z"); // closed, and the worker never came back
    expect(await maintenance.reap()).toBe(1);
    const reaped = await job(j.id);
    expect(reaped).toMatchObject({ state: "delayed", attempts: 1, leaseToken: null });
    expect(reaped.lastError).toMatch(/^lease expired; worker w may have crashed or stalled/);
    expect((await conveyor.jobEvents(j.id)).map((e) => e.type)).toContain("lease_expired");
    to(clock, "2026-03-02T17:30:00Z");
    expect(await maintenance.promote()).toBe(1);
    expect((await job(j.id)).state).toBe("waiting");
    expect(await broker.claim(["office"], "w")).toBeUndefined();
    to(clock, "2026-03-03T09:00:00Z");
    expect((await broker.claim(["office"], "w"))?.job).toMatchObject({ id: j.id, attempts: 2 });
  });

  it("a job running when its queue closes finishes normally: progress, heartbeat, complete", async () => {
    const { clock, conveyor, broker, job } = await setup("2026-03-02T16:59:00Z");
    await conveyor.enqueue({ queue: "office", name: "x" });
    const lease = (await broker.claim(["office"], "w"))!;
    to(clock, "2026-03-02T17:30:00Z");
    await broker.progress(lease.job.id, lease.token, 0.5);
    expect(await broker.heartbeat(lease.job.id, lease.token)).toBe(clock.now() + HOUR);
    expect(await broker.complete(lease.job.id, lease.token, { done: true })).toMatchObject({ state: "completed", attempts: 1, result: { done: true } });
    expect((await job(lease.job.id)).finishedAt).toBe(clock.now());
  });

  it("a closed queue takes no concurrency slot and no rate-limit token; at the opening its jobs go out in their usual order, within the limit", async () => {
    const { clock, conveyor, broker, limiter } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { concurrency: 2, rateLimitMax: 10, rateLimitIntervalMs: HOUR });
    const ids: string[] = [];
    for (const priority of [0, 5, 0, 5, 1]) {
      ids.push((await conveyor.enqueue({ queue: "office", name: "x", priority })).id);
      clock.advance(1000); // distinct run times, in enqueue order
    }
    for (let i = 0; i < 4; i++) expect(await broker.claim(["office"], "w")).toBeUndefined();
    expect(limiter.asked).toEqual([]);
    expect(await conveyor.store.countActive("office")).toBe(0);
    to(clock, "2026-03-02T09:00:00Z");
    // Priority first, then run time: the two 5s, then the 1, then the two 0s.
    const first = (await broker.claim(["office"], "w"))!;
    const second = (await broker.claim(["office"], "w"))!;
    expect(await broker.claim(["office"], "w")).toBeUndefined(); // the limit: 2 running
    expect([first.job.id, second.job.id]).toEqual([ids[1], ids[3]]);
    const order = [first.job.id, second.job.id];
    await broker.complete(first.job.id, first.token);
    await broker.complete(second.job.id, second.token);
    for (let i = 0; i < 3; i++) {
      const next = (await broker.claim(["office"], "w"))!;
      order.push(next.job.id);
      await broker.complete(next.job.id, next.token);
    }
    expect(order).toEqual([ids[1], ids[3], ids[4], ids[0], ids[2]]);
    // Tokens were only asked for once it was open: the six claims from 09:00 (one of which the limit turned away).
    expect(limiter.asked).toEqual(Array(6).fill("office"));
  });
});

// ---------------------------------------------------------------------------------------------
// The HTTP API (SQLite)

describe("queue hours in the HTTP API", () => {
  let api: Api;
  beforeEach(async () => {
    // The harness's clock starts on Monday 5 January 2026, 12:00 UTC (GMT: inside office hours).
    api = await startApi({ tokens: { admin: ["admin"], reader: ["jobs:read"], worker: ["workers"] }, systemTokens: ["ops"] });
  });
  afterEach(async () => {
    await api.close();
  });
  const auditCount = async () => (await api.system.listAudit({ limit: 500 })).items.length;

  it("PUT /v1/queues/:name takes hours (an object, or null to remove them); bad ones are a 400 that changes nothing", async () => {
    const put = await api.req("PUT", "/v1/queues/office", { as: "admin", body: { concurrency: 3, hours: LONDON_OFFICE } });
    expect(put.status).toBe(200);
    expect(put.body).toMatchObject({ name: "office", concurrency: 3, hours: LONDON_OFFICE_STORED });
    for (const [hours, message] of [
      ["x", "hours must be an object or null"],
      [[], "hours must be an object or null"],
      [{ timezone: "+01:00", weekly: LONDON_OFFICE.weekly }, 'hours.timezone "+01:00" is not an IANA time zone'],
      [{ timezone: "UTC", weekly: [] }, "hours.weekly must not be empty"],
    ] as const) {
      const res = await api.req("PUT", "/v1/queues/office", { as: "admin", body: { concurrency: 9, hours } });
      expect(res.status, JSON.stringify(hours)).toBe(400);
      expect(res.body.error).toMatchObject({ code: "validation_error" });
      expect(res.body.error.message).toContain(message);
    }
    expect((await api.req("GET", "/v1/queues/office/hours", { as: "reader" })).body.hours).toEqual(LONDON_OFFICE_STORED);
    expect((await api.req("GET", "/v1/queues/office", { as: "reader" })).body.concurrency).toBe(3);
    const cleared = await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: null } });
    expect(cleared.body).toMatchObject({ hours: null, concurrency: 3 });
  });

  it("the queue view shows the hours and whether the queue is open now, worked out from the clock and never written", async () => {
    await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: LONDON_OFFICE } });
    const before = (await api.req("GET", "/v1/queues/office", { as: "reader" })).body;
    expect(before).toMatchObject({ hours: LONDON_OFFICE_STORED, open: true, closedBy: null, opensAt: null, closesAt: at("2026-01-05T17:00:00Z") });
    const audits = await auditCount();
    api.clock.advance(5 * HOUR); // 17:00: closed
    const after = (await api.req("GET", "/v1/queues/office", { as: "reader" })).body;
    expect(after).toMatchObject({ open: false, closedBy: "hours", opensAt: at("2026-01-06T09:00:00Z"), closesAt: null });
    expect(after.updatedAt).toBe(before.updatedAt); // nothing written at the closing
    expect((await api.req("GET", "/v1/queues", { as: "reader" })).body.items).toEqual([expect.objectContaining({ name: "office", open: false, closedBy: "hours" })]);
    expect(await auditCount()).toBe(audits);
    // Paused comes first.
    await api.req("POST", "/v1/queues/office/pause", { as: "admin" });
    api.clock.advance(17 * HOUR); // Tuesday 10:00: open by its hours
    expect((await api.req("GET", "/v1/queues/office", { as: "reader" })).body).toMatchObject({ open: false, closedBy: "paused", opensAt: null });
  });

  it("GET and DELETE /v1/queues/:name/hours show and remove them", async () => {
    expect((await api.req("GET", "/v1/queues/office/hours", { as: "reader" })).body).toEqual({
      queue: "office",
      hours: null,
      paused: false,
      at: api.clock.now(),
      open: true,
      closedBy: null,
      opensAt: null,
      closesAt: null,
    });
    await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: { ...LONDON_OFFICE, blackouts: [{ start: "2026-01-05T11:00:00Z", end: "2026-01-05T13:00:00Z", label: "deploy" }] } } });
    expect((await api.req("GET", "/v1/queues/office/hours", { as: "reader" })).body).toMatchObject({ open: false, closedBy: "blackout", opensAt: at("2026-01-05T13:00:00Z") });
    expect((await api.req("DELETE", "/v1/queues/office/hours", { as: "reader" })).status).toBe(403);
    const cleared = await api.req("DELETE", "/v1/queues/office/hours", { as: "admin" });
    expect(cleared.status).toBe(200);
    expect(cleared.body).toMatchObject({ queue: "office", hours: null, open: true });
    expect((await api.req("GET", "/v1/queues/office", { as: "reader" })).body.hours).toBeNull();
    expect((await api.req("GET", "/v1/queues/bad name/hours", { as: "reader" })).status).toBe(400);
  });

  it("GET /v1/queues/:name/hours/preview lists the next openings and closings in the queue's time zone: 5 by default, at most 20", async () => {
    await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: LONDON_OFFICE } });
    const def = (await api.req("GET", "/v1/queues/office/hours/preview", { as: "reader" })).body;
    expect(def).toMatchObject({ queue: "office", timezone: "Europe/London", paused: false, from: api.clock.now(), open: true });
    expect(def.changes.map((c: { iso: string; open: boolean }) => [c.iso, c.open])).toEqual([
      ["2026-01-05T17:00:00.000Z", false],
      ["2026-01-06T09:00:00.000Z", true],
      ["2026-01-06T17:00:00.000Z", false],
      ["2026-01-07T09:00:00.000Z", true],
      ["2026-01-07T17:00:00.000Z", false],
    ]);
    expect(def.changes[0].at).toBe(at("2026-01-05T17:00:00Z"));
    // Across the clocks going forward (29 March 2026): 09:00 BST is 08:00Z.
    const spring = (await api.req("GET", "/v1/queues/office/hours/preview?from=2026-03-27T12:00:00Z&count=4", { as: "reader" })).body;
    expect(spring.changes.map((c: { iso: string }) => c.iso)).toEqual(["2026-03-27T17:00:00.000Z", "2026-03-30T08:00:00.000Z", "2026-03-30T16:00:00.000Z", "2026-03-31T08:00:00.000Z"]);
    // From a time in ms, and from an ISO time with an offset.
    expect((await api.req("GET", `/v1/queues/office/hours/preview?from=${at("2026-03-27T12:00:00Z")}&count=1`, { as: "reader" })).body.changes[0].iso).toBe("2026-03-27T17:00:00.000Z");
    expect((await api.req("GET", "/v1/queues/office/hours/preview?from=2026-03-27T18:00%2B01:00&count=1", { as: "reader" })).body).toMatchObject({ open: false, changes: [{ iso: "2026-03-30T08:00:00.000Z" }] });
    expect((await api.req("GET", "/v1/queues/office/hours/preview?count=20", { as: "reader" })).body.changes).toHaveLength(20);
    for (const bad of ["count=21", "count=0", "count=-1", "count=2.5", "count=abc", "count=", "from=yesterday", "from=2026-03-27T12:00:00", "from=99999999999999999"]) {
      const res = await api.req("GET", `/v1/queues/office/hours/preview?${bad}`, { as: "reader" });
      expect(res.status, bad).toBe(400);
      expect(res.body.error.code, bad).toBe("validation_error");
    }
    expect((await api.req("GET", "/v1/queues/office/hours/preview?count=21", { as: "reader" })).body.error.message).toBe("count must be an integer from 1 to 20");
    // A queue without hours never changes.
    expect((await api.req("GET", "/v1/queues/plain/hours/preview", { as: "reader" })).body).toMatchObject({ timezone: null, open: true, changes: [] });
  });

  it("one tenant's hours never show up for another, nor close its queue of the same name; each tenant's changes are audited in its own log as queue.update", async () => {
    const as = (token: string) => ({ token });
    expect((await api.req("POST", "/v1/tenants", { as: "ops", body: { id: "acme" } })).status).toBe(201);
    const minted = await api.req("POST", "/v1/tenants/acme/tokens", { as: "ops", body: { name: "acme-admin", scopes: ["admin", "workers"] } });
    const acme = minted.body.secret as string;
    // acme closes its queue "q" (a blackout over now); the default tenant's "q" has no hours.
    const put = await api.req("PUT", "/v1/queues/q", { ...as(acme), body: { hours: { blackouts: [{ start: api.clock.now() - HOUR, end: api.clock.now() + HOUR, label: "acme only" }] } } });
    expect(put.status).toBe(200);
    expect((await api.req("GET", "/v1/queues/q/hours", as(acme))).body).toMatchObject({ open: false, closedBy: "blackout" });
    expect((await api.req("GET", "/v1/queues/q/hours", { as: "reader" })).body).toMatchObject({ hours: null, open: true });
    expect((await api.req("GET", "/v1/queues/q", { as: "reader" })).body.hours).toBeNull();
    expect((await api.req("GET", "/v1/queues/q/hours/preview", { as: "reader" })).body.changes).toEqual([]);
    // Jobs: the default tenant's q hands out, acme's doesn't.
    await api.req("POST", "/v1/jobs", { as: "admin", body: { queue: "q", name: "x" } });
    await api.req("POST", "/v1/jobs", { ...as(acme), body: { queue: "q", name: "x" } });
    expect((await api.req("POST", "/v1/leases", { ...as(acme), body: { queues: ["q"], workerId: "w" } })).status).toBe(204);
    expect((await api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w" } })).status).toBe(201);
    // acme clears them; both changes are in acme's audit log, as queue.update by its token, and not in the default tenant's.
    expect((await api.req("DELETE", "/v1/queues/q/hours", as(acme))).body).toMatchObject({ hours: null, open: true });
    const acmeAudit = (await api.req("GET", "/v1/audit", as(acme))).body.items.filter((e: { action: string }) => e.action === "queue.update");
    expect(acmeAudit).toEqual([
      expect.objectContaining({ tenantId: "acme", action: "queue.update", targetId: "q", actor: { kind: "tenant", tokenId: minted.body.id }, requestId: expect.any(String) }),
      expect.objectContaining({ tenantId: "acme", action: "queue.update", targetId: "q" }),
    ]);
    const ownAudit = (await api.req("GET", "/v1/audit", { as: "admin" })).body.items;
    expect(ownAudit.filter((e: { action: string }) => e.action === "queue.update")).toEqual([]);
  });
});

// ---------------------------------------------------------------------------------------------
// The CLI (SQLite)

describe("queue hours in the CLI", () => {
  let tmp: ReturnType<typeof tempDir>;
  let db: string;
  beforeEach(() => {
    tmp = tempDir();
    db = tmp.file();
    vi.stubEnv("CONVEYOR_DB", "");
    vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
    vi.stubEnv("CONVEYOR_DATABASE_URL", "");
    vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    tmp.cleanup();
  });

  async function cli(...args: string[]) {
    const out: string[] = [];
    const err: string[] = [];
    const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
    const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
    try {
      const code = await main([...args, "--db", db]);
      return { code, stdout: out.join(""), stderr: err.join(""), json: () => JSON.parse(out.join("")) };
    } finally {
      o.mockRestore();
      e.mockRestore();
    }
  }

  it("queue-hours-set from flags, queue-hours, queue-hours-preview and queue-hours-clear, each printing JSON", async () => {
    const set = await cli("queue-hours-set", "office", "--tz", "Europe/London", "--weekly", "mon-fri@09:00-17:00", "--weekly", "sat@22:00-02:00", "--blackout", "2026-12-24T00:00Z/2026-12-27T00:00Z/Christmas / Boxing Day");
    expect(set.code).toBe(0);
    expect(set.json()).toMatchObject({
      queue: "office",
      hours: {
        timezone: "Europe/London",
        weekly: [
          { days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" },
          { days: ["sat"], from: "22:00", to: "02:00" },
        ],
        blackouts: [{ start: at("2026-12-24T00:00:00Z"), end: at("2026-12-27T00:00:00Z"), label: "Christmas / Boxing Day" }],
      },
    });
    const shown = await cli("queue-hours", "office");
    expect(shown.json()).toMatchObject({ queue: "office", hours: set.json().hours, paused: false });
    expect(typeof shown.json().open).toBe("boolean");
    const preview = await cli("queue-hours-preview", "office", "--from", "2026-03-27T12:00:00Z", "--count", "3");
    expect(preview.code).toBe(0);
    expect(preview.json().changes.map((c: { iso: string; open: boolean }) => [c.iso, c.open])).toEqual([
      ["2026-03-27T17:00:00.000Z", false],
      ["2026-03-28T22:00:00.000Z", true], // Saturday 22:00 GMT
      ["2026-03-29T01:00:00.000Z", false], // Sunday 02:00 BST: the clocks went forward at 01:00 GMT
    ]);
    const cleared = await cli("queue-hours-clear", "office");
    expect(cleared.json()).toMatchObject({ queue: "office", hours: null, open: true });
    // Also printed as JSON without --json, and a weekend range wraps (fri-mon).
    expect((await cli("queue-hours-set", "office", "--tz", "UTC", "--weekly", "fri-mon@00:00-24:00")).json().hours.weekly).toEqual([{ days: ["sun", "mon", "fri", "sat"], from: "00:00", to: "24:00" }]);
  });

  it("queue-hours-set from a JSON file (or stdin as -), replacing the hours as a whole", async () => {
    const file = tmp.file("hours.json");
    writeFileSync(file, JSON.stringify({ timezone: "America/New_York", weekly: [{ days: ["tue"], from: "08:00", to: "12:00" }] }));
    await cli("queue-hours-set", "office", "--tz", "UTC", "--weekly", "mon@09:00-10:00");
    const res = await cli("queue-hours-set", "office", file);
    expect(res.code).toBe(0);
    expect(res.json().hours).toEqual({ timezone: "America/New_York", weekly: [{ days: ["tue"], from: "08:00", to: "12:00" }], blackouts: [] });
  });

  it("refuses what doesn't check out, with a message, changing nothing", async () => {
    await cli("queue-hours-set", "office", "--tz", "UTC", "--weekly", "mon@09:00-10:00");
    const before = (await cli("queue-hours", "office")).json().hours;
    const file = tmp.file("hours.json");
    writeFileSync(file, "{}");
    for (const [args, message] of [
      [["queue-hours-set", "office", file, "--tz", "UTC"], "queue-hours-set takes a JSON file or --tz/--weekly/--blackout, not both"],
      [["queue-hours-set", "office"], "queue-hours-set needs a JSON file (or -) or --tz"],
      [["queue-hours-set", "office", "--tz", "UTC", "--weekly", "monday 9-5"], "--weekly monday 9-5: expected days@HH:MM-HH:MM"],
      [["queue-hours-set", "office", "--tz", "UTC", "--weekly", "mon-xyz@09:00-10:00"], "mon-xyz is not a day or a range of days"],
      [["queue-hours-set", "office", "--weekly", "mon@09:00-10:00"], "hours.timezone is required with weekly ranges"],
      [["queue-hours-set", "office", "--tz", "+01:00", "--weekly", "mon@09:00-10:00"], 'hours.timezone "+01:00" is not an IANA time zone'],
      [["queue-hours-set", "office", "--tz", "UTC", "--blackout", "2026-12-24T00:00Z"], "--blackout 2026-12-24T00:00Z: expected start/end[/label]"],
      [["queue-hours-set", "office", tmp.file("missing.json")], "could not read hours from"],
      [["queue-hours-preview", "office", "--count", "21"], "count must be an integer from 1 to 20"],
      [["queue-hours-preview", "office", "--from", "tomorrow"], "--from must be an ISO 8601 date-time with Z or an offset"],
    ] as const) {
      const res = await cli(...args);
      expect(res.code, args.join(" ")).toBe(1);
      expect(res.stderr, args.join(" ")).toContain(message);
    }
    expect((await cli("queue-hours", "office")).json().hours).toEqual(before);
  });

  it("--tenant: each tenant's hours are its own, and the changes are audited in its log as queue.update by the CLI", async () => {
    expect((await cli("tenants", "create", "acme")).code).toBe(0);
    expect((await cli("queue-hours-set", "q", "--tenant", "acme", "--tz", "UTC", "--weekly", "mon@09:00-10:00")).code).toBe(0);
    expect((await cli("queue-hours", "q", "--tenant", "acme")).json().hours).toMatchObject({ timezone: "UTC" });
    expect((await cli("queue-hours", "q")).json().hours).toBeNull();
    expect((await cli("queue-hours-preview", "q")).json().changes).toEqual([]);
    expect((await cli("queue-hours-preview", "q", "--tenant", "acme", "--count", "2")).json().changes).toHaveLength(2);
    expect((await cli("queue-hours-clear", "q", "--tenant", "acme")).json().hours).toBeNull();
    const audit = (await cli("audit", "--tenant", "acme", "--json")).json() as { action: string; actor: string; target: string }[];
    expect(audit.filter((e) => e.action === "queue.update").map((e) => [e.actor, e.target])).toEqual([
      ["cli", "q"],
      ["cli", "q"],
    ]);
    expect(((await cli("audit", "--json")).json() as { action: string }[]).filter((e) => e.action === "queue.update")).toEqual([]);
    expect((await cli("queue-hours", "q", "--tenant", "nobody")).code).toBe(1);
  });
});
