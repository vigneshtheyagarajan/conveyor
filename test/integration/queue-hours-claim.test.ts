// Queue hours in claims, on SQLite (docs/queue-hours.md, slice 2; PostgreSQL still refuses to set
// hours). A queue closed at the claim's time (the claiming process's clock, through hoursAt) hands
// out nothing: its jobs stay as they are and use no attempts, and it takes no rate-limit token.
// Hours are checked after the pause; running jobs are left alone. When every queue a worker polls
// is closed, it sleeps until the first opens (at most maxPollMs, plus a little random delay).
import { DatabaseSync, StatementSync } from "node:sqlite";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { QueueHoursInput } from "../../src/core/hours.js";
import type { TenantId } from "../../src/core/tenant.js";
import type { QueueSettings } from "../../src/core/types.js";
import { LocalRateLimiter, type RateLimiter } from "../../src/ratelimit/limiter.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { OPENING_JITTER_MS, Worker } from "../../src/worker/worker.js";
import { memoryLogger } from "../helpers.js";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const at = (iso: string) => Date.parse(iso);
/** Move a ManualClock forward to `iso` (it only goes forward). */
function to(clock: ManualClock, iso: string): void {
  const ms = at(iso) - clock.now();
  if (ms < 0) throw new Error(`the clock is already past ${iso}`);
  clock.advance(ms);
}

const LONDON_OFFICE: QueueHoursInput = { timezone: "Europe/London", weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" }] };

/** A rate limiter that records every queue it was asked for a token. */
class RecordingLimiter implements RateLimiter {
  readonly asked: string[] = [];
  constructor(private inner: RateLimiter) {}
  async acquire(tenantId: TenantId, queue: QueueSettings) {
    this.asked.push(queue.name);
    return this.inner.acquire(tenantId, queue);
  }
  release(tenantId: TenantId, queue: string) {
    return this.inner.release(tenantId, queue);
  }
  retryAfterMs(tenantId: TenantId, queue: string) {
    return this.inner.retryAfterMs(tenantId, queue);
  }
}

const open: SqliteStore[] = [];
afterEach(async () => {
  vi.restoreAllMocks();
  for (const s of open.splice(0)) if (s.db.isOpen) await s.close();
});

async function setup(start: string) {
  const clock = new ManualClock(at(start));
  const { logger, records } = memoryLogger();
  const store = new SqliteStore(":memory:");
  open.push(store);
  const conveyor = new Conveyor({ store, clock, logger, config: { leaseMs: HOUR, heartbeatMs: 200 } });
  await conveyor.init();
  const limiter = new RecordingLimiter(new LocalRateLimiter(clock));
  const broker = new Broker(conveyor, { rateLimiter: limiter, random: () => 0.5 });
  /** Claim from `queues`; the lease's job (or undefined) and the opening onClosed reported (or undefined). */
  const claim = async (...queues: string[]) => {
    let opensAt: string | undefined;
    const lease = await broker.claim(queues, "w", { onClosed: (t) => (opensAt = new Date(t).toISOString()) });
    return { job: lease?.job, lease, opensAt };
  };
  const job = async (id: string) => (await conveyor.getJob(id))!;
  return { clock, store, conveyor, broker, limiter, records, claim, job };
}

describe("a claim on SQLite and queue hours", () => {
  it("a closed queue hands out nothing: its waiting and delayed jobs stay as they are and use no attempts", async () => {
    // Monday 2 March 2026, 08:00 UTC (GMT): before office hours.
    const { conveyor, store, claim, job, clock } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    const waiting = await conveyor.enqueue({ queue: "office", name: "x" });
    const delayed = await conveyor.enqueue({ queue: "office", name: "x", delayMs: 10 * MINUTE });
    for (let i = 0; i < 3; i++) expect(await claim("office")).toEqual({ job: undefined, lease: undefined, opensAt: "2026-03-02T09:00:00.000Z" });
    // The store decides on its own too (the broker's look is only a first one).
    expect(await store.forTenant(conveyor.tenant).claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() })).toBeUndefined();
    expect(await job(waiting.id)).toMatchObject({ state: "waiting", attempts: 0, workerId: null });
    expect(await job(delayed.id)).toMatchObject({ state: "delayed", attempts: 0 });
    expect((await conveyor.jobEvents(waiting.id)).map((e) => e.type)).toEqual(["enqueued"]);
  });

  it("an open queue hands out its jobs; at the closing time it stops, at the opening it starts again", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-02T16:59:59.999Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    expect((await claim("office")).job).toMatchObject({ state: "active", attempts: 1 });
    clock.advance(1); // 17:00:00.000: closed (ranges end exclusive)
    expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-03-03T09:00:00.000Z" });
    clock.advance(16 * HOUR - 1); // Tuesday 08:59:59.999
    expect((await claim("office")).job).toBeUndefined();
    clock.advance(1); // 09:00:00.000
    expect((await claim("office")).job).toMatchObject({ state: "active" });
  });

  it("running jobs are left alone when the queue closes: they heartbeat and complete", async () => {
    const { conveyor, broker, claim, clock, job } = await setup("2026-03-02T16:30:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.enqueue({ queue: "office", name: "x" });
    const { lease } = await claim("office");
    clock.advance(HOUR); // 17:30, closed
    expect((await claim("office")).job).toBeUndefined();
    expect(await broker.heartbeat(lease!.job.id, lease!.token)).toBe(clock.now() + HOUR);
    await broker.complete(lease!.job.id, lease!.token, { ok: true });
    expect(await job(lease!.job.id)).toMatchObject({ state: "completed", attempts: 1 });
  });

  it("an overnight range: Friday 22:00 to Saturday 06:00 belongs to Friday", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-06T21:59:00Z"); // Friday
    await conveyor.updateQueue("night", { hours: { timezone: "UTC", weekly: [{ days: ["fri"], from: "22:00", to: "06:00" }] } });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "night", name: "x" });
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-06T22:00:00.000Z" });
    clock.advance(MINUTE); // 22:00
    expect((await claim("night")).job).toBeDefined();
    clock.advance(7 * HOUR + 59 * MINUTE); // Saturday 05:59, past midnight
    expect((await claim("night")).job).toBeDefined();
    clock.advance(MINUTE); // Saturday 06:00
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-13T22:00:00.000Z" });
  });

  // Europe/London in 2026: forward on Sunday 29 March at 01:00 GMT (01:00-01:59 never shows),
  // back on Sunday 25 October at 02:00 BST (01:00-01:59 shows twice).
  describe("Europe/London, 29 March 2026 (clocks go forward)", () => {
    it("office hours: 09:00 GMT on Friday, 09:00 BST (08:00Z) on Monday", async () => {
      const { conveyor, claim, clock } = await setup("2026-03-27T16:59:00Z");
      await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
      for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
      expect((await claim("office")).job).toBeDefined(); // Friday 16:59 GMT
      clock.advance(MINUTE);
      expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-03-30T08:00:00.000Z" });
      to(clock, "2026-03-30T07:59:59.999Z");
      expect((await claim("office")).job).toBeUndefined();
      to(clock, "2026-03-30T08:00:00Z");
      expect((await claim("office")).job).toBeDefined();
    });

    it("a range across the skipped hour, Sunday 00:30-03:00: open from 00:30 GMT, through the jump, until 03:00 BST (02:00Z)", async () => {
      const { conveyor, claim, clock } = await setup("2026-03-29T00:29:00Z");
      await conveyor.updateQueue("night", { hours: { timezone: "Europe/London", weekly: [{ days: ["sun"], from: "00:30", to: "03:00" }] } });
      for (let i = 0; i < 5; i++) await conveyor.enqueue({ queue: "night", name: "x" });
      expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-29T00:30:00.000Z" });
      to(clock, "2026-03-29T00:30:00Z");
      expect((await claim("night")).job).toBeDefined();
      to(clock, "2026-03-29T01:00:00Z"); // the jump: 02:00 BST
      expect((await claim("night")).job).toBeDefined();
      to(clock, "2026-03-29T01:59:59.999Z");
      expect((await claim("night")).job).toBeDefined();
      to(clock, "2026-03-29T02:00:00Z"); // 03:00 BST: an hour and a half after it opened
      expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-04-04T23:30:00.000Z" }); // next Sunday 00:30 BST
    });
  });

  describe("Europe/London, 25 October 2026 (clocks go back)", () => {
    it("office hours: 09:00 BST (08:00Z) on Friday, 09:00 GMT on Monday", async () => {
      const { conveyor, claim, clock } = await setup("2026-10-23T08:00:00Z");
      await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
      for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
      expect((await claim("office")).job).toBeDefined(); // Friday 09:00 BST
      to(clock, "2026-10-23T16:00:00Z"); // 17:00 BST
      expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-10-26T09:00:00.000Z" });
      to(clock, "2026-10-26T08:59:00Z");
      expect((await claim("office")).job).toBeUndefined();
      to(clock, "2026-10-26T09:00:00Z");
      expect((await claim("office")).job).toBeDefined();
    });

    it("a range ending in the repeated hour, Sunday 00:00-01:30: closes at the first 01:30 and doesn't reopen at the second 01:00-01:30", async () => {
      const { conveyor, claim, clock } = await setup("2026-10-25T00:15:00Z"); // 01:15 BST
      await conveyor.updateQueue("night", { hours: { timezone: "Europe/London", weekly: [{ days: ["sun"], from: "00:00", to: "01:30" }] } });
      for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "night", name: "x" });
      expect((await claim("night")).job).toBeDefined();
      to(clock, "2026-10-25T00:30:00Z"); // the first 01:30 (BST)
      expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-11-01T00:00:00.000Z" });
      to(clock, "2026-10-25T01:15:00Z"); // 01:15 GMT: the wall clock is inside 00:00-01:30 again
      expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-11-01T00:00:00.000Z" });
    });
  });

  it("a blackout closes the queue inside its hours; it opens again when the blackout ends", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-02T10:00:00Z");
    await conveyor.updateQueue("office", { hours: { ...LONDON_OFFICE, blackouts: [{ start: "2026-03-02T10:30:00Z", end: "2026-03-02T11:00:00Z", label: "deploy" }] } });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    expect((await claim("office")).job).toBeDefined();
    to(clock, "2026-03-02T10:30:00Z");
    expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-03-02T11:00:00.000Z" });
    to(clock, "2026-03-02T11:00:00Z");
    expect((await claim("office")).job).toBeDefined();
  });

  it("paused wins over open hours, and a paused queue's hours aren't looked at (no opening is reported)", async () => {
    const { conveyor, claim } = await setup("2026-03-02T10:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE, paused: true });
    await conveyor.updateQueue("later", { hours: { timezone: "UTC", weekly: [{ days: ["tue"], from: "09:00", to: "10:00" }] }, paused: true });
    await conveyor.enqueue({ queue: "office", name: "x" });
    await conveyor.enqueue({ queue: "later", name: "x" });
    expect(await claim("office")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    // Paused and closed by its hours: paused, so no opening to wait for.
    expect(await claim("later")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    expect(await claim("office", "later")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    await conveyor.resume("office");
    expect((await claim("office")).job).toBeDefined();
  });

  it("a closed queue takes no rate-limit token: its bucket is full when it opens", async () => {
    const { conveyor, claim, clock, limiter } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE, rateLimitMax: 1, rateLimitIntervalMs: HOUR });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    for (let i = 0; i < 5; i++) expect((await claim("office")).job).toBeUndefined();
    expect(limiter.asked).toEqual([]);
    to(clock, "2026-03-02T09:00:00Z");
    expect((await claim("office")).job).toBeDefined(); // the one token
    expect((await claim("office")).job).toBeUndefined(); // none left this hour
    expect(limiter.asked).toEqual(["office", "office"]);
  });

  it("one closed and one open queue in the same claim: the open one's job is handed out, even at a lower priority", async () => {
    const { conveyor, claim, limiter, job } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    const shut = await conveyor.enqueue({ queue: "office", name: "x", priority: 100 });
    const anytime = await conveyor.enqueue({ queue: "anytime", name: "x", priority: -100 });
    const got = await claim("office", "anytime");
    expect(got.job?.id).toBe(anytime.id);
    expect(got.opensAt).toBeUndefined(); // not every queue was closed
    expect(limiter.asked).toEqual(["anytime"]);
    expect(await job(shut.id)).toMatchObject({ state: "waiting", attempts: 0 });
    // Open but empty next to closed: nothing, and no opening either (the open queue may get work any moment).
    expect(await claim("office", "anytime")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    // Both closed: the earlier opening.
    await conveyor.updateQueue("anytime", { hours: { timezone: "UTC", weekly: [{ days: ["mon"], from: "08:30", to: "09:00" }] } });
    expect((await claim("office", "anytime")).opensAt).toBe("2026-03-02T08:30:00.000Z");
  });

  it("hours that can't be read close their queue (the broker logs it); the other queues are still served", async () => {
    const { conveyor, store, claim, records, clock } = await setup("2026-03-02T10:00:00Z");
    await conveyor.updateQueue("bad", { hours: LONDON_OFFICE });
    // Enqueued first: an enqueue reads the queue's settings too, and fails on such a row.
    const stuck = await conveyor.enqueue({ queue: "bad", name: "x" });
    const fine = await conveyor.enqueue({ queue: "good", name: "x" });
    store.db.prepare("UPDATE queues SET hours = '{\"timezone\":\"Mars/Olympus\"}' WHERE name = 'bad'").run();
    expect((await claim("bad", "good")).job?.id).toBe(fine.id);
    expect(records).toContainEqual(expect.objectContaining({ level: "error", msg: "queue hours can't be read; the queue is closed until they are set again", queue: "bad" }));
    // The store fails closed on its own as well.
    expect(await store.forTenant(conveyor.tenant).claimNext({ queues: ["bad"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() })).toBeUndefined();
    expect((await conveyor.getJob(stuck.id))?.state).toBe("waiting");
  });

  describe("a queue with no hours is untouched", () => {
    /** SQL statements run (every statement executed, and BEGIN/COMMIT) and Intl time zone lookups made by `fn`. */
    async function counted(fn: () => Promise<unknown>): Promise<{ statements: string[]; tzLookups: number }> {
      const statements: string[] = [];
      let tzLookups = 0;
      const proto = StatementSync.prototype as unknown as Record<string, (...a: unknown[]) => unknown>;
      for (const m of ["run", "get", "all", "iterate"]) {
        const orig = proto[m]!;
        vi.spyOn(proto, m as never).mockImplementation(function (this: StatementSync, ...a: unknown[]) {
          statements.push(this.sourceSQL);
          return orig.apply(this, a);
        } as never);
      }
      const exec = DatabaseSync.prototype.exec;
      vi.spyOn(DatabaseSync.prototype, "exec").mockImplementation(function (this: DatabaseSync, sql: string) {
        statements.push(sql);
        return exec.call(this, sql);
      });
      const parts = Intl.DateTimeFormat.prototype.formatToParts;
      vi.spyOn(Intl.DateTimeFormat.prototype, "formatToParts").mockImplementation(function (this: Intl.DateTimeFormat, d?: Date | number) {
        tzLookups++;
        return parts.call(this, d);
      });
      try {
        await fn();
      } finally {
        vi.restoreAllMocks();
      }
      return { statements, tzLookups };
    }

    // Measured before the claim looked at hours, on this branch (fair claiming and circuit breakers
    // add statements of their own): 15 statements for a claim that takes a job from a
    // queue without hours (settings row or not), 13 with a concurrency limit, 2 for a claim that
    // finds the queue empty; no Intl lookup. The same after it.
    it.each([
      ["without a settings row", 15, undefined],
      ["with settings and no limit", 15, { concurrency: 0 }],
      ["with a concurrency limit", 17, { concurrency: 2 }],
    ] as const)("a claim taking a job from a queue %s: %i statements, as before hours, and no time zone work", async (_what, expected, settings) => {
      const { conveyor, broker } = await setup("2026-03-02T10:00:00Z");
      if (settings) await conveyor.updateQueue("q", settings);
      // A queue with hours next to it is no business of this claim's.
      await conveyor.updateQueue("other", { hours: LONDON_OFFICE });
      await conveyor.enqueue({ queue: "q", name: "x" });
      await broker.claim(["q"], "w"); // prepares every statement once
      await conveyor.enqueue({ queue: "q", name: "x" });
      const { statements, tzLookups } = await counted(async () => expect(await broker.claim(["q"], "w")).toBeDefined());
      expect(statements).toHaveLength(expected);
      expect(tzLookups).toBe(0);
      // And the store's claim on an empty queue: its lock-free look, a few statements, as many as fair claiming and breakers need.
      const empty = await counted(() => conveyor.store.claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: at("2026-03-03T00:00:00Z"), now: at("2026-03-02T10:00:00Z") }));
      expect(empty.statements.length).toBeLessThanOrEqual(4);
      expect(empty.tzLookups).toBe(0);
    });

    it("claims at any time, like every queue before hours", async () => {
      const { conveyor, claim, clock } = await setup("2026-03-01T03:00:00Z"); // a Sunday night
      for (let i = 0; i < 2; i++) await conveyor.enqueue({ queue: "q", name: "x" });
      expect((await claim("q")).job).toBeDefined();
      to(clock, "2026-10-25T01:30:00Z");
      expect((await claim("q")).job).toBeDefined();
    });
  });
});

describe("a worker whose queues are closed", () => {
  /** A started worker whose sleeps between polls are recorded; `onSleep` decides each sleep. */
  async function startWorker(start: string, opts: { queues: string[]; maxPollMs: number }, onSleep: (ms: number, n: number, real: (ms: number) => Promise<void>) => Promise<void>) {
    const env = await setup(start);
    const handled: string[] = [];
    const handlers = new HandlerRegistry().register("x", async ({ job }) => {
      handled.push(job.queue);
    });
    const worker = new Worker(env.broker, { queues: opts.queues, handlers, pollMs: 10, maxPollMs: opts.maxPollMs, random: () => 0.5 });
    const sleeps: number[] = [];
    const target = worker as unknown as { idle(ms: number): Promise<void> };
    const real = target.idle.bind(worker);
    vi.spyOn(target, "idle").mockImplementation((ms: number) => {
      sleeps.push(ms);
      return onSleep(ms, sleeps.length, real);
    });
    return { ...env, worker, sleeps, handled };
  }
  const jitter = Math.floor(0.5 * OPENING_JITTER_MS);

  it("sleeps until the first opening plus the random delay, then serves the queue", async () => {
    let env!: Awaited<ReturnType<typeof startWorker>>;
    // 3 s before Monday 09:00 GMT. The first sleep stands for those 3 s passing; later ones are real.
    env = await startWorker("2026-03-02T08:59:57Z", { queues: ["office"], maxPollMs: 60_000 }, async (ms, n, real) => {
      if (n === 1) return void env.clock.advance(ms);
      return real(ms);
    });
    await env.conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    const j = await env.conveyor.enqueue({ queue: "office", name: "x" });
    env.worker.start();
    await vi.waitFor(async () => expect((await env.job(j.id)).state).toBe("completed"), { timeout: 5000 });
    expect(env.sleeps[0]).toBe(3000 + jitter);
    await env.worker.stop();
  });

  it("sleeps at most maxPollMs (plus the random delay) when the opening is further off", async () => {
    const env = await startWorker("2026-03-02T06:00:00Z", { queues: ["office"], maxPollMs: 2000 }, async (_ms, _n, real) => real(5));
    await env.conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await env.conveyor.enqueue({ queue: "office", name: "x" });
    env.worker.start();
    await vi.waitFor(() => expect(env.sleeps.length).toBeGreaterThanOrEqual(3));
    await env.worker.stop();
    // Straight to the cap every time, no backoff from pollMs.
    expect(env.sleeps.slice(0, 3)).toEqual([2000 + jitter, 2000 + jitter, 2000 + jitter]);
  });

  it("polling a closed and an open queue, it serves the open one at once and keeps its usual backoff", async () => {
    const env = await startWorker("2026-03-02T06:00:00Z", { queues: ["office", "anytime"], maxPollMs: 60_000 }, async (_ms, _n, real) => real(5));
    await env.conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await env.conveyor.enqueue({ queue: "office", name: "x" });
    const a = await env.conveyor.enqueue({ queue: "anytime", name: "x" });
    env.worker.start();
    await vi.waitFor(async () => expect((await env.job(a.id)).state).toBe("completed"));
    await vi.waitFor(() => expect(env.sleeps.length).toBeGreaterThanOrEqual(3));
    await env.worker.stop();
    expect(env.handled).toEqual(["anytime"]);
    expect(env.sleeps.slice(0, 3)).toEqual([10, 20, 40]);
  });
});
