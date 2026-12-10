// Queue hours on PostgreSQL, held to the SQLite store's rules (docs/queue-hours.md). The same
// claims run on every backend: SQLite, PGlite, and a real server with CONVEYOR_TEST_DATABASE_URL.
// A queue closed at the claim's time (the claiming process's clock, through hoursAt) hands out
// nothing: its jobs stay as they are, use no attempts and no rate-limit token; paused comes
// first, then hours, then concurrency; running jobs are left alone. Then, on PostgreSQL: the look
// before the transaction leaves closed queues out (no transaction), a change of hours landing
// between that look and the queue's lock is seen by the claim, and hours move with an export
// from SQLite and an import into PostgreSQL (an export of schema version 41, without them, too).
import type { PGlite } from "@electric-sql/pglite";
import { DatabaseSync, StatementSync } from "node:sqlite";
import { PassThrough, Readable } from "node:stream";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { queueHoursText, type QueueHours, type QueueHoursInput } from "../../src/core/hours.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import type { QueueSettings } from "../../src/core/types.js";
import { LocalRateLimiter, type RateLimiter } from "../../src/ratelimit/limiter.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION, type Store } from "../../src/storage/store.js";
import { exportSqlite, importPostgres } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const at = (iso: string) => Date.parse(iso);
const LONDON_OFFICE: QueueHoursInput = { timezone: "Europe/London", weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" }] };
/** The tenant gate checks its tenant once and trusts it this long: no lookup lands inside a count. */
const TENANT_CHECK_MS = 10 * 60_000;

// ---------------------------------------------------------------------------------------------
// The backends

interface Opened {
  store: Store;
  close(): Promise<void>;
}

interface Backend {
  name: string;
  postgres: boolean;
  /** Statements a claim taking a job from a queue without hours runs, measured before hours were checked in claims. */
  claimStatements: number;
  /** The same on a queue with a concurrency limit. */
  limitedClaimStatements: number;
  /** The same for a claim that finds the queue empty, or at its limit (store.claimNext: its look only). */
  emptyClaimStatements: number;
  prepare(): Promise<void>;
  teardown(): Promise<void>;
  /** A new, empty store. PostgreSQL: `wrap` goes between it and its connection; `another()` is a second store on the same schema. */
  open(wrap?: (db: Db) => Db): Promise<Opened & { another(): Promise<Opened> }>;
  /** Statements sent to the database while `fn` runs. */
  statements(fn: () => Promise<unknown>): Promise<number>;
}

/** SQLite: every statement run (StatementSync's run, get, all, iterate) and every exec (BEGIN, COMMIT). */
async function sqliteStatements(fn: () => Promise<unknown>): Promise<number> {
  let n = 0;
  const proto = StatementSync.prototype as unknown as Record<string, (...a: unknown[]) => unknown>;
  const spies = ["run", "get", "all", "iterate"].map((m) => {
    const orig = proto[m]!;
    return vi.spyOn(proto, m as never).mockImplementation(function (this: StatementSync, ...a: unknown[]) {
      n++;
      return orig.apply(this, a);
    } as never);
  });
  const exec = DatabaseSync.prototype.exec;
  spies.push(
    vi.spyOn(DatabaseSync.prototype, "exec").mockImplementation(function (this: DatabaseSync, sql: string) {
      n++;
      return exec.call(this, sql);
    }) as never,
  );
  try {
    await fn();
  } finally {
    for (const s of spies) s.mockRestore();
  }
  return n;
}

const sqliteBackend: Backend = {
  name: "SQLite",
  postgres: false,
  claimStatements: 15,
  limitedClaimStatements: 17,
  emptyClaimStatements: 4,
  async prepare() {},
  async teardown() {},
  async open() {
    const tmp = tempDir();
    const store = new SqliteStore(tmp.file(), { tenantCheckMs: TENANT_CHECK_MS });
    const close = async () => {
      await store.close();
      tmp.cleanup();
    };
    return { store, close, another: () => Promise.reject(new Error("not used on SQLite")) };
  },
  statements: sqliteStatements,
};

/** PGlite: every statement as it reaches the database, Parse (extended protocol) or Query (simple). */
function pgliteBackend(): Backend {
  let lite: PGlite | undefined;
  let counting = false;
  let n = 0;
  let schemas = 0;
  return {
    name: "PGlite",
    postgres: true,
    claimStatements: 10,
    limitedClaimStatements: 10,
    emptyClaimStatements: 1,
    async prepare() {
      lite = await createPGlite();
      const target = lite as unknown as { execProtocolRawSync(msg: Uint8Array, ...rest: unknown[]): unknown };
      const orig = target.execProtocolRawSync;
      target.execProtocolRawSync = function (this: unknown, msg: Uint8Array, ...rest: unknown[]) {
        if (counting && (msg[0] === 0x50 || msg[0] === 0x51)) n++; // 'P', 'Q'
        return orig.call(this, msg, ...rest);
      };
    },
    async teardown() {
      await lite?.close();
    },
    async open(wrap = (db) => db) {
      const schema = `qh${++schemas}`;
      const make = (w: (db: Db) => Db) => new PostgresStore({ db: w(pgliteDb(lite!, { shared: true })), schema, tenantCheckMs: TENANT_CHECK_MS });
      const store = make(wrap);
      return {
        store,
        close: async () => {
          await store.close();
          await lite!.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        },
        another: async () => {
          const other = make((db) => db);
          return { store: other, close: () => other.close() };
        },
      };
    },
    async statements(fn) {
      n = 0;
      counting = true;
      try {
        await fn();
      } finally {
        counting = false;
      }
      return n;
    },
  };
}

/** A real server: every query node-postgres sends (BEGIN and COMMIT included). */
function serverBackend(url: string): Backend {
  let admin: Db | undefined;
  return {
    name: "PostgreSQL server",
    postgres: true,
    claimStatements: 8,
    limitedClaimStatements: 8,
    emptyClaimStatements: 1,
    async prepare() {
      admin = await connectPg(url, { poolSize: 2 });
    },
    async teardown() {
      await admin?.close();
    },
    async open(wrap = (db) => db) {
      const schema = testSchema("qh");
      const make = async (w: (db: Db) => Db) => new PostgresStore({ db: w(await connectPg(url, { poolSize: 3 })), schema, tenantCheckMs: TENANT_CHECK_MS });
      const store = await make(wrap);
      return {
        store,
        close: async () => {
          await store.close();
          await admin!.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
        },
        another: async () => {
          const other = await make((db) => db);
          return { store: other, close: () => other.close() };
        },
      };
    },
    async statements(fn) {
      let n = 0;
      const proto = pg.Client.prototype as unknown as { query(...a: unknown[]): unknown };
      const orig = proto.query;
      const spy = vi.spyOn(proto, "query").mockImplementation(function (this: unknown, ...a: unknown[]) {
        n++;
        return orig.apply(this, a);
      } as never);
      try {
        await fn();
      } finally {
        spy.mockRestore();
      }
      return n;
    },
  };
}

const BACKENDS: Backend[] = [sqliteBackend, pgliteBackend(), ...(TEST_DATABASE_URL ? [serverBackend(TEST_DATABASE_URL)] : [])];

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

/** Move a ManualClock forward to `iso` (it only goes forward). */
function to(clock: ManualClock, iso: string): void {
  const ms = at(iso) - clock.now();
  if (ms < 0) throw new Error(`the clock is already past ${iso}`);
  clock.advance(ms);
}

/** Time zone work: Intl lookups (hoursAt reads the wall clock through formatToParts). */
async function tzLookups(fn: () => Promise<unknown>): Promise<number> {
  let n = 0;
  const parts = Intl.DateTimeFormat.prototype.formatToParts;
  const spy = vi.spyOn(Intl.DateTimeFormat.prototype, "formatToParts").mockImplementation(function (this: Intl.DateTimeFormat, d?: Date | number) {
    n++;
    return parts.call(this, d);
  });
  try {
    await fn();
  } finally {
    spy.mockRestore();
  }
  return n;
}

// ---------------------------------------------------------------------------------------------
// Claims, on every backend

describe.each(BACKENDS)("queue hours in claims on $name", (backend) => {
  const opened: Opened[] = [];
  beforeAll(() => backend.prepare(), 60_000);
  afterAll(() => backend.teardown());
  afterEach(async () => {
    for (const o of opened.splice(0)) await o.close();
  });

  async function setup(start: string) {
    const clock = new ManualClock(at(start));
    const o = await backend.open();
    opened.push(o);
    const conveyor = new Conveyor({ store: o.store, clock, config: { leaseMs: HOUR } });
    await conveyor.init();
    const limiter = new RecordingLimiter(new LocalRateLimiter(clock));
    const broker = new Broker(conveyor, { rateLimiter: limiter, random: () => 0.5 });
    const claim = async (...queues: string[]) => {
      let opensAt: string | undefined;
      const lease = await broker.claim(queues, "w", { onClosed: (t) => (opensAt = new Date(t).toISOString()) });
      return { job: lease?.job, lease, opensAt };
    };
    const job = async (id: string) => (await conveyor.getJob(id))!;
    return { clock, store: o.store, conveyor, broker, limiter, claim, job };
  }

  it("a closed queue hands out nothing, also asked directly: its waiting and delayed jobs stay as they are and use no attempts", async () => {
    const { conveyor, claim, job, clock } = await setup("2026-03-02T08:00:00Z"); // Monday, before office hours
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    const waiting = await conveyor.enqueue({ queue: "office", name: "x" });
    const delayed = await conveyor.enqueue({ queue: "office", name: "x", delayMs: 10 * MINUTE });
    for (let i = 0; i < 3; i++) expect(await claim("office")).toEqual({ job: undefined, lease: undefined, opensAt: "2026-03-02T09:00:00.000Z" });
    expect(await conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() })).toBeUndefined();
    expect(await job(waiting.id)).toMatchObject({ state: "waiting", attempts: 0, workerId: null });
    expect(await job(delayed.id)).toMatchObject({ state: "delayed", attempts: 0 });
    expect((await conveyor.jobEvents(waiting.id)).map((e) => e.type)).toEqual(["enqueued"]);
  });

  it("an open queue hands out its jobs; at the closing time it stops, at the opening it starts again", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-02T16:59:59.999Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    expect((await claim("office")).job).toMatchObject({ state: "active", attempts: 1 });
    clock.advance(1);
    expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-03-03T09:00:00.000Z" });
    to(clock, "2026-03-03T08:59:59.999Z");
    expect((await conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() }))?.job).toBeUndefined();
    to(clock, "2026-03-03T09:00:00Z");
    expect((await claim("office")).job).toMatchObject({ state: "active" });
  });

  it("running jobs are left alone when the queue closes: they heartbeat and complete", async () => {
    const { conveyor, broker, claim, clock, job } = await setup("2026-03-02T16:30:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.enqueue({ queue: "office", name: "x" });
    const { lease } = await claim("office");
    to(clock, "2026-03-02T17:30:00Z");
    expect((await claim("office")).job).toBeUndefined();
    expect(await broker.heartbeat(lease!.job.id, lease!.token)).toBe(clock.now() + HOUR);
    await broker.complete(lease!.job.id, lease!.token, { ok: true });
    expect(await job(lease!.job.id)).toMatchObject({ state: "completed", attempts: 1 });
  });

  it("an overnight range: Friday 22:00 to Saturday 06:00 belongs to Friday", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-06T21:59:00Z");
    await conveyor.updateQueue("night", { hours: { timezone: "UTC", weekly: [{ days: ["fri"], from: "22:00", to: "06:00" }] } });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "night", name: "x" });
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-06T22:00:00.000Z" });
    to(clock, "2026-03-06T22:00:00Z");
    expect((await claim("night")).job).toBeDefined();
    to(clock, "2026-03-07T05:59:00Z");
    expect((await claim("night")).job).toBeDefined();
    to(clock, "2026-03-07T06:00:00Z");
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-13T22:00:00.000Z" });
  });

  // Europe/London in 2026: forward on Sunday 29 March at 01:00 GMT, back on Sunday 25 October at 02:00 BST.
  it("Europe/London, 29 March 2026: office hours 09:00 GMT on Friday and 09:00 BST (08:00Z) on Monday; Sunday 00:30-03:00 is open 1h30, through the jump", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-27T16:59:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.updateQueue("night", { hours: { timezone: "Europe/London", weekly: [{ days: ["sun"], from: "00:30", to: "03:00" }] } });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    for (let i = 0; i < 4; i++) await conveyor.enqueue({ queue: "night", name: "x" });
    expect((await claim("office")).job).toBeDefined();
    to(clock, "2026-03-27T17:00:00Z");
    expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-03-30T08:00:00.000Z" });
    to(clock, "2026-03-29T00:29:00Z");
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-03-29T00:30:00.000Z" });
    to(clock, "2026-03-29T00:30:00Z");
    expect((await claim("night")).job).toBeDefined();
    to(clock, "2026-03-29T01:00:00Z"); // the jump: 02:00 BST
    expect((await claim("night")).job).toBeDefined();
    to(clock, "2026-03-29T02:00:00Z"); // 03:00 BST
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-04-04T23:30:00.000Z" });
    to(clock, "2026-03-30T07:59:59.999Z");
    expect((await claim("office")).job).toBeUndefined();
    to(clock, "2026-03-30T08:00:00Z");
    expect((await claim("office")).job).toBeDefined();
  });

  it("Europe/London, 25 October 2026: office hours 09:00 BST (08:00Z) on Friday and 09:00 GMT on Monday; Sunday 00:00-01:30 closes at the first 01:30 and doesn't reopen at the second", async () => {
    const { conveyor, claim, clock } = await setup("2026-10-23T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.updateQueue("night", { hours: { timezone: "Europe/London", weekly: [{ days: ["sun"], from: "00:00", to: "01:30" }] } });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "night", name: "x" });
    expect((await claim("office")).job).toBeDefined();
    to(clock, "2026-10-23T16:00:00Z"); // 17:00 BST
    expect(await claim("office")).toMatchObject({ job: undefined, opensAt: "2026-10-26T09:00:00.000Z" });
    to(clock, "2026-10-25T00:15:00Z"); // 01:15 BST
    expect((await claim("night")).job).toBeDefined();
    to(clock, "2026-10-25T00:30:00Z"); // the first 01:30
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-11-01T00:00:00.000Z" });
    to(clock, "2026-10-25T01:15:00Z"); // 01:15 GMT: inside 00:00-01:30 on the wall clock again
    expect(await claim("night")).toMatchObject({ job: undefined, opensAt: "2026-11-01T00:00:00.000Z" });
    to(clock, "2026-10-26T08:59:00Z");
    expect((await claim("office")).job).toBeUndefined();
    to(clock, "2026-10-26T09:00:00Z");
    expect((await claim("office")).job).toBeDefined();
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

  it("paused wins over open hours (and the store is asked directly too); a paused queue reports no opening", async () => {
    const { conveyor, claim, clock } = await setup("2026-03-02T10:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE, paused: true });
    await conveyor.updateQueue("later", { hours: { timezone: "UTC", weekly: [{ days: ["tue"], from: "09:00", to: "10:00" }] }, paused: true });
    await conveyor.enqueue({ queue: "office", name: "x" });
    await conveyor.enqueue({ queue: "later", name: "x" });
    expect(await claim("office")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    expect(await claim("office", "later")).toEqual({ job: undefined, lease: undefined, opensAt: undefined });
    expect(await conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() })).toBeUndefined();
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
    expect((await claim("office")).job).toBeDefined();
    expect((await claim("office")).job).toBeUndefined();
    expect(limiter.asked).toEqual(["office", "office"]);
  });

  it("one closed and one open queue in the same claim: the open one's job is handed out, even at a lower priority", async () => {
    const { conveyor, claim, clock, job } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    const shut = await conveyor.enqueue({ queue: "office", name: "x", priority: 100 });
    const anytime = await conveyor.enqueue({ queue: "anytime", name: "x", priority: -100 });
    expect((await claim("office", "anytime")).job?.id).toBe(anytime.id);
    await conveyor.enqueue({ queue: "anytime", name: "x" });
    // The store on its own, asked for both: the same.
    expect((await conveyor.store.claimNext({ queues: ["office", "anytime"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() }))?.job.queue).toBe("anytime");
    expect(await job(shut.id)).toMatchObject({ state: "waiting", attempts: 0 });
  });

  it("hours can be set and cleared through updateQueue (audited), and read back as SQLite stores them", async () => {
    const { conveyor, store } = await setup("2026-03-02T10:00:00Z");
    const set = await conveyor.updateQueue("office", { concurrency: 2, hours: LONDON_OFFICE });
    expect(set.hours).toEqual({ timezone: "Europe/London", weekly: LONDON_OFFICE.weekly, blackouts: [] });
    expect((await conveyor.queueSettings("office")).hours).toEqual(set.hours);
    expect((await conveyor.listQueues()).map((q) => q.hours)).toEqual([set.hours]);
    const audit = (await store.listAudit({ tenantId: DEFAULT_TENANT })).items;
    expect(audit[0]).toMatchObject({ action: "queue.update", targetId: "office" });
    expect(await conveyor.updateQueue("office", { hours: null })).toMatchObject({ hours: null, concurrency: 2 });
    // A new queue created with hours (the insert, not the update) keeps them too.
    expect((await conveyor.updateQueue("fresh", { hours: LONDON_OFFICE })).hours).toEqual(set.hours);
    expect((await conveyor.queueSettings("fresh")).hours).toEqual(set.hours);
  });

  it(`a queue with no hours is untouched: ${backend.claimStatements} statements for a claim taking a job (${backend.limitedClaimStatements} with a concurrency limit, ${backend.emptyClaimStatements} on an empty queue), as before hours, and no time zone work`, async () => {
    const { conveyor, broker, clock } = await setup("2026-03-02T10:00:00Z");
    await conveyor.updateQueue("plain", { concurrency: 0 });
    await conveyor.updateQueue("limited", { concurrency: 2 });
    await conveyor.updateQueue("other", { hours: LONDON_OFFICE }); // another queue's hours are no business of these claims
    for (const queue of ["never-configured", "plain", "limited"]) {
      for (let i = 0; i < 2; i++) await conveyor.enqueue({ queue, name: "x" });
      await broker.claim([queue], "warm-up"); // prepares and connects everything once
      let claimed: unknown;
      const statements = await backend.statements(async () => {
        expect(await tzLookups(async () => (claimed = await broker.claim([queue], "w")))).toBe(0);
      });
      expect(claimed, queue).toBeDefined();
      expect(statements, queue).toBe(queue === "limited" ? backend.limitedClaimStatements : backend.claimStatements);
      // Now empty (and "limited" at its limit of 2): the claim ends at its look.
      const empty = await backend.statements(async () => {
        expect(await tzLookups(() => conveyor.store.claimNext({ queues: [queue], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() }))).toBe(0);
      });
      expect(empty, queue).toBeLessThanOrEqual(backend.emptyClaimStatements); // SQLite: 3 or 4 here, by what the queue has set (fair claiming, breakers)
    }
  });

  it.runIf(backend.postgres)("the look before the transaction leaves a closed queue out: a claim on it runs that one statement and opens no transaction", async () => {
    const { conveyor, clock } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    for (let i = 0; i < 3; i++) await conveyor.enqueue({ queue: "office", name: "x" }); // due, but closed
    await conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() });
    const n = await backend.statements(() => conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() }));
    expect(n).toBe(1);
    // Open, the same claim goes through the transaction and takes a job (the store's own count: 8 less the broker's settings read).
    to(clock, "2026-03-02T09:00:00Z");
    const open = await backend.statements(async () => expect(await conveyor.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() })).toBeDefined());
    expect(open).toBe(backend.claimStatements - 1);
  });

  it.runIf(backend.postgres)("a change of hours landing between the look and the queue's lock is seen by the claim", async () => {
    // The claimer's connection runs a hook right after the look (its first query) returns: the
    // other store closes the queue in between, committing before the claim's transaction starts.
    let hook: (() => Promise<void>) | undefined;
    let fired = 0;
    const interposed = (db: Db): Db =>
      new Proxy(db, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          if (prop !== "query") return typeof value === "function" ? value.bind(target) : value;
          return async (sql: string, params?: readonly unknown[]) => {
            const result = await target.query(sql, params);
            if (hook && sql.includes("AS guarded")) {
              const h = hook;
              hook = undefined;
              fired++;
              await h();
            }
            return result;
          };
        },
      });
    const clock = new ManualClock(at("2026-03-02T10:00:00Z"));
    const o = await backend.open(interposed);
    opened.push(o);
    const other = await o.another();
    opened.push(other);
    const claimer = new Conveyor({ store: o.store, clock });
    await claimer.init();
    const changer = new Conveyor({ store: other.store, clock });
    await claimer.updateQueue("office", { hours: LONDON_OFFICE });
    const j = await claimer.enqueue({ queue: "office", name: "x" });
    const claim = () => claimer.store.claimNext({ queues: ["office"], workerId: "w", leaseToken: "t", leaseExpiresAt: clock.now() + HOUR, now: clock.now() });

    // Open at the look; a blackout lands before the lock: nothing is handed out.
    hook = async () => void (await changer.updateQueue("office", { hours: { ...LONDON_OFFICE, blackouts: [{ start: clock.now() - MINUTE, end: clock.now() + HOUR }] } }));
    expect(await claim()).toBeUndefined();
    expect(fired).toBe(1);
    expect(await claimer.getJob(j.id)).toMatchObject({ state: "waiting", attempts: 0 });
    // And a pause the same way (as before hours), then both lifted: the job is handed out.
    await changer.updateQueue("office", { hours: LONDON_OFFICE });
    hook = async () => void (await changer.pause("office"));
    expect(await claim()).toBeUndefined();
    expect(fired).toBe(2);
    await changer.resume("office");
    expect((await claim())?.job.id).toBe(j.id);
  });
});

// ---------------------------------------------------------------------------------------------
// Export from SQLite, import into PostgreSQL

function collect(): { out: PassThrough; text: () => string } {
  const out = new PassThrough();
  const chunks: Buffer[] = [];
  out.on("data", (c: Buffer) => chunks.push(c));
  return { out, text: () => Buffer.concat(chunks).toString("utf8") };
}

describe.each(BACKENDS.filter((b) => b.postgres))("queue hours move from SQLite to $name", (backend) => {
  const opened: Opened[] = [];
  let tmp: ReturnType<typeof tempDir>;
  beforeAll(async () => {
    await backend.prepare();
    tmp = tempDir();
  }, 60_000);
  afterAll(async () => {
    await backend.teardown();
    tmp.cleanup();
  });
  afterEach(async () => {
    for (const o of opened.splice(0)) await o.close();
  });

  const acme = tenantId("acme");
  const BLACKOUT: QueueHoursInput = { timezone: "UTC", weekly: [{ days: ["mon"], from: "00:00", to: "24:00" }], blackouts: [{ start: "2026-03-02T10:00:00Z", end: "2026-03-02T11:00:00Z", label: "acme's deploy" }] };

  it("with an export and an import: every tenant's queue hours, as the same text, and claims on PostgreSQL keep to them", async () => {
    const clock = new ManualClock(at("2026-03-02T08:00:00Z")); // Monday, before office hours
    const file = tmp.file(`hours-${backend.name.replace(/\W/g, "")}.db`);
    const source = new SqliteStore(file);
    const conveyor = new Conveyor({ store: source, clock });
    await conveyor.init();
    await source.insertTenant({ id: acme, name: "Acme", status: "active", createdAt: clock.now(), updatedAt: clock.now() });
    const acmeConveyor = await conveyor.forTenant(acme);
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE, concurrency: 3 });
    await conveyor.updateQueue("plain", { concurrency: 1 });
    await acmeConveyor.updateQueue("office", { hours: BLACKOUT });
    await conveyor.enqueue({ queue: "office", name: "x" });
    await acmeConveyor.enqueue({ queue: "office", name: "x" });
    const expected = {
      default: [(await conveyor.queueSettings("office")).hours, null],
      acme: [(await acmeConveyor.queueSettings("office")).hours],
    };
    const rawText = (db: DatabaseSync) => db.prepare("SELECT tenant_id, name, hours FROM queues ORDER BY tenant_id, name").all();
    const sourceRows = rawText(source.db);
    const exported = collect();
    await exportSqlite(source.db, exported.out);
    await source.close();
    expect(exported.text()).toContain('"hours"');

    const o = await backend.open();
    opened.push(o);
    const report = await importPostgres(o.store as PostgresStore, Readable.from([exported.text()]));
    expect(report.ok).toBe(true);
    expect(report.tables.find((t) => t.table === "queues")).toMatchObject({ ok: true, target: { rows: 3 } });
    const target = o.store as PostgresStore;
    expect((await target.db.query(`SELECT tenant_id, name, hours FROM "${target.schema}".queues ORDER BY tenant_id, name`)).rows).toEqual(sourceRows);

    const restored = new Conveyor({ store: target, clock });
    const restoredAcme = await restored.forTenant(acme);
    expect((await restored.listQueues()).map((q) => q.hours)).toEqual(expected.default);
    expect((await restoredAcme.listQueues()).map((q) => q.hours)).toEqual(expected.acme);
    // Claims on the restored PostgreSQL database keep to them.
    const broker = new Broker(restored);
    const acmeBroker = new Broker(restoredAcme);
    expect(await broker.claim(["office"], "w")).toBeUndefined(); // 08:00: London office closed
    expect(await acmeBroker.claim(["office"], "w")).toBeDefined(); // Monday, before acme's blackout
    to(clock, "2026-03-02T09:00:00Z");
    expect(await broker.claim(["office"], "w")).toBeDefined();
    await restoredAcme.enqueue({ queue: "office", name: "x" });
    to(clock, "2026-03-02T10:30:00Z");
    expect(await acmeBroker.claim(["office"], "w")).toBeUndefined(); // acme's blackout
  });

  it("an export of schema version 41, made before hours, still imports: its queues have no hours", async () => {
    const file = tmp.file(`v41-${backend.name.replace(/\W/g, "")}.db`);
    const old = new DatabaseSync(file);
    for (let i = 0; i < 41; i++) old.exec(MIGRATIONS[i]!);
    old.exec("PRAGMA user_version = 41");
    const T = at("2026-03-02T08:00:00Z");
    old.prepare(
      "INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id) VALUES ('emails', 0, 3, 0, 0, 5, ?, ?, 'default')",
    ).run(T, T);
    old.prepare("INSERT INTO jobs (id, queue, name, state, run_at, created_at, updated_at, tenant_id) VALUES ('job-1', 'emails', 'send', 'waiting', ?, ?, ?, 'default')").run(T, T, T);
    const exported = collect();
    await exportSqlite(old, exported.out);
    old.close();
    const header = JSON.parse(exported.text().split("\n")[0]!) as { schemaVersion: number; tables: { name: string; columns: string[] }[] };
    expect(header.schemaVersion).toBe(41);
    expect(header.tables.find((t) => t.name === "queues")!.columns).not.toContain("hours");

    const o = await backend.open();
    opened.push(o);
    const target = o.store as PostgresStore;
    const report = await importPostgres(target, Readable.from([exported.text()]));
    expect(report.ok).toBe(true);
    expect((await target.migrationStatus()).version).toBe(SCHEMA_VERSION);
    // Verified again later, against the same file (before anything changes it): still the same.
    expect((await importPostgres(target, Readable.from([exported.text()]), { verifyOnly: true })).ok).toBe(true);
    const restored = new Conveyor({ store: target, clock: new ManualClock(T) });
    expect(await restored.queueSettings("emails")).toMatchObject({ concurrency: 3, defaultMaxAttempts: 5, hours: null });
    expect((await new Broker(restored).claim(["emails"], "w"))?.job.id).toBe("job-1");
    // Older than 41 is still refused, as before.
    const forty = exported.text().replace('"schemaVersion":41', '"schemaVersion":40');
    const fresh = await backend.open();
    opened.push(fresh);
    await expect(importPostgres(fresh.store as PostgresStore, Readable.from([forty]))).rejects.toThrow("the export is of schema version 40");
  });

  it("hours set on PostgreSQL read back as SQLite stores them (the same queueHoursText)", async () => {
    const o = await backend.open();
    opened.push(o);
    const conveyor = new Conveyor({ store: o.store, clock: new ManualClock(at("2026-03-02T08:00:00Z")) });
    await conveyor.init();
    const hours = (await conveyor.updateQueue("office", { hours: { ...LONDON_OFFICE, blackouts: [{ start: "2026-12-24T00:00:00Z", end: "2026-12-27T00:00:00Z", label: "Christmas" }] } })).hours as QueueHours;
    const target = o.store as PostgresStore;
    const stored = (await target.db.query<{ hours: string }>(`SELECT hours FROM "${target.schema}".queues WHERE name = 'office'`)).rows[0]!.hours;
    expect(stored).toBe(queueHoursText(hours));
  });
});
