// The circuit breaker where people touch it (docs/circuit-breaker.md): its events, the wake-ups
// when it closes, the HTTP API, the CLI, and that none of it crosses tenants.
//
// - Events and wake-ups run through Conveyor on every backend: SQLite, PostgreSQL in PGlite, and a
//   real server when CONVEYOR_TEST_DATABASE_URL is set (which adds what needs real connections:
//   NOTIFY to another process, and a claim never waiting for an outcome being counted).
// - The API runs over real HTTP (api-harness.ts, SQLite); the CLI on a SQLite file.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { main } from "../../src/cli/index.js";
import { DEFAULT_BREAKER } from "../../src/core/breaker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import type { BreakerView, Scope } from "../../src/core/types.js";
import { createToken } from "../../src/api/auth.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { Store, TenantStore } from "../../src/storage/store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { tempDir } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { startApi, errorBody, type Api } from "./api-harness.js";
import { failEventsOf, stopFailing } from "./outbox-contract.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const Q = "guarded";
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Wait until `check` holds (real time), or fail after `ms`. */
async function until(check: () => Promise<boolean> | boolean, ms = 5_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await sleep(10);
  }
}

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

for (const spec of specs) {
  const server = spec.name === "PostgresStore (server)";
  describe(`circuit breaker events and wake-ups: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let store: TenantStore;
    let clock: ManualClock;
    let conveyor: Conveyor;
    let broker: Broker;
    /** Breaker events on the bus: [type, queue, tenant, data]. */
    let bus: unknown[][];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      system = h.store;
      await system.migrate();
      store = system.forTenant(DEFAULT_TENANT);
      clock = new ManualClock(T);
      conveyor = new Conveyor({ store: system, clock, config: { webhookAllowPrivate: true } });
      broker = new Broker(conveyor, { random: () => 0.5 });
      bus = [];
      conveyor.events.onAny((event, ...args) => {
        if (event.startsWith("queue.breaker_")) bus.push([event, ...args]);
      });
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** The breaker events in the log: [type, queue, data, at, tenant]. */
    async function logged(): Promise<unknown[][]> {
      await system.sequenceEvents(100_000);
      return (await system.listEvents()).filter((e) => e.type.startsWith("queue.breaker_")).map((e) => [e.type, e.queue, e.data, e.at, e.tenantId]);
    }
    /** Every event type in the log, in order. */
    const types = async () => (await system.sequenceEvents(100_000), (await system.listEvents()).map((e) => e.type));

    /** A new job of `queue`, claimed now (it is the only one waiting), and how its attempt ends. */
    async function attempt(outcome: "fail" | "complete", queue = Q) {
      await conveyor.enqueue({ queue, name: "x", maxAttempts: 10 });
      const lease = (await broker.claim([queue], "w"))!;
      expect(lease, "a job was handed out").toBeDefined();
      return outcome === "fail" ? broker.fail(lease.job.id, lease.token, "down", { retryInMs: 60_000 }) : broker.complete(lease.job.id, lease.token);
    }

    it("threshold: counted the moment each outcome is recorded, and queue.breaker_opened with the window's numbers, after the failure's own events", async () => {
      await conveyor.setBreaker(Q, { minCalls: 4, failureRate: 0.5 });
      await attempt("complete");
      expect(await store.getBreaker(Q)).toMatchObject({ state: "closed", calls: 1, failures: 0 });
      await attempt("fail");
      expect(await store.getBreaker(Q)).toMatchObject({ state: "closed", calls: 2, failures: 1 });
      await attempt("complete");
      expect(await store.getBreaker(Q)).toMatchObject({ state: "closed", calls: 3, failures: 1 });
      clock.advance(10);
      await attempt("fail"); // 4 calls, 2 failures: 0.5
      const at = T + 10;
      const opened = { reason: "threshold", failureRate: 0.5, calls: 4, failures: 2, openUntil: at + DEFAULT_BREAKER.cooldownMs };
      expect(bus).toEqual([["queue.breaker_opened", Q, DEFAULT_TENANT, { ...opened, at }]]);
      expect(await logged()).toEqual([["queue.breaker_opened", Q, { queue: Q, ...opened }, at, DEFAULT_TENANT]]);
      expect((await types()).slice(-3)).toEqual(["job.failed", "job.retrying", "queue.breaker_opened"]);
    });

    it("half-open records nothing; a failed probe: queue.breaker_opened (probe_failed) with the doubled cool-down; successful probes: queue.breaker_closed (probes_succeeded)", async () => {
      await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000, probes: 2 });
      await attempt("fail");
      clock.advance(1_000);
      const halfOpen = await store.getBreaker(Q);
      await conveyor.enqueue({ queue: Q, name: "p1" });
      const p1 = (await broker.claim([Q], "w"))!;
      expect(await store.getBreaker(Q)).toEqual(halfOpen); // no write, no event
      expect(bus).toHaveLength(1);
      await broker.complete(p1.job.id, p1.token); // one probe of two succeeded: nothing yet
      expect(bus).toHaveLength(1);
      clock.advance(5);
      await attempt("fail"); // the second probe fails
      expect(bus.at(-1)).toEqual(["queue.breaker_opened", Q, DEFAULT_TENANT, { reason: "probe_failed", failureRate: 0.5, calls: 2, failures: 1, openUntil: clock.now() + 2_000, at: clock.now() }]);
      clock.advance(2_000);
      await attempt("complete");
      clock.advance(5);
      await attempt("complete");
      expect(bus.at(-1)).toEqual(["queue.breaker_closed", Q, DEFAULT_TENANT, { reason: "probes_succeeded", at: clock.now() }]);
      expect((await logged()).map(([type, , data]) => [type, (data as { reason: string }).reason])).toEqual([
        ["queue.breaker_opened", "threshold"],
        ["queue.breaker_opened", "probe_failed"],
        ["queue.breaker_closed", "probes_succeeded"],
      ]);
    });

    it("an operator: forced (with the closed window's numbers) and reset; forcing a forced one, resetting a closed one, turning it on, changing or removing it record nothing", async () => {
      await conveyor.setBreaker(Q, { minCalls: 10 });
      await attempt("fail");
      await attempt("complete");
      await attempt("fail");
      clock.advance(7);
      await conveyor.forceOpenBreaker(Q);
      await conveyor.forceOpenBreaker(Q);
      clock.advance(3);
      await conveyor.resetBreaker(Q);
      await conveyor.resetBreaker(Q);
      await conveyor.setBreaker(Q, { probes: 1 });
      await conveyor.removeBreaker(Q);
      await conveyor.setBreaker(Q, {});
      expect(bus).toEqual([
        ["queue.breaker_opened", Q, DEFAULT_TENANT, { reason: "forced", failureRate: 0.6667, calls: 3, failures: 2, openUntil: null, at: T + 7 }],
        ["queue.breaker_closed", Q, DEFAULT_TENANT, { reason: "reset", at: T + 10 }],
      ]);
      expect(await logged()).toEqual([
        ["queue.breaker_opened", Q, { queue: Q, reason: "forced", failureRate: 0.6667, calls: 3, failures: 2, openUntil: null }, T + 7, DEFAULT_TENANT],
        ["queue.breaker_closed", Q, { queue: Q, reason: "reset" }, T + 10, DEFAULT_TENANT],
      ]);
    });

    it("in the same transaction as the state change: when the event can't be written, neither the outcome nor the breaker's change is recorded", async () => {
      await conveyor.setBreaker(Q, { minCalls: 1 });
      await conveyor.enqueue({ queue: Q, name: "x" });
      const lease = (await broker.claim([Q], "w"))!;
      const before = await store.getBreaker(Q);
      await failEventsOf(system, "queue.breaker_opened");
      try {
        await expect(broker.fail(lease.job.id, lease.token, "down")).rejects.toThrow("forced event failure");
        await expect(conveyor.forceOpenBreaker(Q)).rejects.toThrow("forced event failure");
      } finally {
        await stopFailing(system);
      }
      expect(await store.getBreaker(Q)).toEqual(before);
      expect(await store.getJob(lease.job.id)).toMatchObject({ state: "active", leaseToken: lease.token });
      expect(await logged()).toEqual([]);
      expect(bus).toEqual([]);
      // Nothing in the way now: the same failure opens it.
      await broker.fail(lease.job.id, lease.token, "down");
      expect((await store.getBreaker(Q))?.state).toBe("open");
      expect(await logged()).toHaveLength(1);
    });

    it("reaches webhooks that subscribe to them (and to their queue), with openUntil as an ISO time", async () => {
      const bodies: { url: string; body: Record<string, any> }[] = [];
      const dispatcher = new WebhookDispatcher(conveyor, async (url, init) => (bodies.push({ url, body: JSON.parse(String(init.body)) }), new Response("ok")));
      await dispatcher.create({ url: "http://127.0.0.1:9/breakers", events: ["queue.breaker_opened", "queue.breaker_closed"] });
      await dispatcher.create({ url: "http://127.0.0.1:9/everything", events: ["*"], queues: [Q] });
      await dispatcher.create({ url: "http://127.0.0.1:9/other-queue", events: ["*"], queues: ["other"] });
      await dispatcher.create({ url: "http://127.0.0.1:9/jobs-only", events: ["job.failed"] });
      await conveyor.setBreaker(Q, { minCalls: 1 });
      await attempt("fail");
      await conveyor.resetBreaker(Q);
      await system.sequenceEvents(100_000);
      await dispatcher.fanOut();
      while ((await dispatcher.deliverDue()) > 0);
      const breakerBodies = bodies.filter((b) => String(b.body.event).startsWith("queue."));
      expect(breakerBodies.map((b) => [b.url.split("/").pop(), b.body.event]).sort()).toEqual(
        [
          ["breakers", "queue.breaker_opened"],
          ["breakers", "queue.breaker_closed"],
          ["everything", "queue.breaker_opened"],
          ["everything", "queue.breaker_closed"],
        ].sort(),
      );
      const opened = breakerBodies.find((b) => b.body.event === "queue.breaker_opened")!.body;
      expect(opened).toMatchObject({
        event: "queue.breaker_opened",
        createdAt: new Date(T).toISOString(),
        data: { queue: Q, reason: "threshold", failureRate: 1, calls: 1, failures: 1, openUntil: new Date(T + DEFAULT_BREAKER.cooldownMs).toISOString() },
      });
      expect(breakerBodies.find((b) => b.body.event === "queue.breaker_closed")!.body.data).toEqual({ queue: Q, reason: "reset" });
    });

    describe("idle workers find out at once when the breaker closes", () => {
      /** A worker on `Q` that polls only every minute: only a wake-up makes it look sooner. */
      function idleWorker(done: string[]) {
        const handlers = new HandlerRegistry().register("x", async ({ job }) => void done.push(job.id));
        const worker = new Worker(broker, { queues: [Q], handlers, pollMs: 60_000, maxPollMs: 60_000 });
        worker.start();
        return worker;
      }

      it("when it is reset (queue.breaker_closed, reset)", async () => {
        await conveyor.setBreaker(Q, {});
        await conveyor.forceOpenBreaker(Q);
        const job = await conveyor.enqueue({ queue: Q, name: "x" });
        const done: string[] = [];
        const worker = idleWorker(done);
        try {
          await sleep(150); // it looked (the enqueue woke it too): forced open, nothing; it sleeps for a minute
          expect(done).toEqual([]);
          const start = Date.now();
          await conveyor.resetBreaker(Q);
          await until(() => done.length === 1);
          expect(done).toEqual([job.id]);
          expect(Date.now() - start).toBeLessThan(5_000);
        } finally {
          await worker.stop();
        }
      });

      it("when its probes succeed (queue.breaker_closed, probes_succeeded)", async () => {
        await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000, probes: 1 });
        await attempt("fail");
        clock.advance(1_000); // half-open
        const probe = await conveyor.enqueue({ queue: Q, name: "x" });
        const lease = (await broker.claim([Q], "prober"))!; // the probe, taken by another worker
        expect(lease.job.id).toBe(probe.id);
        const waiting = await conveyor.enqueue({ queue: Q, name: "x" });
        const done: string[] = [];
        const worker = idleWorker(done);
        try {
          await sleep(150); // half-open with its one probe running: nothing for it; it sleeps
          expect(done).toEqual([]);
          await broker.complete(lease.job.id, lease.token); // closes it
          await until(() => done.length === 1);
          expect(done).toEqual([waiting.id]);
        } finally {
          await worker.stop();
        }
      });
    });

    describe.runIf(server)("on a real server", () => {
      it("idle workers in another process are woken through NOTIFY when the breaker is reset or its probes close it", async () => {
        const other = await connectPostgresStore(TEST_DATABASE_URL!, { schema: (system as PostgresStore).schema, poolSize: 2 });
        const woken: string[] = [];
        const watch = await other.watchQueues!({ onWake: (queue, tenant) => void woken.push(`${tenant}:${queue}`) });
        try {
          expect(watch).toBeDefined();
          await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000, probes: 1 });
          await conveyor.forceOpenBreaker(Q);
          await sleep(200);
          woken.length = 0;
          await conveyor.resetBreaker(Q);
          await until(() => woken.includes(`default:${Q}`));
          await attempt("fail");
          clock.advance(1_000);
          await sleep(200);
          woken.length = 0;
          await conveyor.enqueue({ queue: Q, name: "probe" }); // wakes too: look only after the close
          const lease = (await broker.claim([Q], "w"))!;
          await sleep(200);
          woken.length = 0;
          await broker.complete(lease.job.id, lease.token);
          await until(() => woken.includes(`default:${Q}`));
        } finally {
          await watch?.close();
          await other.close();
        }
      });

      it("a claim never waits for an outcome being counted: the breaker's row locked by another transaction doesn't hold it up", async () => {
        await conveyor.setBreaker(Q, { minCalls: 100 });
        await conveyor.enqueue({ queue: Q, name: "x" });
        const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
        let release!: () => void;
        const held = new Promise<void>((r) => (release = r));
        let locked!: () => void;
        const isLocked = new Promise<void>((r) => (locked = r));
        const holder = admin.transaction(async (tx) => {
          await tx.query(`SELECT * FROM "${(system as PostgresStore).schema}".queue_breakers WHERE queue = $1 FOR UPDATE`, [Q]);
          locked();
          await held;
        });
        try {
          await isLocked;
          const start = Date.now();
          const claimed = await Promise.race([store.claimNext({ queues: [Q], workerId: "w", leaseToken: "t", leaseExpiresAt: T + 60_000, now: T }), sleep(3_000).then(() => "blocked" as const)]);
          expect(claimed).not.toBe("blocked");
          expect(claimed).toMatchObject({ job: { queue: Q } });
          expect(Date.now() - start).toBeLessThan(1_000);
        } finally {
          release();
          await holder;
          await admin.close();
        }
      });
    });
  });
}

describe("the API", () => {
  let api: Api;
  /** Token secrets: admin and reader of the default tenant; acme-admin, acme-reader, bravo-admin, bravo-reader. */
  const secret: Record<string, string> = {};
  const ACME = tenantId("acme");
  const BRAVO = tenantId("bravo");
  const as = (name: string) => ({ token: secret[name]! });

  beforeEach(async () => {
    api = await startApi({ tokens: { admin: ["admin"], reader: ["jobs:read"], worker: ["workers"] } });
    secret.admin = api.secrets.admin!;
    secret.reader = api.secrets.reader!;
    secret.worker = api.secrets.worker!;
    for (const t of [ACME, BRAVO]) {
      await api.system.insertTenant({ id: t, name: t, status: "active", createdAt: T, updatedAt: T });
      for (const [name, scopes] of Object.entries({ admin: ["admin"], reader: ["jobs:read"], worker: ["workers"] } as Record<string, Scope[]>)) {
        secret[`${t}-${name}`] = (await createToken(api.system.forTenant(t), name, scopes, T)).secret;
      }
    }
  });
  afterEach(async () => {
    await api.close();
  });

  /** A job of `queue` claimed and failed through the worker routes, by `tenant`'s worker. */
  async function failOne(queue: string, tenant = "") {
    const w = as(tenant ? `${tenant}-worker` : "worker");
    await api.req("POST", "/v1/jobs", { ...as(tenant ? `${tenant}-admin` : "admin"), body: { queue, name: "x", maxAttempts: 5 } });
    const lease = await api.req("POST", "/v1/leases", { ...w, body: { queues: [queue], workerId: "w" } });
    expect(lease.status).toBe(201);
    expect((await api.req("POST", `/v1/jobs/${lease.body.job.id}/fail`, { ...w, body: { leaseToken: lease.body.leaseToken, error: "down" } })).status).toBe(200);
  }

  const closedView = (settings: object, since: number): Omit<BreakerView, "settings"> & { settings: object } => ({
    settings: { ...DEFAULT_BREAKER, ...settings },
    state: "closed",
    since,
    openUntil: null,
    cooldownMs: null,
    window: { calls: 0, failures: 0, failureRate: null },
    probeSuccesses: 0,
  });

  it("the queue view shows its breaker: null without one; its settings and state with one, half-open worked out from the clock", async () => {
    expect((await api.req("GET", "/v1/queues/q", as("reader"))).body.breaker).toBeNull();
    const put = await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: { minCalls: 1, cooldownMs: 1_000 } });
    expect(put.status).toBe(200);
    expect(put.body).toEqual({ queue: "q", ...closedView({ minCalls: 1, cooldownMs: 1_000 }, T) });
    expect((await api.req("GET", "/v1/queues/q", as("reader"))).body).toMatchObject({ name: "q", breaker: closedView({ minCalls: 1, cooldownMs: 1_000 }, T) });

    await failOne("q");
    const open = (await api.req("GET", "/v1/queues/q", as("reader"))).body.breaker;
    expect(open).toMatchObject({ state: "open", since: T, openUntil: T + 1_000, cooldownMs: 1_000 });
    const stored = await api.store.getBreaker("q");
    api.clock.advance(1_000);
    expect((await api.req("GET", "/v1/queues/q", as("reader"))).body.breaker).toEqual({ ...open, state: "half_open" });
    expect((await api.req("GET", "/v1/queues/q/breaker", as("reader"))).body).toEqual({ queue: "q", ...open, state: "half_open" });
    expect(await api.store.getBreaker("q")).toEqual(stored); // worked out, not written

    // The list too; a queue without one shows null. So do the settings routes' answers.
    await api.req("POST", "/v1/jobs", { ...as("admin"), body: { queue: "plain", name: "x" } });
    const items = (await api.req("GET", "/v1/queues", as("reader"))).body.items as { name: string; breaker: BreakerView | null }[];
    expect(items.map((q) => [q.name, q.breaker?.state ?? null])).toEqual([
      ["plain", null],
      ["q", "half_open"],
    ]);
    expect((await api.req("PUT", "/v1/queues/q", { ...as("admin"), body: { concurrency: 2 } })).body).toMatchObject({ concurrency: 2, breaker: { state: "half_open" } });
    expect((await api.req("POST", "/v1/queues/q/pause", as("admin"))).body).toMatchObject({ paused: true, breaker: { state: "half_open" } });
    expect((await api.req("POST", "/v1/queues/plain/resume", as("admin"))).body).toMatchObject({ paused: false, breaker: null });
  });

  it("PUT changes only the given settings; an invalid one is refused (400) and changes nothing", async () => {
    await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: { probes: 5 } });
    expect((await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: { minCalls: 7 } })).body.settings).toEqual({ ...DEFAULT_BREAKER, probes: 5, minCalls: 7 });
    for (const [body, message] of [
      [{ probes: 0 }, "breaker.probes must be an integer from 1 to 100, got 0"],
      [{ failureRate: "0.5" }, "breaker.failureRate must be a number greater than 0 and at most 1, got 0.5"],
      [{ cooldownMs: 700_000 }, "breaker.maxCooldownMs (600000) must be at least breaker.cooldownMs (700000)"],
      [{ threshold: 3 }, "unknown breaker setting threshold"],
      [[1], "body must be an object"],
    ] as const) {
      const res = await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body });
      expect({ status: res.status, body: res.body }).toEqual({ status: 400, body: errorBody("validation_error", message) });
    }
    expect((await api.req("GET", "/v1/queues/q/breaker", as("reader"))).body.settings).toEqual({ ...DEFAULT_BREAKER, probes: 5, minCalls: 7 });
  });

  it("force-open and reset answer with the breaker; GET, force-open and reset are 404 for a queue without one; DELETE turns it off", async () => {
    const none = errorBody("not_found", "queue q has no circuit breaker");
    for (const [method, path] of [
      ["GET", "/v1/queues/q/breaker"],
      ["POST", "/v1/queues/q/breaker/force-open"],
      ["POST", "/v1/queues/q/breaker/reset"],
    ] as const) {
      const res = await api.req(method, path, as("admin"));
      expect({ path, status: res.status, body: res.body }).toEqual({ path, status: 404, body: none });
    }
    await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: {} });
    api.clock.advance(5);
    const forced = await api.req("POST", "/v1/queues/q/breaker/force-open", as("admin"));
    expect(forced.body).toMatchObject({ queue: "q", state: "forced_open", since: T + 5, openUntil: null });
    // Forced open: nothing is handed out.
    await api.req("POST", "/v1/jobs", { ...as("admin"), body: { queue: "q", name: "x" } });
    expect((await api.req("POST", "/v1/leases", { ...as("worker"), body: { queues: ["q"], workerId: "w" } })).status).toBe(204);
    api.clock.advance(5);
    expect((await api.req("POST", "/v1/queues/q/breaker/reset", as("admin"))).body).toEqual({ queue: "q", ...closedView({}, T + 10) });
    expect((await api.req("POST", "/v1/leases", { ...as("worker"), body: { queues: ["q"], workerId: "w" } })).status).toBe(201);
    expect((await api.req("DELETE", "/v1/queues/q/breaker", as("admin"))).status).toBe(204);
    expect((await api.req("GET", "/v1/queues/q/breaker", as("reader"))).status).toBe(404);
    expect((await api.req("GET", "/v1/queues/q", as("reader"))).body.breaker).toBeNull();
    expect((await api.req("DELETE", "/v1/queues/q/breaker", as("admin"))).status).toBe(204); // already off
  });

  it("a reader can look but not change it (403); every change is audited as queue.update with the token", async () => {
    expect((await api.req("PUT", "/v1/queues/q/breaker", { ...as("reader"), body: {} })).status).toBe(403);
    await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: {} });
    await api.req("POST", "/v1/queues/q/breaker/force-open", as("admin"));
    await api.req("POST", "/v1/queues/q/breaker/reset", as("admin"));
    await api.req("DELETE", "/v1/queues/q/breaker", as("admin"));
    const audit = (await api.req("GET", "/v1/audit", as("admin"))).body.items as { action: string; targetId: string; actor: { kind: string; tokenId: string } }[];
    const adminTokenId = (await api.store.listTokens()).find((t) => t.name === "admin")!.id;
    expect(audit.filter((a) => a.targetId === "q").map((a) => [a.action, a.actor.kind, a.actor.tokenId])).toEqual(Array(4).fill(["queue.update", "tenant", adminTokenId]));
  });

  it("its events reach the event stream, with the other queue events", async () => {
    const stream = await openStream(`${api.base}/v1/events?types=queue.*`, { authorization: `Bearer ${secret.reader}` });
    try {
      await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: {} });
      await api.req("POST", "/v1/queues/q/breaker/force-open", as("admin"));
      await api.req("POST", "/v1/queues/q/pause", as("admin"));
      await api.req("POST", "/v1/queues/q/breaker/reset", as("admin"));
      await until(() => stream.events().length === 3);
      expect(stream.events().map((m) => [m.event, JSON.parse(m.data!).data])).toEqual([
        ["queue.breaker_opened", { queue: "q", reason: "forced", failureRate: null, calls: 0, failures: 0, openUntil: null }],
        ["queue.paused", { queue: "q" }],
        ["queue.breaker_closed", { queue: "q", reason: "reset" }],
      ]);
    } finally {
      await stream.close();
    }
  });

  describe("tenants: one tenant's breaker, its events and its API calls never show up for another", () => {
    it("the same queue name in two tenants: each sees, changes and trips only its own breaker", async () => {
      await api.req("PUT", "/v1/queues/emails/breaker", { ...as("acme-admin"), body: { minCalls: 1 } });
      await failOne("emails", "acme");
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("acme-reader"))).body.state).toBe("open");
      // Bravo: as if acme's didn't exist, exactly as for a queue nobody has.
      for (const [method, path] of [
        ["GET", "/v1/queues/emails/breaker"],
        ["POST", "/v1/queues/emails/breaker/force-open"],
        ["POST", "/v1/queues/emails/breaker/reset"],
      ] as const) {
        const theirs = await api.req(method, path, as("bravo-admin"));
        const nobodys = await api.req(method, path.replace("emails", "nobodys"), as("bravo-admin"));
        expect({ path, status: theirs.status, body: JSON.parse(theirs.text.replace("emails", "nobodys")) }).toEqual({ path, status: 404, body: nobodys.body });
      }
      expect((await api.req("GET", "/v1/queues/emails", as("bravo-reader"))).body.breaker).toBeNull();
      expect(((await api.req("GET", "/v1/queues", as("bravo-reader"))).body.items as unknown[]).length).toBe(0);
      expect((await api.req("DELETE", "/v1/queues/emails/breaker", as("bravo-admin"))).status).toBe(204);
      // Bravo's own breaker on the same name: its own state, and its jobs aren't held by acme's.
      await api.req("PUT", "/v1/queues/emails/breaker", { ...as("bravo-admin"), body: {} });
      await api.req("POST", "/v1/jobs", { ...as("bravo-admin"), body: { queue: "emails", name: "x" } });
      expect((await api.req("POST", "/v1/leases", { ...as("bravo-worker"), body: { queues: ["emails"], workerId: "b" } })).status).toBe(201);
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("bravo-reader"))).body.state).toBe("closed");
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("acme-reader"))).body.state).toBe("open");
      await api.req("POST", "/v1/queues/emails/breaker/force-open", as("bravo-admin"));
      await api.req("POST", "/v1/queues/emails/breaker/reset", as("acme-admin"));
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("bravo-reader"))).body.state).toBe("forced_open");
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("acme-reader"))).body.state).toBe("closed");
      // The default tenant has none of it.
      expect((await api.req("GET", "/v1/queues/emails/breaker", as("reader"))).status).toBe(404);
      expect(await api.system.forTenant(DEFAULT_TENANT).getBreaker("emails")).toBeUndefined();
    });

    it("each tenant's events: in its log, its event stream, its webhooks and its bus only", async () => {
      const acmeStream = await openStream(`${api.base}/v1/events?types=queue.*`, { authorization: `Bearer ${secret["acme-reader"]}` });
      const bravoStream = await openStream(`${api.base}/v1/events?types=queue.*`, { authorization: `Bearer ${secret["bravo-reader"]}` });
      const onBus: Record<string, string[]> = { acme: [], bravo: [] };
      const acmeConveyor = await api.conveyor.forTenant(ACME);
      const bravoConveyor = await api.conveyor.forTenant(BRAVO);
      for (const [t, c] of [["acme", acmeConveyor], ["bravo", bravoConveyor]] as const) {
        c.events.forTenant(c.tenant).on("queue.breaker_opened", (queue) => void onBus[t]!.push(`queue.breaker_opened:${queue}`));
        c.events.forTenant(c.tenant).on("queue.breaker_closed", (queue) => void onBus[t]!.push(`queue.breaker_closed:${queue}`));
      }
      const bodies: Record<string, string[]> = { acme: [], bravo: [] };
      const dispatcher = new WebhookDispatcher(api.conveyor, async (url, init) => (bodies[url.includes("acme") ? "acme" : "bravo"]!.push(JSON.parse(String(init.body)).event), new Response("ok")));
      await dispatcher.forTenant(acmeConveyor).create({ url: "http://127.0.0.1:9/acme", events: ["*"] });
      await dispatcher.forTenant(bravoConveyor).create({ url: "http://127.0.0.1:9/bravo", events: ["*"] });
      try {
        await api.req("PUT", "/v1/queues/emails/breaker", { ...as("acme-admin"), body: {} });
        await api.req("POST", "/v1/queues/emails/breaker/force-open", as("acme-admin"));
        await api.req("POST", "/v1/queues/emails/breaker/reset", as("acme-admin"));
        await until(() => acmeStream.events().length === 2);
        await sleep(300); // a bravo stream that were sent acme's events would have them by now
        expect(acmeStream.events().map((m) => m.event)).toEqual(["queue.breaker_opened", "queue.breaker_closed"]);
        expect(bravoStream.events()).toEqual([]);
        expect(onBus).toEqual({ acme: ["queue.breaker_opened:emails", "queue.breaker_closed:emails"], bravo: [] });
        const log = async (t: TenantId) => (await api.system.forTenant(t).listEvents()).filter((e) => e.type.startsWith("queue.breaker_")).length;
        expect([await log(ACME), await log(BRAVO), await log(DEFAULT_TENANT)]).toEqual([2, 0, 0]);
        await dispatcher.fanOut();
        while ((await dispatcher.deliverDue()) > 0);
        expect(bodies).toEqual({ acme: ["queue.breaker_opened", "queue.breaker_closed"], bravo: [] });
      } finally {
        await acmeStream.close();
        await bravoStream.close();
      }
    });
  });
});

describe("the CLI", () => {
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
      return { code, stdout: out.join(""), stderr: err.join("") };
    } finally {
      o.mockRestore();
      e.mockRestore();
    }
  }
  const json = (res: { stdout: string }) => JSON.parse(res.stdout);
  async function withStore<T>(fn: (store: SqliteStore) => Promise<T>): Promise<T> {
    const store = new SqliteStore(db);
    try {
      await store.migrate();
      return await fn(store);
    } finally {
      await store.close();
    }
  }

  it("breaker-set, breaker, breaker-open, breaker-reset and breaker-off, each printing the breaker as queue-set prints its queue", async () => {
    expect(await cli("breaker", "q")).toEqual({ code: 0, stdout: "queue q has no circuit breaker\n", stderr: "" });
    expect((await cli("breaker", "q", "--json")).stdout).toBe("null\n");
    const set = await cli("breaker-set", "q", "--failure-rate", "0.25", "--min-calls", "5", "--window", "30000", "--cooldown", "2000", "--max-cooldown", "60000", "--probes", "2");
    expect(set.code).toBe(0);
    expect(json(set)).toMatchObject({ queue: "q", settings: { failureRate: 0.25, minCalls: 5, windowMs: 30_000, cooldownMs: 2_000, maxCooldownMs: 60_000, probes: 2 }, state: "closed" });
    // Only the given settings change.
    expect(json(await cli("breaker-set", "q", "--probes", "3")).settings).toMatchObject({ failureRate: 0.25, probes: 3 });
    expect(json(await cli("breaker", "q"))).toMatchObject({ queue: "q", state: "closed", settings: { probes: 3 } });
    expect(json(await cli("breaker-open", "q"))).toMatchObject({ queue: "q", state: "forced_open", openUntil: null });
    expect(json(await cli("breaker", "q"))).toMatchObject({ state: "forced_open" });
    expect(json(await cli("breaker-reset", "q"))).toMatchObject({ queue: "q", state: "closed", window: { calls: 0, failures: 0 } });
    // queue-set and queues --json show it with the queue.
    expect(json(await cli("queue-set", "q", "--concurrency", "2"))).toMatchObject({ name: "q", concurrency: 2, breaker: { state: "closed" } });
    expect(json(await cli("queues", "--json"))).toMatchObject([{ name: "q", breaker: { state: "closed", settings: { probes: 3 } } }]);
    expect(await cli("breaker-off", "q")).toMatchObject({ code: 0, stdout: "breaker off\n" });
    expect((await cli("breaker", "q")).stdout).toBe("queue q has no circuit breaker\n");
    // Its changes were recorded as events and audited as the CLI's.
    await withStore(async (s) => {
      const events = (await s.listEvents()).filter((e) => e.type.startsWith("queue.breaker_")).map((e) => [e.type, (e.data as { reason: string }).reason]);
      expect(events).toEqual([
        ["queue.breaker_opened", "forced"],
        ["queue.breaker_closed", "reset"],
      ]);
      const audit = (await s.listAudit({})).items.map((a) => [a.action, a.actor.kind]);
      expect(audit).toEqual(Array(6).fill(["queue.update", "cli"]));
    });
  });

  it("usage errors and refusals: exit 1 with the reason", async () => {
    const cases: [string[], string][] = [
      [["breaker"], "error: queue is required\nrun `conveyor --help` for usage\n"],
      [["breaker-set"], "error: queue is required\nrun `conveyor --help` for usage\n"],
      [["breaker-set", "q", "--failure-rate", "half"], 'error: --failure-rate must be a number, got "half"\nrun `conveyor --help` for usage\n'],
      [["breaker-set", "q", "--probes", "2.5"], 'error: --probes must be an integer, got "2.5"\nrun `conveyor --help` for usage\n'],
      [["breaker-set", "q", "--failure-rate", "1.5"], "error: breaker.failureRate must be a number greater than 0 and at most 1, got 1.5\n"],
      [["breaker-set", "q", "--probes", "0"], "error: breaker.probes must be an integer from 1 to 100, got 0\n"],
      [["breaker-open", "q"], "error: queue q has no circuit breaker\n"],
      [["breaker-reset", "q"], "error: queue q has no circuit breaker\n"],
    ];
    for (const [args, stderr] of cases) expect({ args, ...(await cli(...args)) }).toEqual({ args, code: 1, stdout: "", stderr });
    expect((await cli("breaker", "q")).stdout).toBe("queue q has no circuit breaker\n");
  });

  it("--tenant: a tenant's breaker only, invisible to the default tenant", async () => {
    expect((await cli("tenants", "create", "acme")).code).toBe(0);
    expect(json(await cli("breaker-set", "q", "--tenant", "acme"))).toMatchObject({ queue: "q", state: "closed" });
    expect(json(await cli("breaker-open", "q", "--tenant", "acme"))).toMatchObject({ state: "forced_open" });
    expect((await cli("breaker", "q")).stdout).toBe("queue q has no circuit breaker\n");
    expect(await cli("breaker-reset", "q")).toMatchObject({ code: 1, stderr: "error: queue q has no circuit breaker\n" });
    expect(json(await cli("breaker", "q", "--tenant", "acme"))).toMatchObject({ state: "forced_open" });
    await withStore(async (s) => {
      expect(await s.forTenant(DEFAULT_TENANT).getBreaker("q")).toBeUndefined();
      expect((await s.forTenant(tenantId("acme")).getBreaker("q"))?.state).toBe("forced_open");
    });
  });
});

/** A minimal Server-Sent Events client over fetch (event-stream.test.ts has the full one). */
async function openStream(url: string, headers: Record<string, string>) {
  const controller = new AbortController();
  const res = await fetch(url, { headers, signal: controller.signal });
  expect(res.status).toBe(200);
  const messages: { id?: string; event?: string; data?: string }[] = [];
  const reading = (async () => {
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let i: number;
        while ((i = buffer.indexOf("\n\n")) >= 0) {
          const block = buffer.slice(0, i);
          buffer = buffer.slice(i + 2);
          const m: Record<string, string> = {};
          for (const line of block.split("\n")) {
            if (line.startsWith(":")) continue;
            const [field, ...rest] = line.split(": ");
            m[field!] = rest.join(": ");
          }
          if (m.event) messages.push(m);
        }
      }
    } catch {
      // aborted
    }
  })();
  return {
    events: () => messages,
    async close() {
      controller.abort();
      await reading;
    },
  };
}
