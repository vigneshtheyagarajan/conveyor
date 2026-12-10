// The circuit breaker's metrics (docs/circuit-breaker.md, "Metrics"), and turning a breaker off
// while it holds its queue (queue.breaker_closed, reason turned_off).
//
// - conveyor_breaker_state: read at scrape time, for each queue with a breaker, from the same view
//   the API and the CLI show (Conveyor.breaker), half-open worked out from the same clock.
// - conveyor_breaker_opened_total{queue,reason}: folded from queue.breaker_opened.
// - conveyor_breaker_probes_total{queue,outcome}: added by the stores with each probe's outcome.
//
// Through Conveyor on every backend (SQLite, PGlite, and a real server when
// CONVEYOR_TEST_DATABASE_URL is set); the API and the CLI on SQLite.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { main } from "../../src/cli/index.js";
import { createToken } from "../../src/api/auth.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import type { BreakerStatus } from "../../src/core/types.js";
import { BREAKER_STATE_VALUES, conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { HandlerRegistry } from "../../src/worker/handlers.js";
import { Worker } from "../../src/worker/worker.js";
import { tempDir } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { startApi, type Api } from "./api-harness.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const Q = "guarded";
const FAMILIES = ["conveyor_breaker_state", "conveyor_breaker_opened_total", "conveyor_breaker_probes_total"];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(check: () => Promise<boolean> | boolean, ms = 5_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await sleep(10);
  }
}

/** The series (not the HELP/TYPE lines) of the breaker's families in a scrape. */
const breakerSeries = (text: string) => text.split("\n").filter((l) => FAMILIES.some((f) => l.startsWith(`${f}{`) || l.startsWith(`${f} `)));
/** The value of one series, or undefined if it isn't there. */
function value(text: string, series: string): number | undefined {
  const line = text.split("\n").find((l) => l.startsWith(`${series} `));
  return line === undefined ? undefined : Number(line.slice(series.length + 1));
}
const stateOf = (text: string, queue: string) => value(text, `conveyor_breaker_state{queue="${queue}"}`);

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

for (const spec of specs) {
  const server = spec.name === "PostgresStore (server)";
  describe(`circuit breaker metrics: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let clock: ManualClock;
    let conveyor: Conveyor;
    let broker: Broker;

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
      clock = new ManualClock(T);
      conveyor = new Conveyor({ store: system, clock, config: { metricsMaxQueues: 3 } });
      broker = new Broker(conveyor, { random: () => 0.5 });
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /**
     * A tenant's /metrics, as `serve` renders it: its sequencer gives the events their positions
     * (PostgreSQL; `serve` runs one), and the scrape folds them up to date first.
     */
    const scrape = async (c: Conveyor = conveyor) => {
      await system.sequenceEvents(100_000);
      return conveyorMetrics(c, { global: c.tenant === DEFAULT_TENANT }).render();
    };

    /** A new job of `queue`, claimed now (it is the only one waiting), and how its attempt ends. */
    async function attempt(outcome: "fail" | "complete", queue = Q, c: Conveyor = conveyor, b: Broker = broker) {
      await c.enqueue({ queue, name: "x", maxAttempts: 10 });
      const lease = (await b.claim([queue], "w"))!;
      expect(lease, "a job was handed out").toBeDefined();
      return outcome === "fail" ? b.fail(lease.job.id, lease.token, "down", { retryInMs: 60_000 }) : b.complete(lease.job.id, lease.token);
    }

    it("a queue without a breaker adds no series (the families are declared, like every metric's); one with a breaker adds its own", async () => {
      await attempt("complete", "plain");
      await attempt("fail", "plain");
      let text = await scrape();
      for (const f of FAMILIES) expect(text).toContain(`# TYPE ${f} `);
      expect(breakerSeries(text)).toEqual([]);
      expect(value(text, 'conveyor_jobs_failed_total{queue="plain"}')).toBe(1);
      await conveyor.setBreaker(Q, {});
      text = await scrape();
      expect(breakerSeries(text)).toEqual([`conveyor_breaker_state{queue="${Q}"} 0`]);
    });

    it("conveyor_breaker_state: 0 closed, 1 half-open (from the clock), 2 open, 3 forced open, gone when turned off: at each step what Conveyor.breaker (the API's and the CLI's view) shows", async () => {
      await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000 });
      const seen: [BreakerStatus, number | undefined][] = [];
      const step = async () => {
        const view = (await conveyor.breaker(Q))!;
        const gauge = stateOf(await scrape(), Q);
        expect(gauge, view.state).toBe(BREAKER_STATE_VALUES[view.state]);
        seen.push([view.state, gauge]);
      };
      await step();
      await attempt("fail");
      await step();
      clock.advance(999);
      await step();
      clock.advance(1);
      await step(); // half-open: nothing was written
      await conveyor.forceOpenBreaker(Q);
      await step();
      await conveyor.resetBreaker(Q);
      await step();
      expect(seen).toEqual([
        ["closed", 0],
        ["open", 2],
        ["open", 2],
        ["half_open", 1],
        ["forced_open", 3],
        ["closed", 0],
      ]);
      await conveyor.removeBreaker(Q);
      expect(breakerSeries(await scrape()).filter((l) => l.startsWith("conveyor_breaker_state"))).toEqual([]);
    });

    it("conveyor_breaker_opened_total counts each opening by reason (threshold, probe_failed, forced); closing adds nothing", async () => {
      await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000, probes: 1 });
      await attempt("fail"); // threshold
      clock.advance(1_000);
      await attempt("fail"); // the probe: probe_failed
      clock.advance(2_000);
      await attempt("complete"); // the probe closes it
      await attempt("fail"); // threshold again
      await conveyor.forceOpenBreaker(Q); // forced
      await conveyor.resetBreaker(Q);
      const text = await scrape();
      expect(text.split("\n").filter((l) => l.startsWith("conveyor_breaker_opened_total{"))).toEqual([
        `conveyor_breaker_opened_total{queue="${Q}",reason="forced"} 1`,
        `conveyor_breaker_opened_total{queue="${Q}",reason="probe_failed"} 1`,
        `conveyor_breaker_opened_total{queue="${Q}",reason="threshold"} 2`,
      ]);
    });

    it("conveyor_breaker_probes_total counts every probe's outcome, those that succeed without closing it too; outcomes outside half-open aren't probes", async () => {
      await conveyor.setBreaker(Q, { minCalls: 1, cooldownMs: 1_000, probes: 3 });
      await attempt("complete"); // closed: not a probe
      await attempt("fail"); // opens it
      clock.advance(1_000);
      await attempt("complete"); // probe 1 of 3
      await attempt("complete"); // probe 2 of 3
      await attempt("fail"); // a probe fails: open again for 2 s
      let text = await scrape();
      expect(value(text, `conveyor_breaker_probes_total{outcome="succeeded",queue="${Q}"}`)).toBe(2);
      expect(value(text, `conveyor_breaker_probes_total{outcome="failed",queue="${Q}"}`)).toBe(1);
      clock.advance(2_000);
      for (let i = 0; i < 3; i++) await attempt("complete"); // the third closes it
      await attempt("complete"); // closed: not a probe
      text = await scrape();
      expect(value(text, `conveyor_breaker_probes_total{outcome="succeeded",queue="${Q}"}`)).toBe(5);
      expect(value(text, `conveyor_breaker_probes_total{outcome="failed",queue="${Q}"}`)).toBe(1);
      expect((await conveyor.breaker(Q))!.state).toBe("closed");
    });

    it("queue labels follow the other metrics' rule: at most metricsMaxQueues per tenant (3 here), later queues counted as other; the gauge, like conveyor_queue_jobs, has every queue", async () => {
      const queues = ["a", "b", "c", "d"];
      for (const q of queues) await conveyor.setBreaker(q, { minCalls: 1, cooldownMs: 1_000, probes: 1 });
      for (const q of queues) await attempt("fail", q);
      clock.advance(1_000);
      for (const q of queues) await attempt("complete", q); // each one's probe closes it
      const text = await scrape();
      const opened = text.split("\n").filter((l) => l.startsWith("conveyor_breaker_opened_total{"));
      expect(opened).toEqual([
        'conveyor_breaker_opened_total{queue="a",reason="threshold"} 1',
        'conveyor_breaker_opened_total{queue="b",reason="threshold"} 1',
        'conveyor_breaker_opened_total{queue="c",reason="threshold"} 1',
        'conveyor_breaker_opened_total{queue="other",reason="threshold"} 1',
      ]);
      // The probes' queue labels were taken by then ("a".."c" from the job counters): d's is other.
      expect(value(text, 'conveyor_breaker_probes_total{outcome="succeeded",queue="other"}')).toBe(1);
      expect(value(text, 'conveyor_breaker_probes_total{outcome="succeeded",queue="d"}')).toBeUndefined();
      for (const q of queues) expect(stateOf(text, q)).toBe(0);
    });

    it("one tenant never sees another's breakers in its metrics, whatever the queue names", async () => {
      for (const id of ["acme", "bravo"]) await system.insertTenant({ id: tenantId(id), name: id, status: "active", createdAt: T, updatedAt: T });
      const acme = await conveyor.forTenant(tenantId("acme"));
      const bravo = await conveyor.forTenant(tenantId("bravo"));
      const acmeBroker = new Broker(acme, { random: () => 0.5 });
      await acme.setBreaker("emails", { minCalls: 1, cooldownMs: 1_000, probes: 2 });
      await attempt("fail", "emails", acme, acmeBroker);
      clock.advance(1_000);
      await attempt("complete", "emails", acme, acmeBroker); // a probe
      await acme.setBreaker("acme-only", {});
      const mine = await scrape(acme);
      expect(breakerSeries(mine).sort()).toEqual([
        'conveyor_breaker_opened_total{queue="emails",reason="threshold"} 1',
        'conveyor_breaker_probes_total{outcome="succeeded",queue="emails"} 1',
        'conveyor_breaker_state{queue="acme-only"} 0',
        'conveyor_breaker_state{queue="emails"} 1',
      ]);
      // Bravo, and the default tenant (the server's own registry): none of it.
      expect(breakerSeries(await scrape(bravo))).toEqual([]);
      expect(breakerSeries(await scrape(conveyor))).toEqual([]);
      // Bravo's own breaker on the same queue name is its own series, with its own state.
      await bravo.setBreaker("emails", {});
      await bravo.forceOpenBreaker("emails");
      expect(breakerSeries(await scrape(bravo)).sort()).toEqual(['conveyor_breaker_opened_total{queue="emails",reason="forced"} 1', 'conveyor_breaker_state{queue="emails"} 3']);
      expect(stateOf(await scrape(acme), "emails")).toBe(1);
      expect(value(await scrape(acme), 'conveyor_breaker_opened_total{queue="emails",reason="forced"}')).toBeUndefined();
    });

    describe("turned off while it holds its queue: queue.breaker_closed (turned_off)", () => {
      it("is recorded (log, bus, returned events) only for an open or forced open breaker; not for a closed one or a queue without one", async () => {
        const bus: unknown[][] = [];
        conveyor.events.on("queue.breaker_closed", (queue, tenant, closed) => void bus.push([queue, tenant, closed]));
        await conveyor.setBreaker("open", { minCalls: 1 });
        await attempt("fail", "open");
        await conveyor.setBreaker("forced", {});
        await conveyor.forceOpenBreaker("forced");
        await conveyor.setBreaker("closed", {});
        clock.advance(5);
        for (const q of ["open", "forced", "closed", "none"]) await conveyor.removeBreaker(q);
        expect(bus).toEqual([
          ["open", DEFAULT_TENANT, { reason: "turned_off", at: T + 5 }],
          ["forced", DEFAULT_TENANT, { reason: "turned_off", at: T + 5 }],
        ]);
        await system.sequenceEvents(100_000);
        const closed = (await system.listEvents()).filter((e) => e.type === "queue.breaker_closed").map((e) => [e.queue, e.data]);
        expect(closed).toEqual([
          ["open", { queue: "open", reason: "turned_off" }],
          ["forced", { queue: "forced", reason: "turned_off" }],
        ]);
        // Its queue's jobs are handed out again; a queue never configured got no settings row.
        expect(await broker.claim(["open", "forced"], "w")).toBeUndefined(); // (nothing waiting)
        await conveyor.enqueue({ queue: "forced", name: "x" });
        expect((await broker.claim(["forced"], "w"))?.job.queue).toBe("forced");
        expect((await conveyor.store.listQueues()).map((q) => q.name)).not.toContain("none");
      });

      it("in the same transaction: when the event can't be written, the breaker stays on and open", async () => {
        await conveyor.setBreaker(Q, {});
        await conveyor.forceOpenBreaker(Q);
        const before = await conveyor.breaker(Q);
        await failEvents(system, "queue.breaker_closed");
        try {
          await expect(conveyor.removeBreaker(Q)).rejects.toThrow("forced event failure");
        } finally {
          await stopFailingEvents(system);
        }
        expect(await conveyor.breaker(Q)).toEqual(before);
      });

      it("wakes idle workers at once, like a resume", async () => {
        await conveyor.setBreaker(Q, {});
        await conveyor.forceOpenBreaker(Q);
        const job = await conveyor.enqueue({ queue: Q, name: "x" });
        const done: string[] = [];
        const worker = new Worker(broker, { queues: [Q], handlers: new HandlerRegistry().register("x", async ({ job }) => void done.push(job.id)), pollMs: 60_000, maxPollMs: 60_000 });
        worker.start();
        try {
          await sleep(150); // it looked: forced open, nothing; it sleeps for a minute
          expect(done).toEqual([]);
          const start = Date.now();
          await conveyor.removeBreaker(Q);
          await until(() => done.length === 1);
          expect(done).toEqual([job.id]);
          expect(Date.now() - start).toBeLessThan(5_000);
        } finally {
          await worker.stop();
        }
      });

      it.runIf(server)("wakes idle workers in another process through NOTIFY", async () => {
        const other = await connectPostgresStore(TEST_DATABASE_URL!, { schema: (system as PostgresStore).schema, poolSize: 2 });
        const woken: string[] = [];
        const watch = await other.watchQueues!({ onWake: (queue, tenant) => void woken.push(`${tenant}:${queue}`) });
        try {
          await conveyor.setBreaker(Q, {});
          await conveyor.forceOpenBreaker(Q);
          await sleep(200);
          woken.length = 0;
          await conveyor.removeBreaker(Q);
          await until(() => woken.includes(`default:${Q}`));
        } finally {
          await watch?.close();
          await other.close();
        }
      });
    });
  });
}

describe("the state /metrics shows is the state the API and the CLI show", () => {
  describe("the API (GET /metrics, GET /v1/queues/:name, GET /v1/queues/:name/breaker), on one clock", () => {
    let api: Api;
    const secret: Record<string, string> = {};
    const as = (name: string) => ({ token: secret[name]! });
    beforeEach(async () => {
      api = await startApi({ metrics: true, tokens: { admin: ["admin"], scraper: ["metrics"], worker: ["workers"] } });
      Object.assign(secret, api.secrets);
      for (const t of ["acme", "bravo"] as TenantId[]) {
        await api.system.insertTenant({ id: t, name: t, status: "active", createdAt: T, updatedAt: T });
        for (const [name, scopes] of [["admin", ["admin"]], ["scraper", ["metrics"]]] as const) secret[`${t}-${name}`] = (await createToken(api.system.forTenant(t), name, [...scopes], T)).secret;
      }
    });
    afterEach(async () => {
      await api.close();
    });

    it("at every step, half-open included", async () => {
      const states: string[] = [];
      const step = async () => {
        const metrics = (await api.req("GET", "/metrics", as("scraper"))).text;
        const breaker = (await api.req("GET", "/v1/queues/q/breaker", as("admin"))).body.state as BreakerStatus;
        const queue = (await api.req("GET", "/v1/queues/q", as("admin"))).body.breaker.state as BreakerStatus;
        expect({ queue, gauge: stateOf(metrics, "q") }).toEqual({ queue: breaker, gauge: BREAKER_STATE_VALUES[breaker] });
        states.push(breaker);
      };
      await api.req("PUT", "/v1/queues/q/breaker", { ...as("admin"), body: { minCalls: 1, cooldownMs: 1_000 } });
      await step();
      await api.req("POST", "/v1/jobs", { ...as("admin"), body: { queue: "q", name: "x" } });
      const lease = (await api.req("POST", "/v1/leases", { ...as("worker"), body: { queues: ["q"], workerId: "w" } })).body;
      await api.req("POST", `/v1/jobs/${lease.job.id}/fail`, { ...as("worker"), body: { leaseToken: lease.leaseToken, error: "down" } });
      await step();
      api.clock.advance(1_000);
      await step();
      await api.req("POST", "/v1/queues/q/breaker/force-open", as("admin"));
      await step();
      await api.req("POST", "/v1/queues/q/breaker/reset", as("admin"));
      await step();
      expect(states).toEqual(["closed", "open", "half_open", "forced_open", "closed"]);
    });

    it("each tenant's /metrics token sees its own breakers only", async () => {
      expect((await api.req("PUT", "/v1/queues/emails/breaker", { ...as("acme-admin"), body: {} })).status).toBe(200);
      expect((await api.req("POST", "/v1/queues/emails/breaker/force-open", as("acme-admin"))).status).toBe(200);
      const acme = (await api.req("GET", "/metrics", as("acme-scraper"))).text;
      expect(breakerSeries(acme).sort()).toEqual(['conveyor_breaker_opened_total{queue="emails",reason="forced"} 1', 'conveyor_breaker_state{queue="emails"} 3']);
      expect(breakerSeries((await api.req("GET", "/metrics", as("bravo-scraper"))).text)).toEqual([]);
      expect(breakerSeries((await api.req("GET", "/metrics", as("scraper"))).text)).toEqual([]);
    });
  });

  describe("the CLI (conveyor breaker), on the system clock", () => {
    let tmp: ReturnType<typeof tempDir>;
    let db: string;
    beforeEach(() => {
      tmp = tempDir();
      db = tmp.file();
      for (const v of ["CONVEYOR_DB", "CONVEYOR_LOG_LEVEL", "CONVEYOR_DATABASE_URL", "CONVEYOR_AUTO_MIGRATE"]) vi.stubEnv(v, "");
    });
    afterEach(() => {
      vi.unstubAllEnvs();
      tmp.cleanup();
    });
    async function cliState(): Promise<BreakerStatus> {
      const out: string[] = [];
      const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
      try {
        expect(await main(["breaker", "q", "--json", "--db", db])).toBe(0);
      } finally {
        o.mockRestore();
      }
      return JSON.parse(out.join("")).state;
    }

    it("closed, open, then half-open once the cool-down has passed on the clock", async () => {
      const store = new SqliteStore(db);
      const conveyor = new Conveyor({ store });
      await conveyor.init();
      const broker = new Broker(conveyor);
      try {
        await conveyor.setBreaker("q", { minCalls: 1, cooldownMs: 1_000 });
        const both = async () => ({ cli: await cliState(), gauge: stateOf(await conveyorMetrics(conveyor).render(), "q") });
        expect(await both()).toEqual({ cli: "closed", gauge: 0 });
        await conveyor.enqueue({ queue: "q", name: "x" });
        const lease = (await broker.claim(["q"], "w"))!;
        await broker.fail(lease.job.id, lease.token, "down");
        expect(await both()).toEqual({ cli: "open", gauge: 2 });
        await sleep(1_100);
        expect(await both()).toEqual({ cli: "half_open", gauge: 1 });
      } finally {
        await store.close();
      }
    });
  });
});

/** Make every insert of an event of `type` fail, in the database itself (as outbox-contract.ts does). */
async function failEvents(store: Store, type: string): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(`CREATE TRIGGER fail_event BEFORE INSERT ON events WHEN NEW.type = '${type}' BEGIN SELECT RAISE(ABORT, 'forced event failure'); END`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.fail_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced event failure'; END $$;
      CREATE TRIGGER fail_event BEFORE INSERT ON ${s}.events FOR EACH ROW WHEN (NEW.type = '${type}') EXECUTE FUNCTION ${s}.fail_event();`);
  }
}

async function stopFailingEvents(store: Store): Promise<void> {
  if (store instanceof SqliteStore) store.db.exec("DROP TRIGGER IF EXISTS fail_event");
  else if (store instanceof PostgresStore) await store.db.exec(`DROP FUNCTION IF EXISTS "${store.schema}".fail_event() CASCADE`);
}
