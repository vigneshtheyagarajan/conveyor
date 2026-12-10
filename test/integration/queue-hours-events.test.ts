// queue.opened and queue.closed, and the conveyor_queue_hours_open gauge.
//
// The events are recorded by a change of a queue's hours that opens or closes it at that moment
// (updateQueue, in the change's transaction, like queue.paused), on every backend: SQLite, PGlite,
// and a real server with CONVEYOR_TEST_DATABASE_URL. The same events reach the bus and the log,
// with the queue, the tenant and the reason. The clock crossing a boundary records nothing: the
// claim decides from the clock, and nothing is written at an opening or a closing.
//
// The gauge (SQLite, through /metrics): 1 or 0 for each queue with hours, worked out from the clock
// at scrape time; a queue without hours has no sample; each tenant sees only its own queues.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ALL_EVENTS, type DomainEvent } from "../../src/core/events.js";
import type { QueueHoursInput } from "../../src/core/hours.js";
import { tenantId } from "../../src/core/tenant.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { startApi, type Api } from "./api-harness.js";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const at = (iso: string) => Date.parse(iso);
const LONDON_OFFICE: QueueHoursInput = { timezone: "Europe/London", weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" }] };

const SPECS: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

describe.each(SPECS)("queue.opened and queue.closed on $name", (spec) => {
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

  /** A Conveyor on a new store, with what its bus publishes and what its log holds of queue events. */
  async function setup(start: string) {
    const harness = await spec.create();
    harnesses.push(harness);
    const clock = new ManualClock(at(start));
    const conveyor = new Conveyor({ store: harness.store, clock });
    await conveyor.init();
    const bus: unknown[][] = [];
    for (const name of ["queue.opened", "queue.closed", "queue.paused", "queue.resumed"] as const) {
      conveyor.events.on(name, (...args: unknown[]) => bus.push([name, ...args]));
    }
    /** The queue events in the log, in order, as [type, tenant, data]. */
    const log = async (c = conveyor) => {
      await c.system.sequenceEvents(1000); // PostgreSQL gives positions after commit
      return (await c.store.listEvents({ limit: 1000 })).filter((e) => e.type.startsWith("queue.")).map((e) => [e.type, e.tenantId, e.data]);
    };
    return { clock, conveyor, bus, log };
  }

  it("hours that close a queue at the moment they are set record queue.closed (reason hours); clearing them records queue.opened", async () => {
    const { conveyor, bus, log } = await setup("2026-03-02T08:00:00Z"); // Monday, before office hours
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.updateQueue("office", { hours: null });
    expect(bus).toEqual([
      ["queue.closed", "office", "default", "hours"],
      ["queue.opened", "office", "default", "hours"],
    ]);
    expect(await log()).toEqual([
      ["queue.closed", "default", { queue: "office", reason: "hours" }],
      ["queue.opened", "default", { queue: "office", reason: "hours" }],
    ]);
  });

  it("a blackout over now closes the queue with reason blackout; ending it early opens it again with the same reason", async () => {
    const { conveyor, clock, bus, log } = await setup("2026-03-02T10:00:00Z"); // inside office hours
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE }); // open: nothing to record
    expect(bus).toEqual([]);
    await conveyor.updateQueue("office", { hours: { ...LONDON_OFFICE, blackouts: [{ start: clock.now() - MINUTE, end: clock.now() + HOUR, label: "deploy" }] } });
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    expect(await log()).toEqual([
      ["queue.closed", "default", { queue: "office", reason: "blackout" }],
      ["queue.opened", "default", { queue: "office", reason: "blackout" }],
    ]);
    expect(bus.map((e) => e.slice(0, 1).concat(e.slice(3)))).toEqual([
      ["queue.closed", "blackout"],
      ["queue.opened", "blackout"],
    ]);
  });

  it("records nothing when the open state doesn't change: other settings, hours that keep it open or closed, a different reason for being closed", async () => {
    const { conveyor, clock, log } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("q", { concurrency: 2 });
    await conveyor.updateQueue("q", { hours: { timezone: "UTC", weekly: [{ days: ["mon"], from: "00:00", to: "24:00" }] } }); // open
    await conveyor.updateQueue("q", { hours: { timezone: "UTC", weekly: [{ days: ["mon"], from: "06:00", to: "12:00" }] } }); // still open
    await conveyor.updateQueue("q", { concurrency: 3, rateLimitMax: 5, rateLimitIntervalMs: 1000 });
    expect(await log()).toEqual([]);
    await conveyor.updateQueue("q", { hours: LONDON_OFFICE }); // closed (hours)
    await conveyor.updateQueue("q", { hours: { ...LONDON_OFFICE, blackouts: [{ start: clock.now() - MINUTE, end: clock.now() + MINUTE }] } }); // still closed (now a blackout)
    expect((await log()).map((e) => e[0])).toEqual(["queue.closed"]);
  });

  it("a pause and a change of hours in one update record both, pause first; the pause alone records only its own", async () => {
    const { conveyor, log } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { paused: true, hours: LONDON_OFFICE });
    await conveyor.resume("office");
    expect((await log()).map((e) => e[0])).toEqual(["queue.paused", "queue.closed", "queue.resumed"]);
  });

  it("the clock crossing a boundary records nothing: the queue opens for claims, with no event", async () => {
    const { conveyor, clock, log, bus } = await setup("2026-03-02T08:00:00Z");
    await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    await conveyor.enqueue({ queue: "office", name: "x" });
    const broker = new Broker(conveyor);
    expect(await broker.claim(["office"], "w")).toBeUndefined();
    clock.advance(HOUR); // 09:00: open
    expect(await broker.claim(["office"], "w")).toBeDefined();
    clock.advance(8 * HOUR); // 17:00: closed
    expect((await log()).map((e) => e[0])).toEqual(["queue.closed"]); // only the one the change recorded
    expect(bus.map((e) => e[0])).toEqual(["queue.closed"]);
  });

  it("each event is its tenant's: another tenant's log and bus listeners don't see it", async () => {
    const { conveyor, log } = await setup("2026-03-02T08:00:00Z");
    const acme = tenantId("acme");
    await conveyor.system.insertTenant({ id: acme, name: "Acme", status: "active", createdAt: 0, updatedAt: 0 });
    const acmeConveyor = await conveyor.forTenant(acme);
    const seenByDefault: string[] = [];
    conveyor.events.forTenant(conveyor.tenant).on("queue.closed", (queue) => seenByDefault.push(queue));
    const seenByAcme: [string, string][] = [];
    conveyor.events.forTenant(acme).on("queue.closed", (queue, tenant) => seenByAcme.push([queue, tenant]));
    await acmeConveyor.updateQueue("office", { hours: LONDON_OFFICE });
    expect(seenByAcme).toEqual([["office", "acme"]]);
    expect(seenByDefault).toEqual([]);
    expect(await log(acmeConveyor)).toEqual([["queue.closed", "acme", { queue: "office", reason: "hours" }]]);
    expect(await log()).toEqual([]);
  });
});

describe("the event lists name queue.opened and queue.closed", () => {
  it("ALL_EVENTS has both, and they are recorded events (DomainEvent), next to queue.paused and queue.resumed", () => {
    expect(ALL_EVENTS).toContain("queue.opened");
    expect(ALL_EVENTS).toContain("queue.closed");
    const e: DomainEvent = { type: "queue.opened", queue: "q", tenantId: tenantId("default"), reason: "hours", at: 0 };
    expect(e.type).toBe("queue.opened");
  });
});

// ---------------------------------------------------------------------------------------------
// Through the API: the event stream's filter, webhooks, and /metrics

describe("queue hours in /metrics and the API's event names", () => {
  let api: Api;
  beforeEach(async () => {
    // The harness's clock: Monday 5 January 2026, 12:00 UTC (inside London office hours).
    api = await startApi({ metrics: true, tokens: { admin: ["admin"], reader: ["jobs:read"], scraper: ["metrics"] }, systemTokens: ["ops"] });
  });
  afterEach(async () => {
    await api.close();
  });
  const scrape = async (token: { as: string } | { token: string }) => (await api.req("GET", "/metrics", token)).text;
  const hoursLines = (text: string) => text.split("\n").filter((l) => l.startsWith("conveyor_queue_hours_open"));

  it("conveyor_queue_hours_open is 1 or 0 for each queue with hours, from the clock at each scrape; a queue without hours has no sample", async () => {
    await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: LONDON_OFFICE } });
    await api.req("PUT", "/v1/queues/night", { as: "admin", body: { hours: { timezone: "UTC", weekly: [{ days: ["mon"], from: "22:00", to: "06:00" }] } } });
    await api.req("PUT", "/v1/queues/plain", { as: "admin", body: { concurrency: 2 } });
    await api.conveyor.enqueue({ queue: "plain", name: "x" });
    const first = await scrape({ as: "scraper" });
    expect(first).toContain("# TYPE conveyor_queue_hours_open gauge");
    expect(hoursLines(first).sort()).toEqual(['conveyor_queue_hours_open{queue="night"} 0', 'conveyor_queue_hours_open{queue="office"} 1']);
    expect(first).toContain('conveyor_queue_jobs{queue="plain",state="waiting"} 1'); // plain is there, without an hours sample
    api.clock.advance(10 * HOUR); // 22:00 UTC: office closed, night open
    expect(hoursLines(await scrape({ as: "scraper" })).sort()).toEqual(['conveyor_queue_hours_open{queue="night"} 1', 'conveyor_queue_hours_open{queue="office"} 0']);
    // Cleared: its sample goes.
    await api.req("DELETE", "/v1/queues/night/hours", { as: "admin" });
    expect(hoursLines(await scrape({ as: "scraper" }))).toEqual(['conveyor_queue_hours_open{queue="office"} 0']);
  });

  it("each tenant's scrape shows only its own queues' hours", async () => {
    await api.req("POST", "/v1/tenants", { as: "ops", body: { id: "acme" } });
    const acme = (await api.req("POST", "/v1/tenants/acme/tokens", { as: "ops", body: { name: "acme", scopes: ["admin", "metrics"] } })).body.secret as string;
    await api.req("PUT", "/v1/queues/office", { as: "admin", body: { hours: LONDON_OFFICE } });
    await api.req("PUT", "/v1/queues/acme-only", { token: acme, body: { hours: { blackouts: [{ start: api.clock.now() - HOUR, end: api.clock.now() + HOUR }] } } });
    await api.req("PUT", "/v1/queues/office", { token: acme, body: { concurrency: 1 } }); // acme's own "office", without hours
    expect(hoursLines(await scrape({ as: "scraper" }))).toEqual(['conveyor_queue_hours_open{queue="office"} 1']);
    expect(hoursLines(await scrape({ token: acme }))).toEqual(['conveyor_queue_hours_open{queue="acme-only"} 0']);
  });

  it("the event stream takes the new names as filters; webhooks refuse them like queue.paused (only job and flow events are delivered to webhooks)", async () => {
    for (const types of ["queue.opened", "queue.closed", "queue.opened,queue.closed", "queue.*"]) {
      expect((await api.req("GET", `/v1/events?types=${types}`, { as: "reader" })).status, types).toBe(200);
    }
    expect((await api.req("GET", "/v1/events?types=queue.reopened", { as: "reader" })).status).toBe(400);
    for (const name of ["queue.opened", "queue.closed", "queue.paused"]) {
      const res = await api.req("POST", "/v1/webhooks", { as: "admin", body: { url: "http://127.0.0.1:9/hook", events: [name] } });
      expect(res.status, name).toBe(400);
      expect(res.body.error.message, name).toMatch(new RegExp(`^event ${name.replace(".", "\\.")} is not delivered to webhooks; use one of `));
    }
  });
});
