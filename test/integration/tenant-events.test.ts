// The event log across tenants, end to end over HTTP: two tenants (acme, bravo) each with a
// webhook and an event stream, and the default tenant with a stream too. Each sees its own
// events and nothing else: not on its stream, not in its webhook's deliveries, not in its
// redelivery, and not in its /metrics. Positions are one global order, so a tenant's positions
// have gaps where the others' events are. On SQLite and PostgreSQL (PGlite).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { EventStreams } from "../../src/api/event-stream.js";
import { ApiServer } from "../../src/api/server.js";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import { EventSequencer } from "../../src/events/sequencer.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { Store } from "../../src/storage/store.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");
const SECRET = "whsec_test_secret_0123456789abcdef";

/** An SSE client over fetch: the events as they arrive. */
async function openStream(url: string, token: string) {
  const controller = new AbortController();
  const res = await fetch(url, { headers: { authorization: `Bearer ${token}` }, signal: controller.signal });
  const events: { id: number; type: string; tenantId?: string; data: Record<string, unknown> }[] = [];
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
          const fields = Object.fromEntries(block.split("\n").filter((l) => !l.startsWith(":")).map((l) => [l.slice(0, l.indexOf(": ")), l.slice(l.indexOf(": ") + 2)]));
          if (fields.event && fields.event !== "reset") events.push({ id: Number(fields.id), type: fields.event, data: JSON.parse(fields.data!) });
        }
      }
    } catch {
      // aborted
    }
  })();
  return {
    status: res.status,
    events,
    async until(check: () => boolean, ms = 10_000) {
      const deadline = Date.now() + ms;
      while (!check()) {
        if (Date.now() > deadline) throw new Error(`timed out; received ${JSON.stringify(events).slice(0, 400)}`);
        await new Promise((r) => setTimeout(r, 10));
      }
    },
    async close() {
      controller.abort();
      await reading;
    },
  };
}

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

for (const spec of specs) {
  describe(`two tenants with webhooks and event streams: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let conveyor: Conveyor;
    let sequencer: EventSequencer;
    let streams: EventStreams;
    let dispatcher: WebhookDispatcher;
    let api: ApiServer;
    let base: string;
    const tokens: Record<string, string> = {};
    const received: { tenant: string; body: { id: string; event: string; position: number; data: { id?: string; queue?: string } } }[] = [];
    const open: Awaited<ReturnType<typeof openStream>>[] = [];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });

    beforeEach(async () => {
      received.length = 0;
      h = await spec.create();
      store = h.store;
      await store.migrate();
      conveyor = new Conveyor({ store, config: { eventPollMs: 20, webhookAllowPrivate: true, webhookRetryBaseMs: 10 } });
      await conveyor.init();
      for (const id of [ACME, BRAVO]) await store.insertTenant({ id, name: id, status: "active", createdAt: Date.now(), updatedAt: Date.now() });
      for (const id of [DEFAULT_TENANT, ACME, BRAVO]) {
        tokens[`${id}`] = (await createToken(store.forTenant(id), "all", ["jobs:read", "jobs:write", "workers", "metrics", "admin"])).secret;
      }
      sequencer = new EventSequencer(conveyor, { pollMs: 10, minIntervalMs: 5 });
      streams = new EventStreams(conveyor, { pollMs: 20 });
      sequencer.onSequenced(() => streams.nudge());
      sequencer.start();
      // Every request to a webhook's URL is recorded under the tenant its path names.
      dispatcher = new WebhookDispatcher(conveyor, async (url, init) => {
        received.push({ tenant: new URL(url).pathname.slice(1), body: JSON.parse(String(init.body)) });
        return new Response("ok");
      });
      api = new ApiServer({
        conveyor,
        broker: new Broker(conveyor),
        scheduler: new Scheduler(conveyor),
        webhooks: dispatcher,
        metrics: conveyorMetrics(conveyor, { streams }),
        streams,
      });
      base = `http://127.0.0.1:${(await api.listen(0)).port}`;
    });
    afterEach(async () => {
      for (const s of open.splice(0)) await s.close();
      await api.close();
      await sequencer.stop();
      await h.cleanup();
    });

    const call = async (method: string, path: string, tenant: string, body?: unknown) => {
      const res = await fetch(base + path, { method, headers: { authorization: `Bearer ${tokens[tenant]}`, "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: res.status, body: res.status === 204 ? undefined : ((await res.json()) as any) };
    };
    const pump = async () => {
      await store.sequenceEvents(100_000);
      await dispatcher.fanOut();
      while ((await dispatcher.deliverDue()) > 0);
    };

    it("each tenant's stream, webhook, deliveries and metrics hold its own events only", async () => {
      // A stream and a webhook per tenant (the webhook's path names its tenant).
      const mine: Record<string, Awaited<ReturnType<typeof openStream>>> = {};
      for (const t of [DEFAULT_TENANT, ACME, BRAVO] as TenantId[]) {
        mine[t] = await openStream(`${base}/v1/events`, tokens[t]!);
        open.push(mine[t]!);
        expect(mine[t]!.status).toBe(200);
        const hook = await call("POST", "/v1/webhooks", t, { url: `http://127.0.0.1:9/${t}`, events: ["job.enqueued", "job.completed"], secret: SECRET });
        expect(hook.status).toBe(201);
      }

      // Jobs of every tenant, interleaved, the same queue name; acme's and bravo's are run, too.
      const ids: Record<string, string[]> = { default: [], acme: [], bravo: [] };
      for (let i = 0; i < 3; i++) {
        for (const t of [DEFAULT_TENANT, ACME, BRAVO]) ids[t]!.push((await call("POST", "/v1/jobs", t, { queue: "q", name: "x" })).body.id);
      }
      for (const t of [ACME, BRAVO]) {
        const lease = await call("POST", "/v1/leases", t, { queues: ["q"], workerId: "w" });
        expect(lease.status).toBe(201);
        expect(ids[t]).toContain(lease.body.job.id);
        expect((await call("POST", `/v1/jobs/${lease.body.job.id}/complete`, t, { leaseToken: lease.body.leaseToken, result: { ok: true } })).status).toBe(200);
      }
      await pump();

      for (const t of [DEFAULT_TENANT, ACME, BRAVO]) {
        const own = new Set(ids[t]);
        const wantEvents = t === DEFAULT_TENANT ? 3 : 4; // enqueued x3, and the completed one
        // The stream: its tenant's events, and only those, in position order, with gaps where the others' are.
        await mine[t]!.until(() => mine[t]!.events.filter((e) => e.type === "job.enqueued" || e.type === "job.completed").length >= wantEvents);
        const seen = mine[t]!.events;
        expect(seen.length, `${t}'s stream`).toBeGreaterThan(0);
        for (const e of seen) {
          const jobId = (e.data as { jobId?: string }).jobId;
          if (jobId) expect(own.has(jobId), `${t}'s stream got ${e.type} of ${jobId}`).toBe(true);
        }
        expect(seen.map((e) => e.id)).toEqual([...seen.map((e) => e.id)].sort((a, b) => a - b));
        // Its webhook's deliveries: its own events, once each.
        const mineReceived = received.filter((r) => r.tenant === t);
        expect(mineReceived.length, `${t}'s webhook`).toBe(wantEvents);
        for (const r of mineReceived) expect(own.has(r.body.data.id!), `${t}'s webhook got ${r.body.event} of ${r.body.data.id}`).toBe(true);
        expect(new Set(mineReceived.map((r) => r.body.id)).size).toBe(mineReceived.length);
        // The API's list of deliveries, and its metrics.
        const hooks = (await call("GET", "/v1/webhooks", t)).body.items as { id: string }[];
        expect(hooks).toHaveLength(1);
        const deliveries = (await call("GET", `/v1/webhooks/${hooks[0]!.id}/deliveries`, t)).body.items as { eventId: string }[];
        expect(deliveries.map((d) => d.eventId).sort()).toEqual(mineReceived.map((r) => r.body.id).sort());
        const metrics = await (await fetch(`${base}/metrics`, { headers: { authorization: `Bearer ${tokens[t]}` } })).text();
        expect(metrics).toContain(`conveyor_jobs_enqueued_total{queue="q"} 3`);
        expect(metrics).toContain(t === DEFAULT_TENANT ? `conveyor_jobs_completed_total` : `conveyor_jobs_completed_total{queue="q"} 1`);
      }
      // Positions are global: a tenant's own positions are not consecutive.
      const acme = mine.acme!.events.map((e) => e.id);
      expect(acme.some((p, i) => i > 0 && p - acme[i - 1]! > 1)).toBe(true);
      // Nothing was delivered to a webhook of another tenant, and the others' events are not in the tenant's log reads.
      expect((await store.forTenant(ACME).listEvents()).every((e) => e.tenantId === ACME)).toBe(true);
      expect((await store.forTenant(BRAVO).listEvents()).every((e) => e.tenantId === BRAVO)).toBe(true);
      // Redelivery stays inside the tenant: acme's delivery can't be redelivered by bravo.
      const acmeHook = ((await call("GET", "/v1/webhooks", ACME)).body.items as { id: string }[])[0]!;
      const acmeDelivery = ((await call("GET", `/v1/webhooks/${acmeHook.id}/deliveries`, ACME)).body.items as { id: string }[])[0]!;
      expect((await call("POST", `/v1/webhooks/${acmeHook.id}/deliveries/${acmeDelivery.id}/redeliver`, BRAVO)).status).toBe(404);
      const again = await call("POST", `/v1/webhooks/${acmeHook.id}/deliveries/${acmeDelivery.id}/redeliver`, ACME);
      expect([200, 201, 202]).toContain(again.status);
    });
  });
}
