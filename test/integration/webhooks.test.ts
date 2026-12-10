// Webhook delivery from the event log (src/webhooks/dispatcher.ts), on every backend: SQLite,
// PostgreSQL on PGlite, and a real server with CONVEYOR_TEST_DATABASE_URL. The dispatcher's passes
// are called directly (fanOut, deliverDue) with a ManualClock and a fake fetch: no timers, no
// network. The real processes (serve and workers) are in webhooks-e2e.test.ts.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { deliveryView } from "../../src/api/serialize.js";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { NotFoundError, ValidationError } from "../../src/core/errors.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { webhookConsumer, type Store } from "../../src/storage/store.js";
import { backoffDelay } from "../../src/util/backoff.js";
import { ManualClock } from "../../src/util/clock.js";
import { EVENT_ID_HEADER, WebhookDispatcher, type FetchLike, type WebhookInput } from "../../src/webhooks/dispatcher.js";
import { SIGNATURE_HEADER, verify } from "../../src/webhooks/signing.js";
import { memoryLogger } from "../helpers.js";
import { writeGroupEventsAsBeforeRename } from "../raw-sql.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
/** A secret long enough to be accepted (MIN_SECRET_BYTES). */
const SECRET = "whsec_test_secret_0123456789abcdef";
const CONFIG = { webhookAllowPrivate: true, webhookMaxAttempts: 3, webhookTimeoutMs: 1000, webhookRetryBaseMs: 1000, webhookRetryMaxMs: 60_000 };

interface Call {
  url: string;
  headers: Record<string, string>;
  body: string;
  signal: AbortSignal;
}

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

/** Make every insert of a webhook delivery fail, in the database itself. */
async function failDeliveryInserts(store: Store, on: boolean): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(on ? "CREATE TRIGGER fail_delivery BEFORE INSERT ON webhook_deliveries BEGIN SELECT RAISE(ABORT, 'forced delivery failure'); END" : "DROP TRIGGER fail_delivery");
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(
      on
        ? `CREATE FUNCTION ${s}.fail_delivery() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced delivery failure'; END $$;
           CREATE TRIGGER fail_delivery BEFORE INSERT ON ${s}.webhook_deliveries FOR EACH ROW EXECUTE FUNCTION ${s}.fail_delivery();`
        : `DROP FUNCTION ${s}.fail_delivery() CASCADE`,
    );
  }
}

for (const spec of specs) {
  describe(`webhooks: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let clock: ManualClock;
    let conveyor: Conveyor;
    let broker: Broker;
    let calls: Call[];
    let respond: (call: Call) => Response | Promise<Response>;
    let d: WebhookDispatcher;
    let records: Record<string, unknown>[];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      clock = new ManualClock(T);
      const logs = memoryLogger();
      records = logs.records;
      conveyor = new Conveyor({ store, clock, config: CONFIG, logger: logs.logger });
      await conveyor.init();
      broker = new Broker(conveyor, { random: () => 0.5 });
      calls = [];
      respond = () => new Response("ok", { status: 200 });
      d = dispatcher();
    });
    afterEach(async () => {
      await h.cleanup();
    });

    function dispatcher(): WebhookDispatcher {
      const fetchImpl: FetchLike = async (url, init) => {
        const call = { url, headers: init.headers as Record<string, string>, body: String(init.body), signal: init.signal! };
        calls.push(call);
        return respond(call);
      };
      return new WebhookDispatcher(conveyor, fetchImpl, { random: () => 0.5 });
    }
    const hook = (over: Partial<WebhookInput> = {}) => d.create({ url: "https://example.test/hook", events: ["*"], ...over });
    /**
     * Number committed events (PostgreSQL), fan out, and deliver what is due, pass after pass
     * until a pass finds nothing (a job's later event waits for its earlier one's pass), as the
     * dispatcher's loop does.
     */
    async function pump(dispatchers = [d]): Promise<void> {
      await store.sequenceEvents(10_000);
      for (const x of dispatchers) await x.fanOut();
      for (const x of dispatchers) while ((await x.deliverDue()) > 0);
    }
    /** A job run to completion: job.enqueued, then (once claimed and completed) job.completed. */
    async function completeJob(queue = "q", result: unknown = { ok: true }) {
      const job = await conveyor.enqueue({ queue, name: "send" });
      const lease = (await broker.claim([queue], "w"))!;
      return broker.complete(job.id, lease.token, result as never);
    }
    const bodies = () => calls.map((c) => JSON.parse(c.body) as { id: string; event: string; position: number; data: Record<string, unknown> });

    describe("managing webhooks", () => {
      it("creates a webhook with a generated secret, and its cursor in the event log at the end", async () => {
        await conveyor.enqueue({ queue: "q", name: "before" });
        await store.sequenceEvents(100);
        const created = await d.create({ url: "https://example.test", events: ["job.completed"], queues: ["emails"] });
        expect(created).toMatchObject({ url: "https://example.test/", events: ["job.completed"], queues: ["emails"], enabled: true, createdAt: T });
        expect(created.secret).toMatch(/^whsec_[A-Za-z0-9_-]{32}$/);
        expect(await d.list()).toEqual([created]);
        expect(await store.listConsumers()).toEqual([{ tenantId: DEFAULT_TENANT, name: webhookConsumer(created.id), position: 1, updatedAt: T }]);
      });

      it.each<[string, Partial<WebhookInput>, RegExp]>([
        ["an invalid URL", { url: "not a url" }, /url must be a valid URL/],
        ["a non-HTTP URL", { url: "ftp://example.test/x" }, /url must be http or https/],
        ["no events", { events: [] }, /events must be a non-empty array/],
        ["an unknown event", { events: ["job.exploded"] }, /unknown event job.exploded/],
        ["an event that is never delivered", { events: ["job.claimed"] }, /event job.claimed is not delivered to webhooks/],
      ])("rejects %s", async (_label, patch, message) => {
        await expect(hook(patch)).rejects.toThrow(message);
        await expect(hook(patch)).rejects.toBeInstanceOf(ValidationError);
        expect(await d.list()).toEqual([]);
      });

      it("removes a webhook with its deliveries and its cursor (its events are no longer kept for it)", async () => {
        const x = await hook();
        await completeJob();
        await pump();
        await d.remove(x.id);
        expect(await d.list()).toEqual([]);
        expect(await store.listConsumers()).toEqual([]);
        await expect(d.remove(x.id)).rejects.toThrow(NotFoundError);
        await expect(d.deliveries(x.id)).rejects.toThrow(NotFoundError);
      });
    });

    describe("fan-out and delivery", () => {
      it("POSTs a signed body with the event's stable id and position, the id in a header too, and records the delivery", async () => {
        const x = await hook({ secret: SECRET, events: ["job.completed"] });
        const job = await completeJob();
        await pump();
        expect(calls).toHaveLength(1);
        const call = calls[0]!;
        const [completed] = (await store.listEvents()).filter((e) => e.type === "job.completed");
        expect(JSON.parse(call.body)).toEqual({
          id: completed!.uid,
          event: "job.completed",
          position: completed!.position,
          createdAt: new Date(T).toISOString(),
          data: { id: job.id, queue: "q", name: "send", state: "completed", attempts: 1, result: { ok: true }, lastError: null, workerId: "w" },
        });
        expect(call.headers).toMatchObject({
          "content-type": "application/json",
          "user-agent": "conveyor-webhooks/1",
          "conveyor-event": "job.completed",
          [EVENT_ID_HEADER]: completed!.uid,
        });
        const nowSec = Math.floor(T / 1000);
        expect(verify(SECRET, call.body, call.headers[SIGNATURE_HEADER]!, nowSec)).toBe(true);
        expect(verify("wrong", call.body, call.headers[SIGNATURE_HEADER]!, nowSec)).toBe(false);
        const [delivery] = await d.deliveries(x.id);
        expect(deliveryView(delivery!)).toEqual({
          id: call.headers["conveyor-delivery"],
          webhookId: x.id,
          event: "job.completed",
          eventId: completed!.uid,
          position: completed!.position,
          body: call.body,
          status: "succeeded",
          attempts: 1,
          lastStatusCode: 200,
          lastError: null,
          nextAttemptAt: null,
          createdAt: T,
          updatedAt: T,
        });
        // Nothing more to send, however often it looks.
        await pump();
        expect(calls).toHaveLength(1);
      });

      it("batch finishes: signed, with the batch's id, name, outcome, counts and callback, retried like any event; a queue filter doesn't match them; a batch job's body has its batchId", async () => {
        const x = await hook({ secret: SECRET, events: ["batch.completed", "batch.failed", "job.completed"] });
        const byQueue = await hook({ url: "https://example.test/by-queue", events: ["*"], queues: ["q"] });
        const plain = await completeJob("q");
        const made = await conveyor.createBatch({ name: "import", jobs: [{ queue: "q", name: "row" }], callback: { queue: "after", name: "notify" } });
        const lease = (await broker.claim(["q"], "w"))!;
        await broker.complete(lease.job.id, lease.token, null);
        let failures = 1;
        respond = (call) => (JSON.parse(call.body).event === "batch.completed" && failures-- > 0 ? new Response("down", { status: 503 }) : new Response("ok"));
        await pump();
        const [finish] = (await store.listEvents()).filter((e) => e.type === "batch.completed");
        const callbackJob = (await conveyor.listJobs({ queue: "after" })).items[0]!;
        const toX = () => calls.filter((c) => c.url === "https://example.test/hook");
        // The first attempt failed: pending, retried after the usual delay, the same delivery and event id.
        let deliveries = (await d.deliveries(x.id)).filter((dl) => dl.event === "batch.completed");
        expect(deliveries).toMatchObject([{ status: "pending", attempts: 1, lastStatusCode: 503 }]);
        const delay = backoffDelay({ type: "exponential", baseMs: 1000, maxMs: 60_000, jitter: true }, 1, () => 0.5);
        clock.advance(delay);
        await d.deliverDue();
        deliveries = (await d.deliveries(x.id)).filter((dl) => dl.event === "batch.completed");
        expect(deliveries).toMatchObject([{ status: "succeeded", attempts: 2, lastStatusCode: 200 }]);
        const batchCalls = toX().filter((c) => c.headers["conveyor-event"] === "batch.completed");
        expect(batchCalls).toHaveLength(2);
        expect(new Set(batchCalls.map((c) => c.headers[EVENT_ID_HEADER]))).toEqual(new Set([finish!.uid]));
        const last = batchCalls[1]!;
        expect(verify(SECRET, last.body, last.headers[SIGNATURE_HEADER]!, Math.floor(clock.now() / 1000))).toBe(true);
        expect(JSON.parse(last.body)).toEqual({
          id: finish!.uid,
          event: "batch.completed",
          position: finish!.position,
          createdAt: new Date(T).toISOString(),
          data: {
            id: made.batch.id,
            name: "import",
            outcome: "completed",
            counts: { blocked: 0, delayed: 0, waiting: 0, active: 0, completed: 1, dead: 0, cancelled: 0, expired: 0 },
            total: 1,
            callbackJobId: callbackJob.id,
            finishedAt: new Date(T).toISOString(),
          },
        });
        // job.completed: the batch job's body has its batchId, the other job's is as it always was.
        const completedBodies = toX()
          .filter((c) => c.headers["conveyor-event"] === "job.completed")
          .map((c) => JSON.parse(c.body).data);
        expect(completedBodies).toEqual([
          { id: plain.id, queue: "q", name: "send", state: "completed", attempts: 1, result: { ok: true }, lastError: null, workerId: "w" },
          { id: lease.job.id, queue: "q", name: "row", state: "completed", attempts: 1, result: null, lastError: null, batchId: made.batch.id, workerId: "w" },
        ]);
        // The queue-filtered webhook got the jobs of q, and no batch event (a batch has no queue).
        const toQueue = calls.filter((c) => c.url === "https://example.test/by-queue").map((c) => JSON.parse(c.body).event as string);
        expect(toQueue.length).toBeGreaterThan(0);
        expect(toQueue.filter((e) => e.startsWith("batch."))).toEqual([]);
        expect((await d.deliveries(byQueue.id)).every((dl) => !dl.event.startsWith("batch."))).toBe(true);
      });

      it("batch.retried: signed, with the batch's id, name and how many jobs were retried; the same delivery retried after a failure", async () => {
        const x = await hook({ secret: SECRET, events: ["batch.retried"] });
        const made = await conveyor.createBatch({ name: "import", jobs: [{ queue: "q", name: "row" }, { queue: "q", name: "row" }] });
        await conveyor.cancelBatch(made.batch.id);
        clock.advance(1000);
        await conveyor.retryBatch(made.batch.id);
        let failures = 1;
        respond = () => (failures-- > 0 ? new Response("down", { status: 502 }) : new Response("ok"));
        await pump();
        const [retried] = (await store.listEvents()).filter((e) => e.type === "batch.retried");
        expect((await d.deliveries(x.id)).map((dl) => [dl.event, dl.status, dl.attempts, dl.lastStatusCode])).toEqual([["batch.retried", "pending", 1, 502]]);
        clock.advance(backoffDelay({ type: "exponential", baseMs: 1000, maxMs: 60_000, jitter: true }, 1, () => 0.5));
        await d.deliverDue();
        expect((await d.deliveries(x.id)).map((dl) => [dl.event, dl.status, dl.attempts])).toEqual([["batch.retried", "succeeded", 2]]);
        // Only the retry's event went to this webhook (it subscribed to nothing else), twice: the same event and delivery.
        expect(calls.map((c) => c.headers["conveyor-event"])).toEqual(["batch.retried", "batch.retried"]);
        expect(new Set(calls.map((c) => c.headers[EVENT_ID_HEADER]))).toEqual(new Set([retried!.uid]));
        expect(new Set(calls.map((c) => c.headers["conveyor-delivery"])).size).toBe(1);
        const last = calls[1]!;
        expect(verify(SECRET, last.body, last.headers[SIGNATURE_HEADER]!, Math.floor(clock.now() / 1000))).toBe(true);
        expect(verify("wrong", last.body, last.headers[SIGNATURE_HEADER]!, Math.floor(clock.now() / 1000))).toBe(false);
        expect(JSON.parse(last.body)).toEqual({
          id: retried!.uid,
          event: "batch.retried",
          position: retried!.position,
          createdAt: new Date(T + 1000).toISOString(),
          data: { id: made.batch.id, name: "import", retried: 2, retriedAt: new Date(T + 1000).toISOString() },
        });
        expect(calls[0]!.body).toBe(last.body);
      });

      it("a job in a concurrency group: its key in every job event's body; a job without one gets the body it always had", async () => {
        await hook({ events: ["job.enqueued", "job.completed"] });
        const keyed = await conveyor.enqueue({ queue: "q", name: "send", concurrencyKey: "customer:1", priority: 1 });
        const plain = await conveyor.enqueue({ queue: "q", name: "send" });
        for (let i = 0; i < 2; i++) {
          const lease = (await broker.claim(["q"], "w"))!;
          await broker.complete(lease.job.id, lease.token, null);
        }
        await pump();
        const data = bodies().map((b) => [b.event, b.data]);
        expect(data).toEqual([
          ["job.enqueued", { id: keyed.id, queue: "q", name: "send", state: "waiting", attempts: 0, result: null, lastError: null, workerId: null, concurrencyKey: "customer:1" }],
          ["job.enqueued", { id: plain.id, queue: "q", name: "send", state: "waiting", attempts: 0, result: null, lastError: null, workerId: null }],
          ["job.completed", { id: keyed.id, queue: "q", name: "send", state: "completed", attempts: 1, result: null, lastError: null, workerId: "w", concurrencyKey: "customer:1" }],
          ["job.completed", { id: plain.id, queue: "q", name: "send", state: "completed", attempts: 1, result: null, lastError: null, workerId: "w" }],
        ]);
      });

      it("delivers a concurrency group's limit set, changed and removed, with the queue, key and values, filtered by queue like the rest", async () => {
        await hook({ events: ["group.limit_set", "group.limit_removed"], queues: ["q"] });
        await hook({ url: "https://example.test/elsewhere", events: ["*"], queues: ["other"] });
        await conveyor.setGroupLimit("q", "customer:1", 2);
        await conveyor.setGroupLimit("q", "customer:1", 5);
        await conveyor.deleteGroupLimit("q", "customer:1");
        await pump();
        expect(calls.map((c) => [c.url, c.headers["conveyor-event"]])).toEqual([
          ["https://example.test/hook", "group.limit_set"],
          ["https://example.test/hook", "group.limit_set"],
          ["https://example.test/hook", "group.limit_removed"],
        ]);
        expect(bodies().map((b) => b.data)).toEqual([
          { queue: "q", concurrencyKey: "customer:1", limit: 2, previousLimit: null },
          { queue: "q", concurrencyKey: "customer:1", limit: 5, previousLimit: 2 },
          { queue: "q", concurrencyKey: "customer:1", limit: null, previousLimit: 5 },
        ]);
      });

      it("group events stored before the rename (maxActive, previousMaxActive) are delivered with today's names", async () => {
        await hook({ events: ["group.limit_set", "group.limit_removed"] });
        await conveyor.setGroupLimit("q", "customer:1", 2);
        await conveyor.deleteGroupLimit("q", "customer:1");
        await writeGroupEventsAsBeforeRename(store);
        await pump();
        expect(bodies().map((b) => b.data)).toEqual([
          { queue: "q", concurrencyKey: "customer:1", limit: 2, previousLimit: null },
          { queue: "q", concurrencyKey: "customer:1", limit: null, previousLimit: 2 },
        ]);
        expect(calls.some((c) => c.body.includes("maxActive"))).toBe(false);
      });

      it("sends a new webhook only events after its creation", async () => {
        await conveyor.enqueue({ queue: "q", name: "before" });
        await hook();
        const after = await conveyor.enqueue({ queue: "q", name: "after" });
        await pump();
        expect(bodies().map((b) => [b.event, b.data.id])).toEqual([["job.enqueued", after.id]]);
      });

      it("filters by event type and queue; a disabled webhook's cursor moves on without deliveries", async () => {
        const completedInEmails = await hook({ events: ["job.completed"], queues: ["emails"] });
        const all = await hook({ url: "https://example.test/all" });
        await store.forTenant(DEFAULT_TENANT).insertWebhook({ id: "off", url: "https://example.test/off", secret: "s", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: false, createdAt: T, previousSecret: null, previousSecretExpiresAt: null });
        await completeJob("emails");
        await completeJob("other");
        await conveyor.pause("other"); // not a webhook event
        await pump();
        expect(calls.filter((c) => c.url === "https://example.test/hook").map((c) => JSON.parse(c.body).event)).toEqual(["job.completed"]);
        // Ordered per job, not across jobs: both job.enqueued in the first pass, both job.completed
        // (each after its job's job.enqueued) in the next.
        expect(calls.filter((c) => c.url === "https://example.test/all").map((c) => JSON.parse(c.body).event)).toEqual([
          "job.enqueued",
          "job.enqueued",
          "job.completed",
          "job.completed",
        ]);
        expect(calls.filter((c) => c.url.endsWith("/off"))).toEqual([]);
        const last = await store.lastEventPosition();
        expect((await store.listConsumers()).map((c) => c.position)).toEqual([last, last, last]);
        expect((await d.deliveries(completedInEmails.id)).length + (await d.deliveries(all.id)).length).toBe(5);
        expect(await d.deliveries("off")).toEqual([]);
      });

      describe("tags (docs/tags.md, \"Events, webhooks and the event stream\")", () => {
        it("a job's tags are last in `data`, when it has any; a job without tags gets the body it always got", async () => {
          await hook({ events: ["job.enqueued"] });
          const tagged = await conveyor.enqueue({ queue: "q", name: "x", tags: ["customer:42", "vip"] });
          const plain = await conveyor.enqueue({ queue: "q", name: "y" });
          await pump();
          const byId = Object.fromEntries(bodies().map((b) => [b.data.id, b.data]));
          expect(byId[tagged.id]).toEqual({ id: tagged.id, queue: "q", name: "x", state: "waiting", attempts: 0, result: null, lastError: null, workerId: null, tags: ["customer:42", "vip"] });
          expect(Object.keys(byId[tagged.id]!).at(-1)).toBe("tags");
          expect(byId[plain.id]).toEqual({ id: plain.id, queue: "q", name: "y", state: "waiting", attempts: 0, result: null, lastError: null, workerId: null });
        });

        it("a webhook with a tag filter is sent only events of jobs with the tags (all, or any), matched as the job list matches them", async () => {
          const all = await hook({ url: "https://example.test/all", tags: ["customer:42", "vip"] });
          const any = await hook({ url: "https://example.test/any", tags: ["customer:42", "vip"], tagMatch: "any" });
          const both = await conveyor.enqueue({ queue: "q", name: "both", tags: ["vip", "customer:42"] });
          const one = await conveyor.enqueue({ queue: "q", name: "one", tags: ["customer:42"] });
          await conveyor.enqueue({ queue: "q", name: "other", tags: ["customer:7"] });
          await conveyor.enqueue({ queue: "q", name: "none" });
          await conveyor.enqueue({ queue: "q", name: "case", tags: ["VIP"] });
          await pump();
          const names = (url: string) => bodies().filter((_b, i) => calls[i]!.url === url).map((b) => b.data.name);
          expect(names("https://example.test/all")).toEqual(["both"]);
          expect(names("https://example.test/any")).toEqual(["both", "one"]);
          expect(all).toMatchObject({ tags: ["customer:42", "vip"], tagMatch: "all" });
          expect(any).toMatchObject({ tags: ["customer:42", "vip"], tagMatch: "any" });
          // Stored, and read back, as given.
          expect((await d.list()).map((w) => [w.url, w.tags, w.tagMatch]).sort()).toEqual([
            ["https://example.test/all", ["customer:42", "vip"], "all"],
            ["https://example.test/any", ["customer:42", "vip"], "any"],
          ]);
          expect([both.id, one.id]).toHaveLength(2);
        });

        it("the tags an event recorded decide: a tag added or removed later changes which of the job's later events match, not the earlier ones", async () => {
          await hook({ events: ["job.enqueued", "job.completed", "job.cancelled"], tags: ["campaign:a"] });
          const kept = await conveyor.enqueue({ queue: "q", name: "kept", tags: ["campaign:a"] });
          const later = await conveyor.enqueue({ queue: "q", name: "later" });
          // Fanned out only after the changes: the events written before them still match as they did.
          await conveyor.removeTags(kept.id, ["campaign:a"]);
          await conveyor.addTags(later.id, ["campaign:a"]);
          await conveyor.cancel(kept.id);
          await conveyor.cancel(later.id);
          await pump();
          expect(bodies().map((b) => [b.event, b.data.name, b.data.tags ?? null])).toEqual([
            ["job.enqueued", "kept", ["campaign:a"]],
            ["job.cancelled", "later", ["campaign:a"]],
          ]);
        });

        it("a flow verdict matches if one of the flow's jobs has the tags", async () => {
          await hook({ url: "https://example.test/x", events: ["flow.completed"], tags: ["x"] });
          await hook({ url: "https://example.test/z", events: ["flow.completed"], tags: ["z"] });
          const flow = await conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "a", name: "x", tags: ["x"] }, { key: "b", queue: "b", name: "y" }] });
          for (const q of ["a", "b"]) {
            const lease = (await broker.claim([q], "w"))!;
            await broker.complete(lease.job.id, lease.token);
          }
          await pump();
          expect(calls.map((c) => c.url)).toEqual(["https://example.test/x"]);
          expect((bodies()[0]!.data as { jobs: unknown[] }).jobs).toEqual([
            { id: flow.jobs[0]!.id, key: "a", queue: "a", name: "x", state: "completed", tags: ["x"] },
            { id: flow.jobs[1]!.id, key: "b", queue: "b", name: "y", state: "completed" },
          ]);
        });

        it.each<[string, Partial<WebhookInput>, RegExp]>([
          ["too many tags", { tags: ["a", "b", "c", "d", "e", "f"] }, /a tag filter can name at most 5 tags/],
          ["an invalid tag", { tags: ["no spaces"] }, /invalid tag "no spaces"/],
          ["tags that aren't strings", { tags: [1] as unknown as string[] }, /tags must be an array of strings/],
          ["an unknown tagMatch", { tags: ["a"], tagMatch: "most" as never }, /tagMatch must be "all" or "any"/],
        ])("rejects %s", async (_label, patch, message) => {
          await expect(hook(patch)).rejects.toThrow(message);
          await expect(hook(patch)).rejects.toBeInstanceOf(ValidationError);
          expect(await d.list()).toEqual([]);
        });

        it("a repeated tag counts once; the store refuses a webhook with tags the rules don't allow", async () => {
          expect((await hook({ tags: ["a", "a", "b"] })).tags).toEqual(["a", "b"]);
          const raw = { id: "raw", url: "https://example.test/raw", secret: "s", events: ["*"], queues: [], enabled: true, createdAt: T, previousSecret: null, previousSecretExpiresAt: null };
          const view = store.forTenant(DEFAULT_TENANT);
          await expect(view.insertWebhook({ ...raw, tags: ["a", "a"], tagMatch: "all" })).rejects.toThrow(/webhook raw: tags must not repeat a tag/);
          await expect(view.insertWebhook({ ...raw, tags: ["bad tag"], tagMatch: "all" })).rejects.toThrow(ValidationError);
          await expect(view.insertWebhook({ ...raw, tags: [], tagMatch: "most" as never })).rejects.toThrow(/tagMatch/);
          expect((await d.list()).map((w) => w.id)).not.toContain("raw");
        });
      });

      it("a failure while writing deliveries leaves the cursor where it was: the next pass makes each delivery once", async () => {
        await hook();
        await completeJob();
        await store.sequenceEvents(100);
        await failDeliveryInserts(store, true);
        await expect(d.fanOut()).rejects.toThrow("forced delivery failure");
        expect((await store.listConsumers())[0]!.position).toBe(0);
        await failDeliveryInserts(store, false);
        await pump();
        await pump();
        expect(bodies().map((b) => b.event)).toEqual(["job.enqueued", "job.completed"]);
      });

      it("two dispatchers at once: every event delivered once", async () => {
        await hook();
        for (let i = 0; i < 5; i++) await completeJob();
        const other = dispatcher();
        await store.sequenceEvents(100);
        await Promise.all([d.fanOut(), other.fanOut(), d.fanOut()]);
        await Promise.all([d.deliverDue(), other.deliverDue()]);
        await pump([d, other]);
        const ids = bodies().map((b) => b.id);
        expect(ids).toHaveLength(10);
        expect(new Set(ids).size).toBe(10);
        expect(d.stats.fannedOut + other.stats.fannedOut).toBe(10);
      });

      it("a webhook made before the event log (no cursor) gets one from the oldest event left", async () => {
        const x = await hook();
        await store.deleteConsumer(webhookConsumer(x.id));
        // Events before and after: the webhook existed for both.
        await completeJob();
        await pump();
        expect(bodies().map((b) => b.event)).toEqual(["job.enqueued", "job.completed"]);
        expect((await store.listConsumers()).map((c) => c.name)).toEqual([webhookConsumer(x.id)]);
      });

      it("flow verdicts: with the flow's jobs, status and counts; a queue filter matches any of the flow's jobs", async () => {
        await hook({ events: ["flow.completed"], queues: ["b"] });
        const flow = await conveyor.enqueueFlow({
          jobs: [
            { key: "a", queue: "a", name: "x" },
            { key: "b", queue: "b", name: "x", dependsOn: ["a"] },
          ],
        });
        for (const q of ["a", "b"]) {
          const lease = (await broker.claim([q], "w"))!;
          await broker.complete(lease.job.id, lease.token);
        }
        await pump();
        expect(bodies()).toEqual([
          {
            id: expect.any(String),
            event: "flow.completed",
            position: expect.any(Number),
            createdAt: new Date(T).toISOString(),
            data: {
              id: flow.id,
              reason: null,
              jobId: null,
              at: new Date(T).toISOString(),
              status: "completed",
              counts: expect.objectContaining({ completed: 2 }),
              jobs: flow.jobs.map((j) => ({ id: j.id, key: j.flowKey, queue: j.queue, name: "x", state: "completed" })),
            },
          },
        ]);
      });

      // Another dispatcher moved the cursor between this one's look ahead (which loads the jobs of
      // the flow events it will read) and its transaction: the batch holds a flow event whose jobs
      // weren't loaded. The pass looks again instead of failing or guessing.
      it("a flow event whose jobs weren't looked up before the transaction: the pass looks again, and delivers it once", async () => {
        await hook({ events: ["flow.completed"], queues: ["b"] });
        const flow = await conveyor.enqueueFlow({ jobs: [{ key: "b", queue: "b", name: "x" }] });
        const lease = (await broker.claim(["b"], "w"))!;
        await broker.complete(lease.job.id, lease.token);
        await store.sequenceEvents(100);
        // The first look ahead sees nothing (as if the events weren't there yet).
        let looks = 0;
        const blind = new Proxy(store, {
          get: (target, prop, receiver) =>
            prop === "forTenant"
              ? (id: Parameters<Store["forTenant"]>[0]) => {
                  const view = target.forTenant(id);
                  return new Proxy(view, {
                    get: (v, p, r) => (p === "listEvents" ? (opts: { after?: number; limit?: number }) => (looks++ === 0 ? Promise.resolve([]) : v.listEvents(opts)) : Reflect.get(v, p, r)),
                  });
                }
              : Reflect.get(target, prop, receiver),
        });
        const other = new WebhookDispatcher(new Conveyor({ store: blind, clock, config: CONFIG, logger: memoryLogger().logger }), async (url, init) => {
          calls.push({ url, headers: init.headers as Record<string, string>, body: String(init.body), signal: init.signal! });
          return new Response("ok");
        });
        await other.fanOut();
        expect(looks).toBe(2);
        while ((await other.deliverDue()) > 0);
        expect(bodies().map((b) => [b.event, (b.data as { id: string }).id])).toEqual([["flow.completed", flow.id]]);
      });

      it("a job's events go in log order: a later one waits while an earlier one is pending, and goes once it succeeded or died", async () => {
        await hook();
        const job = await conveyor.enqueue({ queue: "q", name: "x" });
        const other = await conveyor.enqueue({ queue: "q", name: "y" });
        await conveyor.cancel(job.id);
        respond = (call) => new Response("", { status: JSON.parse(call.body).event === "job.enqueued" && JSON.parse(call.body).data.id === job.id ? 503 : 200 });
        await pump();
        // job's job.enqueued failed: its job.cancelled waits; the other job's event went.
        expect(bodies().map((b) => [b.event, b.data.id])).toEqual([
          ["job.enqueued", job.id],
          ["job.enqueued", other.id],
        ]);
        clock.advance(60_000);
        await d.deliverDue(); // the retry fails again (attempt 2 of 3)
        clock.advance(60_000);
        await d.deliverDue(); // attempt 3 of 3 fails: dead; job.cancelled can go now
        await d.deliverDue();
        expect(bodies().map((b) => [b.event, b.data.id]).slice(2)).toEqual([
          ["job.enqueued", job.id],
          ["job.enqueued", job.id],
          ["job.cancelled", job.id],
        ]);
      });
    });

    describe("job.expired", () => {
      it("is delivered to a webhook of its queue and to one of *, signed, with the deadline and the reason; a retry sends the same event id", async () => {
        const ofQueue = await hook({ url: "https://example.test/late", secret: SECRET, events: ["job.expired"], queues: ["late"] });
        const all = await hook({ secret: SECRET, events: ["*"] });
        const elsewhere = await hook({ secret: SECRET, events: ["job.expired"], queues: ["other"] });
        const job = await conveyor.enqueue({ queue: "late", name: "report", expireAfterMs: 1_000 });
        clock.advance(1_000);
        expect(await new Maintenance(conveyor).expireOverdue()).toBe(1);
        await store.sequenceEvents(10_000); // PostgreSQL: events are listed once they have positions
        const [expired] = (await store.listEvents()).filter((e) => e.type === "job.expired");
        // The queue's webhook fails once, then succeeds; the * webhook gets it at once.
        let failOnce = true;
        respond = (call) => {
          if (failOnce && call.url === "https://example.test/late" && call.headers["conveyor-event"] === "job.expired") {
            failOnce = false;
            return new Response("down", { status: 503 });
          }
          return new Response("ok");
        };
        await pump();
        clock.advance(60_000);
        await d.deliverDue();
        const expiredCalls = calls.filter((c) => c.headers["conveyor-event"] === "job.expired");
        // The queue's webhook twice (the failure, then the retry), * once; the other queue's never.
        expect(expiredCalls).toHaveLength(3);
        const body = {
          id: expired!.uid,
          event: "job.expired",
          position: expired!.position,
          createdAt: new Date(T + 1_000).toISOString(),
          data: { id: job.id, queue: "late", name: "report", state: "expired", attempts: 0, result: null, lastError: null, expiresAt: new Date(T + 1_000).toISOString(), expireAfterMs: 1_000, reason: "deadline_passed", workerId: null },
        };
        for (const call of expiredCalls) {
          expect(JSON.parse(call.body)).toEqual(body);
          expect(call.headers[EVENT_ID_HEADER]).toBe(expired!.uid);
          expect(verify(SECRET, call.body, call.headers[SIGNATURE_HEADER]!, Math.floor(clock.now() / 1000))).toBe(true);
        }
        expect((await d.deliveries(ofQueue.id)).map((x) => [x.event, x.status, x.attempts, x.eventUid])).toEqual([["job.expired", "succeeded", 2, expired!.uid]]);
        expect((await d.deliveries(all.id)).filter((x) => x.event === "job.expired").map((x) => [x.status, x.eventUid])).toEqual([["succeeded", expired!.uid]]);
        expect(await d.deliveries(elsewhere.id)).toEqual([]);
      });

      it("is an event a webhook can subscribe to by name; a job without a deadline has no deadline fields in its bodies", async () => {
        await expect(hook({ events: ["job.expired", "job.dead"] })).resolves.toMatchObject({ events: ["job.expired", "job.dead"] });
        await expect(hook({ events: ["job.claimed"] })).rejects.toThrow(
          new ValidationError("event job.claimed is not delivered to webhooks; use one of job.enqueued, job.completed, job.failed, job.retrying, job.dead, job.cancelled, job.released, job.expired, flow.completed, flow.failed, batch.completed, batch.failed, batch.cancelled, batch.retried, worker.registered, worker.draining, worker.resumed, worker.stale, worker.left, group.limit_set, group.limit_removed, queue.breaker_opened, queue.breaker_closed or *"),
        );
        await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "plain" });
        await pump();
        expect(Object.keys(JSON.parse(calls.at(-1)!.body).data).sort()).toEqual(["attempts", "id", "lastError", "name", "queue", "result", "state", "workerId"]);
      });
    });

    describe("retries", () => {
      it("retries after an exponential delay with jitter until it succeeds", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        let failures = 2;
        respond = () => (failures-- > 0 ? new Response("down", { status: 503 }) : new Response("ok"));
        await pump();
        const delay = (attempt: number) => backoffDelay({ type: "exponential", baseMs: 1000, maxMs: 60_000, jitter: true }, attempt, () => 0.5);
        let [delivery] = await d.deliveries(x.id);
        expect(delivery).toMatchObject({ status: "pending", attempts: 1, lastStatusCode: 503, lastError: "HTTP 503", nextAttemptAt: T + delay(1) });
        clock.advance(delay(1) - 1);
        await d.deliverDue();
        expect(calls).toHaveLength(1); // not due yet
        clock.advance(1);
        await d.deliverDue();
        [delivery] = await d.deliveries(x.id);
        expect(delivery).toMatchObject({ status: "pending", attempts: 2, nextAttemptAt: clock.now() + delay(2) });
        expect(delay(2)).toBeGreaterThan(delay(1));
        clock.advance(delay(2));
        await d.deliverDue();
        [delivery] = await d.deliveries(x.id);
        expect(delivery).toMatchObject({ status: "succeeded", attempts: 3, lastStatusCode: 200, lastError: null, nextAttemptAt: null });
        // The same event, the same delivery, each time.
        expect(new Set(calls.map((c) => c.headers[EVENT_ID_HEADER])).size).toBe(1);
        expect(new Set(calls.map((c) => c.headers["conveyor-delivery"])).size).toBe(1);
      });

      it("after webhookMaxAttempts it is dead: shown as failed; network errors and timeouts are failures too", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        let n = 0;
        respond = (call) => {
          n++;
          if (n === 1) throw new Error("ECONNREFUSED");
          if (n === 2) return new Promise((_, reject) => call.signal.addEventListener("abort", () => reject(new Error("timed out")))); // aborted at webhookTimeoutMs
          return new Response("", { status: 500 });
        };
        await pump();
        for (let i = 0; i < 2; i++) {
          clock.advance(60_000);
          await d.deliverDue();
        }
        const [delivery] = await d.deliveries(x.id);
        expect(delivery).toMatchObject({ status: "dead", attempts: 3, lastStatusCode: 500, nextAttemptAt: null });
        expect(deliveryView(delivery!).status).toBe("failed");
        expect(records.find((r) => r.msg === "webhook delivery failed permanently")).toMatchObject({ deliveryId: delivery!.id, attempts: 3 });
        clock.advance(600_000);
        await d.deliverDue();
        expect(calls).toHaveLength(3);
        expect(d.stats).toMatchObject({ succeeded: 0, failed: 3, dead: 1 });
      });

      it("redeliver: a fresh delivery of the same event (same id and body), sent at the next pass", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        respond = () => new Response("", { status: 500 });
        await pump();
        for (let i = 0; i < 2; i++) {
          clock.advance(60_000);
          await d.deliverDue();
        }
        const [dead] = await d.deliveries(x.id);
        respond = () => new Response("ok");
        const fresh = await d.redeliver(x.id, dead!.id);
        expect(fresh).toMatchObject({ status: "pending", attempts: 0, eventUid: dead!.eventUid, body: dead!.body, webhookId: x.id });
        expect(fresh.id).not.toBe(dead!.id);
        await d.deliverDue();
        expect(calls.at(-1)!.headers).toMatchObject({ [EVENT_ID_HEADER]: dead!.eventUid, "conveyor-delivery": fresh.id });
        expect((await store.forTenant(DEFAULT_TENANT).getDelivery(x.id, fresh.id))!.status).toBe("succeeded");
        expect((await store.forTenant(DEFAULT_TENANT).getDelivery(x.id, dead!.id))!.status).toBe("dead");
        await expect(d.redeliver(x.id, "nope")).rejects.toThrow(NotFoundError);
        await expect(d.redeliver("nope", dead!.id)).rejects.toThrow(NotFoundError);
      });
    });

    describe("trace and latency", () => {
      const TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
      const latency = async () =>
        (await store.listMetricSamples()).filter((m) => m.name === "conveyor_webhook_delivery_seconds").map((m) => [m.queue, m.le, m.value]);

      it("each attempt sends the job's trace with a span of its own; an event without a trace sends none", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "traced", traceparent: TP });
        await conveyor.enqueue({ queue: "q", name: "untraced" });
        // The traced one's first attempt fails: it is sent twice.
        let failed = false;
        respond = (call) => (JSON.parse(call.body).data.name === "traced" && !failed ? ((failed = true), new Response("", { status: 503 })) : new Response("ok"));
        await pump();
        clock.advance(60_000);
        await pump();
        const traced = calls.filter((c) => JSON.parse(c.body).data.name === "traced").map((c) => c.headers.traceparent!);
        expect(traced).toHaveLength(2);
        for (const t of traced) expect(t).toMatch(/^00-4bf92f3577b34da6a3ce929d0e0e4736-[0-9a-f]{16}-01$/);
        expect(new Set([TP, ...traced]).size).toBe(3);
        const untraced = calls.filter((c) => JSON.parse(c.body).data.name === "untraced");
        expect(untraced.length).toBeGreaterThan(0);
        for (const c of untraced) expect(c.headers).not.toHaveProperty("traceparent");
        expect((await d.deliveries(x.id)).map((del) => del.traceparent).sort()).toEqual([TP, null].sort());
      });

      it("a success adds the time from the event to it to the latency histogram, by the event's queue; a failure doesn't", async () => {
        await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "emails", name: "x" });
        respond = () => new Response("", { status: 500 });
        await pump();
        expect(await latency()).toEqual([]);
        clock.advance(45_000); // the retry is due: delivered 45 s after the event
        respond = () => new Response("ok");
        await d.deliverDue();
        expect(await latency()).toEqual(expect.arrayContaining([["emails", "60", 1], ["emails", "sum", 45], ["emails", "count", 1]]));
        expect(await latency()).toHaveLength(3);
      });

      it("a sender that lost its lease records no latency, even for a success; the one that took over does", async () => {
        await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        let release!: (r: Response) => void;
        respond = () => new Promise<Response>((r) => (release = r));
        await store.sequenceEvents(100);
        await d.fanOut();
        const slow = d.deliverDue();
        await new Promise((r) => setTimeout(r, 50));
        clock.advance(d.leaseMs + 1);
        respond = () => new Response("ok");
        expect(await dispatcher().deliverDue()).toBe(1);
        release(new Response("ok"));
        await slow;
        expect(d.stats.leaseLost).toBe(1);
        expect((await latency()).filter(([, le]) => le === "count")).toEqual([["q", "count", 1]]);
      });
    });

    describe("leases", () => {
      it("a dispatcher whose lease expired can't record its result: the one that took over decides", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        let release!: (r: Response) => void;
        respond = () => new Promise<Response>((r) => (release = r));
        await store.sequenceEvents(100);
        await d.fanOut();
        const slow = d.deliverDue(); // sending, stalled
        await new Promise((r) => setTimeout(r, 50));
        expect(calls).toHaveLength(1);
        // Its lease runs out; another dispatcher takes the delivery over and sends it.
        clock.advance(d.leaseMs + 1);
        const other = dispatcher();
        respond = () => new Response("ok");
        expect(await other.deliverDue()).toBe(1);
        // The stalled one comes back with a failure: it is not recorded.
        release(new Response("", { status: 500 }));
        await slow;
        expect(d.stats.leaseLost).toBe(1);
        const [delivery] = await d.deliveries(x.id);
        expect(delivery).toMatchObject({ status: "succeeded", attempts: 2, lastStatusCode: 200 });
        expect(calls.map((c) => [c.headers["conveyor-delivery"], c.headers[EVENT_ID_HEADER]])).toEqual([
          [delivery!.id, delivery!.eventUid],
          [delivery!.id, delivery!.eventUid],
        ]);
      });

      // The fencing token is what refuses it here: the delivery is still pending (the new holder
      // hasn't answered), so a status check alone would let the stale result through, end the new
      // holder's lease and let a third dispatcher send it at the same time.
      it("a stale sender's result is refused while the new holder is still sending; the new holder's is recorded", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        const pending: ((r: Response) => void)[] = [];
        respond = () => new Promise<Response>((r) => pending.push(r));
        await store.sequenceEvents(100);
        await d.fanOut();
        const stale = d.deliverDue();
        await new Promise((r) => setTimeout(r, 50));
        clock.advance(d.leaseMs + 1);
        const other = dispatcher();
        const current = other.deliverDue();
        await new Promise((r) => setTimeout(r, 50));
        expect(pending).toHaveLength(2);
        pending[0]!(new Response("", { status: 500 }));
        await stale;
        expect(d.stats.leaseLost).toBe(1);
        const [during] = await d.deliveries(x.id);
        expect(during).toMatchObject({ status: "pending", attempts: 2, lastStatusCode: null });
        // Still leased to the new holder: nobody else can claim it.
        expect(await dispatcher().deliverDue()).toBe(0);
        pending[1]!(new Response("ok"));
        await current;
        expect(await d.deliveries(x.id)).toEqual([expect.objectContaining({ status: "succeeded", attempts: 2, lastStatusCode: 200 })]);
        expect(calls).toHaveLength(2);
      });

      it("a delivery whose sender died on its last attempt goes dead at the next claim, without another send", async () => {
        const x = await hook({ events: ["job.enqueued"] });
        await conveyor.enqueue({ queue: "q", name: "x" });
        await store.sequenceEvents(100);
        await d.fanOut();
        const [delivery] = await d.deliveries(x.id);
        // As if two attempts failed, and a dispatcher claimed the third and died.
        await store.claimDeliveries({ now: T, limit: 10, leaseMs: 1000, leaseToken: "a", maxAttempts: 3 });
        await store.forTenant(DEFAULT_TENANT).finishDelivery({ ...delivery!, status: "pending", attempts: 1, nextAttemptAt: T, updatedAt: T }, "a");
        await store.claimDeliveries({ now: T, limit: 10, leaseMs: 1000, leaseToken: "b", maxAttempts: 3 });
        await store.forTenant(DEFAULT_TENANT).finishDelivery({ ...delivery!, status: "pending", attempts: 2, nextAttemptAt: T, updatedAt: T }, "b");
        expect(await store.claimDeliveries({ now: T, limit: 10, leaseMs: 1000, leaseToken: "c", maxAttempts: 3 })).toHaveLength(1);
        clock.advance(1001);
        expect(await d.deliverDue()).toBe(0);
        expect(await store.forTenant(DEFAULT_TENANT).getDelivery(x.id, delivery!.id)).toMatchObject({ status: "dead", attempts: 3, lastError: "the sender of the last attempt lost its lease" });
        expect(calls).toEqual([]);
      });

      it("a disabled or deleted webhook's deliveries aren't sent", async () => {
        await store.forTenant(DEFAULT_TENANT).insertWebhook({ id: "off", url: "https://example.test/off", secret: "s", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: false, createdAt: T, previousSecret: null, previousSecretExpiresAt: null });
        await store.forTenant(DEFAULT_TENANT).insertDelivery({
          id: "d1",
          webhookId: "off",
          event: "job.completed",
          body: "{}",
          status: "pending",
          attempts: 0,
          lastStatusCode: null,
          lastError: null,
          nextAttemptAt: T,
          createdAt: T,
          updatedAt: T,
          eventUid: null,
          orderKey: null,
          seq: null,
          traceparent: null,
        });
        expect(await d.deliverDue()).toBe(0);
        expect(calls).toEqual([]);
      });
    });

    it("metrics: deliveries by status (dead shown as failed), and this process's attempts", async () => {
      await hook({ events: ["job.enqueued"] });
      await conveyor.enqueue({ queue: "q", name: "ok" });
      await conveyor.enqueue({ queue: "q", name: "bad" });
      respond = (call) => new Response("", { status: JSON.parse(call.body).data.name === "bad" ? 500 : 200 });
      await pump();
      for (let i = 0; i < 2; i++) {
        clock.advance(60_000);
        await d.deliverDue();
      }
      const text = await conveyorMetrics(conveyor, { webhooks: d }).render();
      const line = (prefix: string) => text.split("\n").find((l) => l.startsWith(prefix));
      expect(line('conveyor_webhook_deliveries{status="succeeded"}')).toBe('conveyor_webhook_deliveries{status="succeeded"} 1');
      expect(line('conveyor_webhook_deliveries{status="failed"}')).toBe('conveyor_webhook_deliveries{status="failed"} 1');
      expect(line('conveyor_webhook_deliveries{status="pending"}')).toBe('conveyor_webhook_deliveries{status="pending"} 0');
      expect(line('conveyor_webhook_attempts_total{outcome="succeeded"}')).toBe('conveyor_webhook_attempts_total{outcome="succeeded"} 1');
      expect(line('conveyor_webhook_attempts_total{outcome="failed"}')).toBe('conveyor_webhook_attempts_total{outcome="failed"} 3');
    });

    it("start() runs fan-out and delivery on its own; stop() waits for the pass in progress", async () => {
      await hook({ events: ["job.enqueued"] });
      const loop = new WebhookDispatcher(conveyor, async (url, init) => (calls.push({ url, headers: init.headers as Record<string, string>, body: String(init.body), signal: init.signal! }), new Response("ok")), { pollMs: 10 });
      loop.start();
      await conveyor.enqueue({ queue: "q", name: "x" });
      const deadline = Date.now() + 5000;
      while (calls.length === 0 && Date.now() < deadline) {
        await store.sequenceEvents(100);
        await new Promise((r) => setTimeout(r, 10));
      }
      await loop.stop();
      expect(calls).toHaveLength(1);
      await loop.stop(); // again: fine
    });
  });
}
