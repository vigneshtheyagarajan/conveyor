// GET /v1/events (src/api/event-stream.ts): the event log as Server-Sent Events, over real HTTP,
// on SQLite, PostgreSQL on PGlite, and a real server with CONVEYOR_TEST_DATABASE_URL.
import { EventEmitter } from "node:events";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { EventStreams, streamEventData } from "../../src/api/event-stream.js";
import type { RequestContext } from "../../src/api/router.js";
import { ApiServer } from "../../src/api/server.js";
import { Broker } from "../../src/broker/broker.js";
import type { ConveyorConfig } from "../../src/core/config.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { EventSequencer } from "../../src/events/sequencer.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { connectPostgresStore, PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { writeGroupEventsAsBeforeRename } from "../raw-sql.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

interface Message {
  id?: string;
  event?: string;
  data?: string;
  comment?: string;
}

/** An SSE client over fetch: the messages as they arrive (comments included). */
async function openStream(url: string, headers: Record<string, string> = {}) {
  const controller = new AbortController();
  const res = await fetch(url, { headers, signal: controller.signal });
  const messages: Message[] = [];
  let ended = false;
  const reading = (async () => {
    if (!res.body) return;
    const reader = res.body.getReader();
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
          const m: Message = {};
          for (const line of block.split("\n")) {
            if (line.startsWith(":")) m.comment = line.slice(1).trim();
            else {
              const [field, ...rest] = line.split(": ");
              (m as Record<string, string>)[field!] = rest.join(": ");
            }
          }
          messages.push(m);
        }
      }
    } catch {
      // aborted
    } finally {
      ended = true;
    }
  })();
  const events = () => messages.filter((m) => m.event !== undefined);
  return {
    status: res.status,
    headers: res.headers,
    messages,
    events,
    positions: () => events().filter((m) => m.event !== "reset").map((m) => Number(m.id)),
    get ended() {
      return ended;
    },
    async until(check: () => boolean, ms = 10_000) {
      const deadline = Date.now() + ms;
      while (!check()) {
        if (Date.now() > deadline) throw new Error(`timed out; received: ${JSON.stringify(messages).slice(0, 500)}`);
        await new Promise((r) => setTimeout(r, 10));
      }
    },
    async close() {
      controller.abort();
      await reading;
    },
    body: res.status === 200 ? undefined : await res.clone().text().catch(() => undefined),
  };
}

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

for (const spec of specs) {
  describe(`event stream: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    const servers: { api: ApiServer; sequencer: EventSequencer; conveyor: Conveyor; base: string }[] = [];
    const streams: Awaited<ReturnType<typeof openStream>>[] = [];

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      await store.migrate();
    });
    afterEach(async () => {
      for (const s of streams.splice(0)) await s.close();
      for (const s of servers.splice(0)) {
        await s.api.close();
        await s.sequencer.stop();
      }
      await h.cleanup();
    });

    /** A serve-like process on `on` (default: the test's store): its API, its sequencer (PostgreSQL). */
    async function serve(config: Partial<ConveyorConfig> = {}, on: Store = store, tailPollMs = 20) {
      const conveyor = new Conveyor({ store: on, config: { eventPollMs: 20, insecureDisableAuth: true, ...config } });
      const sequencer = new EventSequencer(conveyor, { pollMs: 10, minIntervalMs: 5 });
      const es = new EventStreams(conveyor, { pollMs: tailPollMs });
      sequencer.onSequenced(() => es.nudge());
      sequencer.start();
      const api = new ApiServer({
        conveyor,
        broker: new Broker(conveyor),
        scheduler: new Scheduler(conveyor),
        webhooks: new WebhookDispatcher(conveyor),
        metrics: conveyorMetrics(conveyor, { streams: es }),
        streams: es,
      });
      const { port } = await api.listen(0);
      const s = { api, sequencer, conveyor, base: `http://127.0.0.1:${port}` };
      servers.push(s);
      return s;
    }
    async function stream(base: string, path = "/v1/events", headers: Record<string, string> = {}) {
      const s = await openStream(base + path, headers);
      streams.push(s);
      return s;
    }
    /** n events: a job enqueued each. */
    async function produce(conveyor: Conveyor, n: number, queue = "q") {
      for (let i = 0; i < n; i++) await conveyor.enqueue({ queue, name: "x" });
    }
    async function sequenced(n: number) {
      const deadline = Date.now() + 10_000;
      while ((await store.lastEventPosition()) < n) {
        await store.sequenceEvents(1000);
        if (Date.now() > deadline) throw new Error("not sequenced");
        await new Promise((r) => setTimeout(r, 5));
      }
    }

    it("sends each event as it happens: its position as id, its type as event, the stored event as data", async () => {
      const { conveyor, base } = await serve();
      const s = await stream(base);
      expect(s.status).toBe(200);
      expect(s.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
      expect(s.headers.get("cache-control")).toBe("no-cache");
      await s.until(() => s.messages.length > 0); // the opening comment
      const job = await conveyor.enqueue({ queue: "q", name: "x" });
      await s.until(() => s.events().length === 1);
      const [stored] = await store.listEvents();
      expect(s.events()).toEqual([{ id: String(stored!.position), event: "job.enqueued", data: JSON.stringify(streamEventData(stored!)) }]);
      expect(JSON.parse(s.events()[0]!.data!)).toMatchObject({ id: stored!.uid, position: stored!.position, type: "job.enqueued", jobId: job.id, queue: "q" });
    });

    it("resumes after Last-Event-Id: every event after it, then live ones, without a gap or a duplicate", async () => {
      const { conveyor, base } = await serve();
      await produce(conveyor, 5);
      await sequenced(5);
      const s = await stream(base, "/v1/events", { "last-event-id": "2" });
      await s.until(() => s.positions().length === 3);
      await produce(conveyor, 2);
      await s.until(() => s.positions().length === 5);
      expect(s.positions()).toEqual([3, 4, 5, 6, 7]);
    });

    it("?after=<position> does the same; Last-Event-Id wins over it (EventSource sends it when reconnecting)", async () => {
      const { conveyor, base } = await serve();
      await produce(conveyor, 4);
      await sequenced(4);
      const a = await stream(base, "/v1/events?after=1");
      await a.until(() => a.positions().length === 3);
      expect(a.positions()).toEqual([2, 3, 4]);
      const b = await stream(base, "/v1/events?after=1", { "last-event-id": "3" });
      await b.until(() => b.positions().length === 1);
      expect(b.positions()).toEqual([4]);
    });

    it("catching up while events keep coming: joins the live ones with every position exactly once", async () => {
      const { conveyor, base } = await serve();
      await produce(conveyor, 50);
      const producing = produce(conveyor, 150);
      await new Promise((r) => setTimeout(r, 20));
      const s = await stream(base, "/v1/events?after=0");
      await producing;
      await sequenced(200);
      await s.until(() => s.positions().length >= 200, 20_000);
      expect(s.positions()).toEqual(Array.from({ length: 200 }, (_, i) => i + 1));
    });

    // The hand-over: a stream that caught up from the log ahead of the tail goes live; the tail
    // then hands it the events it has already read, which it must skip.
    it("a stream that caught up ahead of the tail skips what the tail hands it again", async () => {
      const srv = await serve({}, store, 60_000); // the tail reads only when nudged
      await srv.sequencer.stop(); // no nudges from its rounds either
      const a = await stream(srv.base); // live from position 0: the tail starts there
      await a.until(() => a.messages.length > 0);
      // Written by another process: nothing nudges the tail.
      await produce(new Conveyor({ store }), 3);
      await store.sequenceEvents(100);
      const b = await stream(srv.base, "/v1/events?after=0");
      await b.until(() => b.positions().length === 3); // read from the log; b is live now
      srv.api.streams.nudge(); // the tail reads 1-3 and hands them to both
      await a.until(() => a.positions().length === 3);
      await new Promise((r) => setTimeout(r, 100));
      expect(a.positions()).toEqual([1, 2, 3]);
      expect(b.positions()).toEqual([1, 2, 3]);
    });

    it("a position older than retention: one reset event with the oldest position left, then from there", async () => {
      const { conveyor, base } = await serve();
      await produce(conveyor, 6);
      await sequenced(6);
      await store.pruneEvents(Date.now() + 60_000, 3, 0); // no consumers: the 3 oldest go
      const s = await stream(base, "/v1/events?after=1");
      await s.until(() => s.positions().length === 3);
      expect(s.events().map((m) => [m.event, m.id])).toEqual([
        ["reset", "3"],
        ["job.enqueued", "4"],
        ["job.enqueued", "5"],
        ["job.enqueued", "6"],
      ]);
      expect(JSON.parse(s.events()[0]!.data!)).toEqual({ after: 1, oldestPosition: 4 });
    });

    it("a position ahead of the log (another database): a reset, then the new events", async () => {
      const { conveyor, base } = await serve();
      await produce(conveyor, 2);
      await sequenced(2);
      const s = await stream(base, "/v1/events", { "last-event-id": "99" });
      await s.until(() => s.events().length === 1);
      await produce(conveyor, 1);
      await s.until(() => s.positions().length === 1);
      expect(s.events().map((m) => [m.event, m.id])).toEqual([
        ["reset", "2"],
        ["job.enqueued", "3"],
      ]);
    });

    it("filters: types (with a trailing *) and queue, matched as for webhooks (a flow verdict by its jobs' queues)", async () => {
      const { conveyor, base } = await serve();
      const s = await stream(base, "/v1/events?after=0&types=job.completed,flow.*,queue.*&queue=emails");
      const broker = new Broker(conveyor);
      const flow = await conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "emails", name: "x" }] });
      const lease = (await broker.claim(["emails"], "w"))!;
      await broker.complete(lease.job.id, lease.token);
      await produce(conveyor, 1, "other");
      await conveyor.pause("emails");
      await conveyor.pause("other");
      await s.until(() => s.events().length === 3);
      await new Promise((r) => setTimeout(r, 100));
      expect(s.events().map((m) => [m.event, JSON.parse(m.data!).jobId ?? JSON.parse(m.data!).queue ?? JSON.parse(m.data!).flowId])).toEqual([
        ["job.completed", lease.job.id],
        ["flow.completed", flow.id],
        ["queue.paused", "emails"],
      ]);
    });

    it("filters by batch: that batch's own events and its jobs' events, each with the batch id; nothing of other jobs or batches", async () => {
      const { conveyor, base } = await serve();
      const b = (await conveyor.createBatch({ name: "mine", open: true })).batch;
      const other = (await conveyor.createBatch({ name: "other", open: true })).batch;
      const mine = await stream(base, `/v1/events?batch=${b.id}`);
      const finishes = await stream(base, `/v1/events?batch=${b.id}&types=batch.*`);
      const all = await stream(base, "/v1/events");
      await mine.until(() => mine.messages.length > 0);
      await finishes.until(() => finishes.messages.length > 0);
      await all.until(() => all.messages.length > 0);
      const [joined] = (await conveyor.addToBatch(b.id, [{ queue: "q", name: "x" }])).jobs;
      const plain = await conveyor.enqueue({ queue: "q", name: "plain" }); // in no batch
      const [elsewhere] = (await conveyor.addToBatch(other.id, [{ queue: "q", name: "x" }])).jobs; // another batch
      await conveyor.cancelBatch(b.id); // its job cancelled, then its finish
      await mine.until(() => mine.events().length === 3);
      const data = (m: { data?: string }) => JSON.parse(m.data!) as { type: string; jobId: string | null; batchId?: string; data: { batchId?: string } };
      expect(mine.events().map((m) => [m.event, data(m).jobId, data(m).batchId])).toEqual([
        ["job.enqueued", joined!.id, b.id],
        ["job.cancelled", joined!.id, b.id],
        ["batch.cancelled", null, b.id],
      ]);
      expect(data(mine.events()[2]!).data).toMatchObject({ batchId: b.id, name: "mine", outcome: "cancelled" });
      await finishes.until(() => finishes.events().length === 1);
      expect(finishes.events().map((m) => m.event)).toEqual(["batch.cancelled"]);
      // Unfiltered, every event is there, and only those about a batch carry batchId.
      await all.until(() => all.events().length === 5);
      expect(all.events().map((m) => [m.event, data(m).jobId, data(m).batchId ?? "-"])).toEqual([
        ["job.enqueued", joined!.id, b.id],
        ["job.enqueued", plain.id, "-"],
        ["job.enqueued", elsewhere!.id, other.id],
        ["job.cancelled", joined!.id, b.id],
        ["batch.cancelled", null, b.id],
      ]);
      expect(Object.keys(data(all.events()[1]!))).not.toContain("batchId");
      // Another tenant's batch (or no such batch) is a filter that matches nothing; an empty one is refused.
      const bad = await fetch(`${base}/v1/events?batch=`);
      expect(bad.status).toBe(400);
      expect(((await bad.json()) as { error: { code: string } }).error.code).toBe("validation_error");
    });

    it("carries job.expired: a stream filtered by its queue, or by its job id (jobId), gets it; a job without a deadline has no deadline fields", async () => {
      const { conveyor, base } = await serve();
      const late = await conveyor.enqueue({ queue: "late", name: "x", expireAfterMs: 60_000 });
      const other = await conveyor.enqueue({ queue: "other", name: "x", expireAfterMs: 60_000 });
      const plain = await conveyor.enqueue({ queue: "late", name: "y" });
      const expired = await store.expireOverdue(Math.max(late.expiresAt!, other.expiresAt!), 10);
      expect(expired.jobs.map((t) => t.job.id).sort()).toEqual([late.id, other.id].sort());
      const byQueue = await stream(base, `/v1/events?after=0&queue=late`);
      const byJob = await stream(base, `/v1/events?after=0&jobId=${late.id}`);
      const expiries = await stream(base, `/v1/events?after=0&types=job.expired`);
      await byQueue.until(() => byQueue.events().length === 3);
      await byJob.until(() => byJob.events().length === 2);
      await expiries.until(() => expiries.events().length === 2);
      const seen = (s: Awaited<ReturnType<typeof stream>>) => s.events().map((m) => [m.event, (JSON.parse(m.data!) as { jobId: string }).jobId]);
      expect(seen(byQueue)).toEqual([
        ["job.enqueued", late.id],
        ["job.enqueued", plain.id],
        ["job.expired", late.id],
      ]);
      expect(seen(byJob)).toEqual([
        ["job.enqueued", late.id],
        ["job.expired", late.id],
      ]);
      expect(seen(expiries).map(([, id]) => id).sort()).toEqual([late.id, other.id].sort());
      const expiredData = JSON.parse(byJob.events()[1]!.data!) as { queue: string; data: { job: Record<string, unknown>; from: string } };
      expect(expiredData).toMatchObject({ queue: "late", data: { from: "waiting", job: { id: late.id, state: "expired", expiresAt: late.expiresAt, expireAfterMs: 60_000 } } });
      const plainJob = (JSON.parse(byQueue.events()[1]!.data!) as { data: { job: Record<string, unknown> } }).data.job;
      expect(plainJob).not.toHaveProperty("expiresAt");
      expect(plainJob).not.toHaveProperty("expireAfterMs");
    });

    it("a job in a concurrency group: its key in the job of its events; a job without one has none", async () => {
      const { conveyor, base } = await serve();
      const s = await stream(base, "/v1/events?after=0&types=job.enqueued");
      const keyed = await conveyor.enqueue({ queue: "q", name: "x", concurrencyKey: "customer:1" });
      const plain = await conveyor.enqueue({ queue: "q", name: "x" });
      await s.until(() => s.events().length === 2);
      const jobs = s.events().map((m) => (JSON.parse(m.data!) as { data: { job: Record<string, unknown> } }).data.job);
      expect(jobs.map((j) => [j.id, j.concurrencyKey])).toEqual([[keyed.id, "customer:1"], [plain.id, undefined]]);
      expect("concurrencyKey" in jobs[1]!).toBe(false);
    });

    it("shows a concurrency group's limit set and removed, filtered by type (group.*) and queue", async () => {
      const { conveyor, base } = await serve();
      const s = await stream(base, "/v1/events?after=0&types=group.*&queue=emails");
      await conveyor.setGroupLimit("emails", "k", 2);
      await conveyor.setGroupLimit("other", "k", 2);
      await conveyor.deleteGroupLimit("emails", "k");
      await s.until(() => s.events().length === 2);
      await new Promise((r) => setTimeout(r, 100));
      expect(s.events().map((m) => [m.event, JSON.parse(m.data!).queue, JSON.parse(m.data!).data])).toEqual([
        ["group.limit_set", "emails", { queue: "emails", concurrencyKey: "k", limit: 2, previousLimit: null }],
        ["group.limit_removed", "emails", { queue: "emails", concurrencyKey: "k", limit: null, previousLimit: 2 }],
      ]);
    });

    it("replays group events stored before the rename (maxActive, previousMaxActive) with today's names", async () => {
      const { conveyor, base } = await serve();
      await conveyor.setGroupLimit("emails", "k", 2);
      await conveyor.deleteGroupLimit("emails", "k");
      await sequenced(2);
      await writeGroupEventsAsBeforeRename(store);
      const s = await stream(base, "/v1/events?after=0&types=group.*");
      await s.until(() => s.events().length === 2);
      expect(s.events().map((m) => JSON.parse(m.data!).data)).toEqual([
        { queue: "emails", concurrencyKey: "k", limit: 2, previousLimit: null },
        { queue: "emails", concurrencyKey: "k", limit: null, previousLimit: 2 },
      ]);
    });

    it("filters by tags (all, or any), against the tags each event recorded: the same whether replayed from the log or sent live", async () => {
      const { conveyor, base } = await serve();
      const a = await conveyor.enqueue({ queue: "q", name: "a", tags: ["campaign:a", "vip"] });
      const b = await conveyor.enqueue({ queue: "q", name: "b", tags: ["campaign:b"] });
      const plain = await conveyor.enqueue({ queue: "q", name: "plain" });
      // b gets the tag after its enqueue: that event stays as it was; the change (and what follows) has it.
      await conveyor.addTags(b.id, ["campaign:a"]);
      await conveyor.removeTags(a.id, ["campaign:a"]);
      await sequenced(5);
      const replay = await stream(base, "/v1/events?after=0&tags=campaign:a");
      const any = await stream(base, "/v1/events?after=0&tags=campaign:a,vip&tagMatch=any");
      const all = await stream(base, "/v1/events?after=0&tags=campaign:a,vip");
      await replay.until(() => replay.events().length === 2);
      // Live, after both caught up.
      await conveyor.cancel(b.id);
      await conveyor.cancel(a.id);
      await conveyor.cancel(plain.id);
      await replay.until(() => replay.events().length === 3);
      await any.until(() => any.events().length === 5);
      await new Promise((r) => setTimeout(r, 100));
      const seen = (x: typeof replay) => x.events().map((m) => [m.event, (JSON.parse(m.data!) as { jobId: string }).jobId]);
      expect(seen(replay)).toEqual([
        ["job.enqueued", a.id],
        ["job.tags_changed", b.id],
        ["job.cancelled", b.id],
      ]);
      expect(seen(any)).toEqual([
        ["job.enqueued", a.id],
        ["job.tags_changed", b.id],
        ["job.tags_changed", a.id],
        ["job.cancelled", b.id],
        ["job.cancelled", a.id],
      ]);
      expect(seen(all)).toEqual([["job.enqueued", a.id]]);
      // The job as the event recorded it, its tags included.
      expect(JSON.parse(replay.events()[0]!.data!).data.job.tags).toEqual(["campaign:a", "vip"]);
      expect(JSON.parse(replay.events()[2]!.data!).data.job.tags).toEqual(["campaign:b", "campaign:a"]);
    });

    it("refuses bad parameters with 400", async () => {
      const { base } = await serve();
      for (const path of ["/v1/events?types=job.exploded", "/v1/events?types=nope*", "/v1/events?queue=bad%20name", "/v1/events?after=-1", "/v1/events?after=x", `/v1/events?jobId=${Array.from({ length: 101 }, (_, i) => `j${i}`).join(",")}`, `/v1/events?jobId=${"x".repeat(129)}`, "/v1/events?tags=bad%20tag", "/v1/events?tags=a,b,c,d,e,f", "/v1/events?tags=a&tagMatch=most"]) {
        const res = await fetch(base + path);
        expect({ path, status: res.status }).toEqual({ path, status: 400 });
        expect(((await res.json()) as { error: { code: string } }).error.code).toBe("validation_error");
      }
    });

    it("sends a heartbeat comment every streamHeartbeatMs, with the cursor as its id while nothing matched", async () => {
      const { conveyor, base } = await serve({ streamHeartbeatMs: 50 });
      const s = await stream(base, "/v1/events?types=flow.*");
      await produce(conveyor, 3);
      await sequenced(3);
      await s.until(() => s.messages.some((m) => m.comment === "heartbeat" && m.id === "3"));
      expect(s.events()).toEqual([]);
    });

    it("at most streamMaxConnections per process: the next is refused with 503; a closed one frees its place", async () => {
      const { base, api } = await serve({ streamMaxConnections: 2 });
      const a = await stream(base);
      await stream(base);
      const refused = await fetch(`${base}/v1/events`);
      expect(refused.status).toBe(503);
      expect(((await refused.json()) as { error: { code: string } }).error.code).toBe("unavailable");
      await a.close();
      const deadline = Date.now() + 5000;
      while (api.streams.stats.open > 1 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
      expect((await stream(base)).status).toBe(200);
    });

    it("at most streamMaxPerTenant streams of one tenant per process: the next is refused with 429, naming the limit; a closed one frees its place", async () => {
      const { base, api } = await serve({ streamMaxPerTenant: 2, streamMaxConnections: 10 });
      const a = await stream(base);
      await stream(base, "/v1/events?tags=x");
      const refused = await fetch(`${base}/v1/events?tags=y`);
      expect(refused.status).toBe(429);
      expect(await refused.json()).toEqual({
        error: {
          code: "limit_exceeded",
          message: "too many event streams for tenant default: at most 2 open at once per process (CONVEYOR_STREAM_MAX_PER_TENANT); close one first",
          limit: "streamMaxPerTenant",
          max: 2,
        },
      });
      await a.close();
      const deadline = Date.now() + 5000;
      while (api.streams.stats.open > 1 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
      expect((await stream(base)).status).toBe(200);
    });

    it("a suspended tenant's streams end, live or catching up, and it can't open another; resumed, it can", async () => {
      const { base, conveyor } = await serve();
      await produce(conveyor, 3);
      await sequenced(3);
      const live = await stream(base, "/v1/events?after=0&tags=a");
      await live.until(() => live.messages.length > 0);
      await new Promise((r) => setTimeout(r, 100)); // caught up: live
      // Suspended through this process's store: at once (another process's suspension: within the tenant check's interval).
      await store.setTenantStatus(conveyor.tenant, "suspended", Date.now());
      await live.until(() => live.ended);
      const refused = await fetch(`${base}/v1/events?after=0`);
      expect(refused.status).toBe(403);
      expect(((await refused.json()) as { error: { code: string } }).error.code).toBe("tenant_unavailable");
      await store.setTenantStatus(conveyor.tenant, "active", Date.now());
      const again = await stream(base, "/v1/events?after=0");
      await again.until(() => again.positions().length === 3);
    });

    it("a disconnect frees the stream and stops the tail; close() ends open streams; metrics count streams and bytes", async () => {
      const { base, api, conveyor } = await serve();
      const s = await stream(base, "/v1/events?after=0");
      await produce(conveyor, 2);
      await s.until(() => s.positions().length === 2);
      const text = await (await fetch(`${base}/metrics`)).text();
      expect(text).toContain("conveyor_event_streams 1");
      expect(Number(/conveyor_event_stream_bytes_total (\d+)/.exec(text)![1])).toBeGreaterThan(0);
      await s.close();
      const deadline = Date.now() + 5000;
      while ((api.streams.stats.open > 0 || (api.streams as unknown as { tailCursor?: number }).tailCursor !== undefined) && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 10));
      }
      expect(api.streams.stats.open).toBe(0);
      expect((api.streams as unknown as { tailCursor?: number }).tailCursor).toBeUndefined();
      const open = await stream(base);
      await open.until(() => open.messages.length > 0);
      await api.close();
      await open.until(() => open.ended);
    });

    it("several serve processes: a stream resumed on another one carries on without a gap or a duplicate", async () => {
      const first = await serve();
      let other: Store;
      if (store instanceof SqliteStore) other = new SqliteStore((store.db as unknown as { location(): string }).location());
      else if (TEST_DATABASE_URL && spec.name.includes("server")) other = await connectPostgresStore(TEST_DATABASE_URL, { schema: (store as PostgresStore).schema, poolSize: 2 });
      else other = store; // PGlite: one database in this process
      try {
        const second = await serve({}, other);
        await produce(first.conveyor, 3);
        const a = await stream(first.base, "/v1/events?after=0");
        await a.until(() => a.positions().length === 3);
        await a.close();
        await produce(second.conveyor, 2);
        const b = await stream(second.base, "/v1/events", { "last-event-id": String(a.positions().at(-1)) });
        await produce(first.conveyor, 1);
        await b.until(() => b.positions().length === 3);
        expect([...a.positions(), ...b.positions()]).toEqual([1, 2, 3, 4, 5, 6]);
      } finally {
        if (other !== store) {
          for (const s of servers.splice(1)) {
            await s.api.close();
            await s.sequencer.stop();
          }
          await other.close();
        }
      }
    });
  });
}

describe("a client that doesn't read", () => {
  it("is closed once its write buffer passes streamMaxBufferBytes", async () => {
    const store = new SqliteStore(":memory:");
    const conveyor = new Conveyor({ store, config: { streamMaxBufferBytes: 4096, eventPollMs: 10 } });
    await conveyor.init();
    const streams = new EventStreams(conveyor, { pollMs: 10 });
    // A response whose client reads nothing: everything written stays buffered.
    class Unread extends EventEmitter {
      writableLength = 0;
      writableNeedDrain = false;
      writableEnded = false;
      destroyed = false;
      writeHead() {}
      write(chunk: string) {
        this.writableLength += Buffer.byteLength(chunk);
        return true;
      }
      end() {
        this.writableEnded = true;
        this.emit("close");
      }
      destroy() {
        this.destroyed = true;
        this.emit("close");
      }
    }
    const res = new Unread();
    const tenant = { id: conveyor.tenant, conveyor } as unknown as RequestContext["tenant"]; // what the server sets for a request of a token
    const ctx = { req: { headers: {} }, res, query: new URLSearchParams(), requestId: "r", tenant } as unknown as RequestContext;
    const handled = streams.handle(ctx);
    for (let i = 0; i < 50; i++) await conveyor.enqueue({ queue: "q", name: "x", payload: { pad: "x".repeat(50) } });
    await handled; // the stream ended
    expect(res.destroyed).toBe(true);
    expect(streams.stats).toMatchObject({ open: 0, closedSlow: 1 });
    await streams.close();
    await store.close();
  });
});
