// Trace context (W3C traceparent) on every backend: kept on the job as given when it was enqueued
// (an invalid one ignored), given to a flow's jobs, kept across retries, and on the job's events
// in the log. The API header is in api-jobs/api-flows, the CLI flag in cli.test.ts, the webhook
// header in webhooks.test.ts, and the worker's log line and the processes together in
// webhooks-e2e.test.ts.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const OTHER = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00";
const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

for (const spec of specs) {
  describe(`traceparent: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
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
      store = h.store;
      clock = new ManualClock(T);
      conveyor = new Conveyor({ store, clock });
      await conveyor.init();
      broker = new Broker(conveyor, { random: () => 0.5 });
    });
    afterEach(async () => {
      await h.cleanup();
    });

    it("is kept on the job as given; an invalid one is ignored, not an error", async () => {
      const traced = await conveyor.enqueue({ queue: "q", name: "x", traceparent: TP });
      expect(traced.traceparent).toBe(TP);
      expect((await conveyor.getJob(traced.id)).traceparent).toBe(TP);
      const invalid = await conveyor.enqueue({ queue: "q", name: "x", traceparent: "00-nope" });
      expect((await conveyor.getJob(invalid.id)).traceparent).toBeNull();
      const none = await conveyor.enqueue({ queue: "q", name: "x" });
      expect(none.traceparent).toBeNull();
      const [bulk] = await conveyor.enqueueBulk([{ queue: "q", name: "x", traceparent: OTHER }]);
      expect((await conveyor.getJob(bulk!.id)).traceparent).toBe(OTHER);
    });

    it("stays across a retry, and every event of the job carries it", async () => {
      const job = await conveyor.enqueue({ queue: "q", name: "x", traceparent: TP });
      let lease = (await broker.claim(["q"], "w"))!;
      expect(lease.job.traceparent).toBe(TP);
      await broker.fail(job.id, lease.token, "once", { retryInMs: 10 });
      clock.advance(10);
      await new Maintenance(conveyor).promote();
      lease = (await broker.claim(["q"], "w"))!;
      expect(lease.job).toMatchObject({ id: job.id, attempts: 2, traceparent: TP });
      await broker.complete(job.id, lease.token, null);
      await store.sequenceEvents(100);
      const events = (await store.listEvents()).filter((e) => e.jobId === job.id);
      expect(events.map((e) => e.type)).toEqual(["job.enqueued", "job.claimed", "job.failed", "job.retrying", "job.promoted", "job.claimed", "job.completed"]);
      expect(events.every((e) => e.traceparent === TP)).toBe(true);
    });

    it("a flow's trace goes to each of its jobs; a job's own wins", async () => {
      const flow = await conveyor.enqueueFlow({
        traceparent: TP,
        jobs: [
          { key: "a", queue: "q", name: "x" },
          { key: "b", queue: "q", name: "y", dependsOn: ["a"], traceparent: OTHER },
        ],
      });
      const byKey = Object.fromEntries(flow.jobs.map((j) => [j.flowKey, j.traceparent]));
      expect(byKey).toEqual({ a: TP, b: OTHER });
      await conveyor.enqueueFlow({ traceparent: "garbage", jobs: [{ key: "c", queue: "q", name: "z" }] });
      expect((await conveyor.listJobs({ name: "z" })).items[0]!.traceparent).toBeNull();
      // Queue and flow events have no trace.
      await conveyor.pause("q");
      await store.sequenceEvents(100);
      expect((await store.listEvents()).find((e) => e.type === "queue.paused")!.traceparent).toBeNull();
    });
  });
}
