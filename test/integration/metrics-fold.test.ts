// The folded metrics (src/metrics/folder.ts) on every backend: the "metrics" consumer adds each
// event's increments to metric_samples in the transaction that moves its cursor, so any number of
// folders (processes) count each event once, and every process renders the same values.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { METRICS, OTHER_QUEUE } from "../../src/metrics/fold.js";
import { MetricsFolder } from "../../src/metrics/folder.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { memoryLogger } from "../helpers.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

/** Make every move of an event consumer's cursor fail, in the database itself. */
async function failCursorMoves(store: Store, on: boolean): Promise<void> {
  if (store instanceof SqliteStore) {
    store.db.exec(on ? "CREATE TRIGGER fail_cursor BEFORE UPDATE ON event_consumers BEGIN SELECT RAISE(ABORT, 'forced cursor failure'); END" : "DROP TRIGGER fail_cursor");
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(
      on
        ? `CREATE FUNCTION ${s}.fail_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced cursor failure'; END $$;
           CREATE TRIGGER fail_cursor BEFORE UPDATE ON ${s}.event_consumers FOR EACH ROW EXECUTE FUNCTION ${s}.fail_cursor();`
        : `DROP FUNCTION ${s}.fail_cursor() CASCADE`,
    );
  }
}

for (const spec of specs) {
  describe(`folded metrics: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let clock: ManualClock;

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
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** A Conveyor on the shared store: one per "process". */
    async function proc(config: Record<string, unknown> = {}) {
      const conveyor = new Conveyor({ store, clock, config: { leaseMs: 60_000, ...config } });
      await conveyor.init();
      return { conveyor, broker: new Broker(conveyor, { random: () => 0.5 }), folder: new MetricsFolder(conveyor, { batchSize: 7 }), metrics: conveyorMetrics(conveyor) };
    }
    /** Counter values by [name, queue]. */
    async function counters(): Promise<Record<string, number>> {
      const out: Record<string, number> = {};
      for (const s of await store.listMetricSamples()) if (s.le === "") out[`${s.name} ${s.queue || s.labels}`] = s.value;
      return out;
    }
    const folded = (text: string) => text.split("\n").filter((l) => /^conveyor_(jobs_|job_|flows_)/.test(l)).join("\n");

    it("every event is folded once by several folders at once, events from before the first fold included", async () => {
      const a = await proc();
      const b = await proc();
      // Work before any folder ran, then more while two of them fold at once.
      const jobs = [];
      for (let i = 0; i < 12; i++) jobs.push(await a.conveyor.enqueue({ queue: i % 3 ? "a" : "b", name: "x", maxAttempts: 1 }));
      await store.sequenceEvents(10_000);
      const rounds = [];
      for (let i = 0; i < 12; i++) {
        clock.advance(1000);
        const lease = (await b.broker.claim(["a", "b"], "w"))!;
        clock.advance(250);
        if (i % 4 === 0) await b.broker.fail(lease.job.id, lease.token, "boom");
        else await b.broker.complete(lease.job.id, lease.token, null);
        await store.sequenceEvents(10_000);
        rounds.push(a.folder.fold(), b.folder.fold());
      }
      await Promise.all(rounds);
      await store.sequenceEvents(10_000);
      await Promise.all([a.folder.fold(), b.folder.fold()]);

      // What the log holds, counted directly.
      const events = await store.listEvents({ limit: 10_000 });
      const count = (type: string, queue: string) => events.filter((e) => e.type === type && e.queue === queue).length;
      expect(await counters()).toEqual({
        [`${METRICS.enqueued.name} a`]: count("job.enqueued", "a"),
        [`${METRICS.enqueued.name} b`]: count("job.enqueued", "b"),
        [`${METRICS.completed.name} a`]: count("job.completed", "a"),
        [`${METRICS.completed.name} b`]: count("job.completed", "b"),
        [`${METRICS.failed.name} a`]: count("job.failed", "a"),
        [`${METRICS.failed.name} b`]: count("job.failed", "b"),
        [`${METRICS.dead.name} a`]: count("job.dead", "a"),
        [`${METRICS.dead.name} b`]: count("job.dead", "b"),
      });
      expect(count("job.enqueued", "a") + count("job.enqueued", "b")).toBe(12);
      expect(count("job.completed", "a") + count("job.completed", "b")).toBe(9);

      // Histograms: every claim waited 1 s after its job was due... or longer, for the later ones.
      const samples = await store.listMetricSamples();
      const total = (name: string, le: string) => samples.filter((s) => s.name === name && s.le === le).reduce((n, s) => n + s.value, 0);
      expect(total(METRICS.wait.name, "count")).toBe(12);
      expect(total(METRICS.wait.name, "sum")).toBeCloseTo(jobs.reduce((n, _j, i) => n + (i + 1) * 1 + i * 0.25, 0), 6);
      expect(total(METRICS.duration.name, "count")).toBe(9);
      expect(total(METRICS.duration.name, "sum")).toBeCloseTo(9 * 0.25, 6);
      expect(total(METRICS.duration.name, "0.25")).toBe(9);

      // Both processes render the same folded metrics.
      const textA = folded(await a.metrics.render());
      expect(textA).toContain('conveyor_jobs_completed_total{queue="a"}');
      expect(folded(await b.metrics.render())).toBe(textA);
    });

    it("a fold that can't move its cursor adds nothing: the next fold counts each event once", async () => {
      const a = await proc();
      await a.conveyor.enqueue({ queue: "q", name: "x" });
      await store.sequenceEvents(100);
      await a.folder.fold(); // registers the consumer
      await a.conveyor.enqueue({ queue: "q", name: "y" });
      await store.sequenceEvents(100);
      await failCursorMoves(store, true);
      await expect(a.folder.fold()).rejects.toThrow(/forced cursor failure/);
      expect(await counters()).toEqual({ [`${METRICS.enqueued.name} q`]: 1 });
      await failCursorMoves(store, false);
      expect(await a.folder.fold()).toBe(1);
      expect(await counters()).toEqual({ [`${METRICS.enqueued.name} q`]: 2 });
    });

    it("start() folds in the background; a failed fold is logged and the loop goes on; stop() waits for it", async () => {
      const logs = memoryLogger();
      const conveyor = new Conveyor({ store, clock, logger: logs.logger });
      await conveyor.init();
      const folder = new MetricsFolder(conveyor, { pollMs: 10 });
      await folder.fold(); // registered
      await failCursorMoves(store, true);
      await conveyor.enqueue({ queue: "q", name: "x" });
      await store.sequenceEvents(100);
      folder.start();
      const deadline = Date.now() + 5000;
      while (!logs.records.some((r) => r.msg === "folding metrics failed") && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
      expect(logs.records.find((r) => r.msg === "folding metrics failed")).toMatchObject({ level: "error", component: "metrics" });
      await failCursorMoves(store, false);
      while (!(await counters())[`${METRICS.enqueued.name} q`] && Date.now() < deadline) await new Promise((r) => setTimeout(r, 10));
      await folder.stop();
      await folder.stop(); // again: fine
      expect(await counters()).toEqual({ [`${METRICS.enqueued.name} q`]: 1 });
    });

    it("a new folder (a restart) goes on from the stored cursor: nothing is counted twice", async () => {
      const a = await proc();
      await a.conveyor.enqueue({ queue: "q", name: "x" });
      await store.sequenceEvents(100);
      expect(await a.folder.fold()).toBe(1);
      const restarted = await proc();
      expect(await restarted.folder.fold()).toBe(0);
      await a.conveyor.enqueue({ queue: "q", name: "y" });
      await store.sequenceEvents(100);
      expect(await restarted.folder.fold()).toBe(1);
      expect(await counters()).toEqual({ [`${METRICS.enqueued.name} q`]: 2 });
    });

    it("at most metricsMaxQueues queue labels: later queues are counted as other; a queue with a label keeps it", async () => {
      const a = await proc({ metricsMaxQueues: 2 });
      for (const q of ["q1", "q2", "q3", "q4"]) await a.conveyor.enqueue({ queue: q, name: "x" });
      await store.sequenceEvents(100);
      await a.folder.fold();
      await a.conveyor.enqueue({ queue: "q1", name: "x" });
      await a.conveyor.enqueue({ queue: "q5", name: "x" });
      await store.sequenceEvents(100);
      await a.folder.fold();
      expect(await counters()).toEqual({
        [`${METRICS.enqueued.name} q1`]: 2,
        [`${METRICS.enqueued.name} q2`]: 1,
        [`${METRICS.enqueued.name} ${OTHER_QUEUE}`]: 3,
      });
    });

    it("folds batch finishes from the log: by outcome, with their duration; the gauge reads batches by state", async () => {
      const a = await proc();
      const done = await a.conveyor.createBatch({ name: "ok", jobs: [{ queue: "bq", name: "x" }] });
      clock.advance(90_000);
      const lease = (await a.broker.claim(["bq"], "w"))!;
      await a.broker.complete(lease.job.id, lease.token, null);
      const off = await a.conveyor.createBatch({ name: "off", jobs: [{ queue: "bq", name: "x" }] });
      await a.conveyor.cancelBatch(off.batch.id);
      await a.conveyor.createBatch({ name: "open" });
      await store.sequenceEvents(100);
      await a.folder.fold();
      expect(await counters()).toMatchObject({
        [`${METRICS.batches.name} outcome="completed"`]: 1,
        [`${METRICS.batches.name} outcome="cancelled"`]: 1,
      });
      const text = await a.metrics.render();
      expect(text).toContain("conveyor_batch_duration_seconds_count 2");
      expect(text).toContain("conveyor_batch_duration_seconds_sum 90");
      expect(text).toContain('conveyor_batches{state="open"} 1');
      expect(text).toContain('conveyor_batches{state="completed"} 1');
      expect(text).toContain('conveyor_batches{state="cancelled"} 1');
      expect(text).not.toContain(done.batch.id);
    });

    describe("bulk actions (added by their apply step, in its transaction; docs/tags.md, \"Metrics of bulk actions\")", () => {
      /** Make every audit entry fail, in the database itself: a bulk call's last write. */
      async function failAudit(on: boolean): Promise<void> {
        if (store instanceof SqliteStore) {
          store.db.exec(on ? "CREATE TRIGGER fail_audit BEFORE INSERT ON audit_log BEGIN SELECT RAISE(ABORT, 'forced audit failure'); END" : "DROP TRIGGER fail_audit");
        } else if (store instanceof PostgresStore) {
          const x = `"${store.schema}"`;
          await store.db.exec(
            on
              ? `CREATE FUNCTION ${x}.fail_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced audit failure'; END $$;
                 CREATE TRIGGER fail_audit BEFORE INSERT ON ${x}.audit_log FOR EACH ROW EXECUTE FUNCTION ${x}.fail_audit();`
              : `DROP FUNCTION ${x}.fail_audit() CASCADE`,
          );
        }
      }

      it("calls by action and outcome, jobs changed, dependents, jobs skipped by reason, and the apply time; a failed call counts as failed", async () => {
        const a = await proc();
        const tag = "customer:42";
        for (let i = 0; i < 3; i++) await a.conveyor.enqueue({ queue: "q", name: "x", tags: [tag] });
        const parent = await a.conveyor.enqueue({ queue: "q", name: "parent", tags: ["parent"] });
        await a.conveyor.enqueue({ queue: "q", name: "kid", dependsOn: [parent.id] });
        // cancel: a batch of 2 (more left), then the last one (done); the parent, with its dependent.
        expect((await a.conveyor.bulk("cancel", { tags: [tag] }, { limit: 2 })).more).toBe(true);
        expect((await a.conveyor.bulk("cancel", { tags: [tag] })).changed).toBe(1);
        expect((await a.conveyor.bulk("cancel", { tags: ["parent"] })).dependents).toBe(1);
        // retry: a job changed between the two steps is skipped (changed).
        const view = store.forTenant(a.conveyor.tenant);
        const found = await view.bulkCandidates("retry", { tags: [tag] }, undefined, 10);
        await a.conveyor.retry(found.jobs[0]!.id);
        await view.applyBulk({ action: "retry", filter: { tags: [tag] }, candidates: found.jobs, moreMatched: false, cap: 10, now: clock.now(), audit: { actor: { kind: "library", tokenId: null, requestId: null }, action: "jobs.bulk_retry", targetId: "r", at: clock.now() } });
        // delete: a call that fails is rolled back, and counted as failed (nothing changed).
        await failAudit(true);
        await expect(a.conveyor.bulk("delete", { tags: ["parent"] })).rejects.toThrow(/forced audit failure/);
        await failAudit(false);
        expect(await a.conveyor.getJob(parent.id)).toBeDefined();

        expect(await counters()).toEqual({
          [`${METRICS.bulkCalls.name} action="cancel",outcome="more"`]: 1,
          [`${METRICS.bulkCalls.name} action="cancel",outcome="done"`]: 2,
          [`${METRICS.bulkCalls.name} action="retry",outcome="done"`]: 1,
          [`${METRICS.bulkCalls.name} action="delete",outcome="failed"`]: 1,
          [`${METRICS.bulkChanged.name} action="cancel"`]: 4,
          [`${METRICS.bulkChanged.name} action="retry"`]: 2,
          [`${METRICS.bulkDependents.name} action="cancel"`]: 1,
          [`${METRICS.bulkSkipped.name} action="retry",reason="changed"`]: 1,
        });
        const samples = await store.listMetricSamples();
        const total = (labels: string, le: string) => samples.filter((x) => x.name === METRICS.bulkApply.name && x.labels === labels && x.le === le).reduce((n, x) => n + x.value, 0);
        expect([total('action="cancel"', "count"), total('action="retry"', "count"), total('action="delete"', "count")]).toEqual([3, 1, 1]);
        expect(total('action="cancel"', "sum")).toBeGreaterThan(0);
        // Never a tag (or a queue) as a label.
        expect(JSON.stringify(samples.filter((x) => x.name.startsWith("conveyor_bulk_")))).not.toMatch(/customer|parent|queue="q"/);
        expect(samples.filter((x) => x.name.startsWith("conveyor_bulk_")).every((x) => x.queue === "")).toBe(true);

        const text = await a.metrics.render();
        expect(text).toContain('conveyor_bulk_calls_total{action="cancel",outcome="done"} 2');
        expect(text).toContain('conveyor_bulk_jobs_skipped_total{action="retry",reason="changed"} 1');
        expect(text).toContain('conveyor_bulk_apply_seconds_count{action="cancel"} 3');
      });

      it("the number of series doesn't grow with tags, filters or calls: at most one per action, outcome and skip reason", async () => {
        const a = await proc();
        for (let i = 0; i < 40; i++) {
          const tag = `campaign-${i}`;
          await a.conveyor.enqueue({ queue: `q${i % 7}`, name: "x", tags: [tag] });
          await a.conveyor.bulk(i % 2 ? "cancel" : "retry", { tags: [tag], queue: `q${i % 7}` });
        }
        const bulk = (await store.listMetricSamples()).filter((x) => x.name.startsWith("conveyor_bulk_"));
        const series = new Set(bulk.map((x) => `${x.name}{${x.labels}}`));
        // 3 actions x 4 outcomes + 3 + 3 + 3 x 5 reasons counters, and 3 histograms.
        expect(series.size).toBeLessThanOrEqual(3 * 4 + 3 + 3 + 3 * 5 + 3);
        expect([...series].sort()).toEqual([
          'conveyor_bulk_apply_seconds{action="cancel"}',
          'conveyor_bulk_apply_seconds{action="retry"}',
          'conveyor_bulk_calls_total{action="cancel",outcome="done"}',
          'conveyor_bulk_calls_total{action="retry",outcome="done"}',
          'conveyor_bulk_jobs_changed_total{action="cancel"}',
        ]);
      });
    });

    it("counts flow verdicts and jobs cancelled by a dependency", async () => {
      const a = await proc();
      const flow = await a.conveyor.enqueueFlow({
        jobs: [
          { key: "first", queue: "q", name: "x", maxAttempts: 1 },
          { key: "second", queue: "q", name: "y", dependsOn: ["first"] },
        ],
      });
      const lease = (await a.broker.claim(["q"], "w"))!;
      await a.broker.fail(lease.job.id, lease.token, "boom");
      await store.sequenceEvents(100);
      await a.folder.fold();
      expect(await counters()).toMatchObject({
        [`${METRICS.cancelledByDependency.name} q`]: 1,
        [`${METRICS.flows.name} event="flow.failed"`]: 1,
      });
      expect(flow.jobs).toHaveLength(2);
    });
  });
}
