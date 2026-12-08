// src/metrics/fold.ts: how events become stored increments, how the queue label is capped, and how
// the stored samples render. The stores' side (increments in the cursor's transaction, the cap
// read in it) is checked by test/integration/metrics-fold.test.ts.
import { describe, expect, it } from "vitest";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { BulkAction, BulkSkips } from "../../src/core/types.js";
import { BULK_ACTIONS, BULK_SKIP_REASONS } from "../../src/core/types.js";
import type { StoredEvent } from "../../src/storage/store.js";
import { BULK_OUTCOMES, METRICS, OTHER_QUEUE, bulkSamples, capQueues, foldEvent, mergeSamples, observe, renderSamples, type MetricSample } from "../../src/metrics/fold.js";

const c = (queue: string, value = 1): MetricSample => ({ tenantId: DEFAULT_TENANT, name: METRICS.enqueued.name, queue, labels: "", le: "", value });

describe("observe", () => {
  it("puts a value in the smallest bucket it fits under (bounds inclusive), +Inf above the last", () => {
    expect(observe(METRICS.wait, DEFAULT_TENANT, "q", 0.005)[0]!.le).toBe("0.005");
    expect(observe(METRICS.wait, DEFAULT_TENANT, "q", 0.0051)[0]!.le).toBe("0.01");
    expect(observe(METRICS.wait, DEFAULT_TENANT, "q", 3600)[0]!.le).toBe("3600");
    expect(observe(METRICS.wait, DEFAULT_TENANT, "q", 3601)[0]!.le).toBe("+Inf");
  });

  it("adds the value to _sum and 1 to _count; a negative value (clock skew) counts as 0", () => {
    expect(observe(METRICS.duration, DEFAULT_TENANT, "q", 1.5).slice(1)).toEqual([
      { tenantId: DEFAULT_TENANT, name: METRICS.duration.name, queue: "q", labels: "", le: "sum", value: 1.5 },
      { tenantId: DEFAULT_TENANT, name: METRICS.duration.name, queue: "q", labels: "", le: "count", value: 1 },
    ]);
    expect(observe(METRICS.duration, DEFAULT_TENANT, "q", -2).map((s) => [s.le, s.value])).toEqual([["0.005", 1], ["sum", 0], ["count", 1]]);
  });
});

describe("bulkSamples (a bulk action call's apply step)", () => {
  const skips = (over: Partial<BulkSkips> = {}): BulkSkips => ({ changed: 0, unique_key: 0, dependency: 0, deadline: 0, dependents: 0, rate_window: 0, ...over });
  const res = (over: Partial<Parameters<typeof bulkSamples>[2] & object> = {}) => ({ changed: 0, dependents: 0, skipped: skips(), stoppedBy: null, more: false, ...over });
  const outcome = (r: Parameters<typeof bulkSamples>[2]) => bulkSamples(DEFAULT_TENANT, "retry", r, 0.1).find((x) => x.name === METRICS.bulkCalls.name)!.labels;

  it("the outcome: done, more (the batch was full, or more matched), quota, failed (no result)", () => {
    expect(outcome(res())).toBe('action="retry",outcome="done"');
    expect(outcome(res({ more: true, stoppedBy: "cap" }))).toBe('action="retry",outcome="more"');
    expect(outcome(res({ more: true }))).toBe('action="retry",outcome="more"');
    expect(outcome(res({ more: true, stoppedBy: "quota" }))).toBe('action="retry",outcome="quota"');
    expect(outcome(undefined)).toBe('action="retry",outcome="failed"');
  });

  it("counts changed, dependents and skipped (by reason) by their number; zeros add nothing; the time in the action's histogram", () => {
    const samples = bulkSamples(DEFAULT_TENANT, "cancel", res({ changed: 5, dependents: 2, skipped: skips({ changed: 3, rate_window: 1 }) }), 0.3);
    expect(samples.filter((x) => x.le === "").map((x) => [x.name, x.labels, x.value])).toEqual([
      [METRICS.bulkCalls.name, 'action="cancel",outcome="done"', 1],
      [METRICS.bulkChanged.name, 'action="cancel"', 5],
      [METRICS.bulkDependents.name, 'action="cancel"', 2],
      [METRICS.bulkSkipped.name, 'action="cancel",reason="changed"', 3],
      [METRICS.bulkSkipped.name, 'action="cancel",reason="rate_window"', 1],
    ]);
    expect(samples.filter((x) => x.le !== "").map((x) => [x.name, x.labels, x.le, x.value])).toEqual([
      [METRICS.bulkApply.name, 'action="cancel"', "0.5", 1],
      [METRICS.bulkApply.name, 'action="cancel"', "sum", 0.3],
      [METRICS.bulkApply.name, 'action="cancel"', "count", 1],
    ]);
    expect(samples.every((x) => x.queue === "" && x.tenantId === DEFAULT_TENANT)).toBe(true);
  });

  it("label values only from fixed lists: at most 3 x 4 + 3 + 3 + 3 x 5 counter series and 3 histograms per tenant", () => {
    const series = new Set<string>();
    for (const action of BULK_ACTIONS) {
      for (const r of [undefined, res({ more: true, stoppedBy: "quota" }), res({ more: true }), res({ changed: 1, dependents: 1, skipped: skips(Object.fromEntries(BULK_SKIP_REASONS.map((k) => [k, 1]))) })]) {
        for (const x of bulkSamples(DEFAULT_TENANT, action, r, 1)) series.add(`${x.name}{${x.labels}}`);
      }
    }
    expect(series.size).toBe(BULK_ACTIONS.length * BULK_OUTCOMES.length + 3 + 3 + 3 * BULK_SKIP_REASONS.length + 3);
    expect(() => bulkSamples(DEFAULT_TENANT, "purge" as BulkAction, res(), 1)).toThrow(/not a bulk action/);
  });

  it("renders with its labels", () => {
    const text = renderSamples(bulkSamples(DEFAULT_TENANT, "delete", res({ changed: 2 }), 0.02)).join("\n");
    expect(text).toContain('conveyor_bulk_calls_total{action="delete",outcome="done"} 1');
    expect(text).toContain('conveyor_bulk_jobs_changed_total{action="delete"} 2');
    expect(text).toContain('conveyor_bulk_apply_seconds_bucket{action="delete",le="0.025"} 1');
    expect(text).toContain('conveyor_bulk_apply_seconds_count{action="delete"} 1');
  });
});

describe("tenants", () => {
  const acme = tenantId("acme");

  it("samples of different tenants are never added together", () => {
    const merged = mergeSamples([c("q"), { ...c("q"), tenantId: acme }, c("q")]);
    expect(merged).toEqual([c("q", 2), { ...c("q"), tenantId: acme }]);
  });

  it("every sample carries its tenant", () => {
    expect(observe(METRICS.wait, acme, "q", 1).map((x) => x.tenantId)).toEqual([acme, acme, acme]);
  });
});

describe("capQueues", () => {
  it("keeps the known queues and new ones up to the cap; the rest count as other", () => {
    const out = capQueues([c("a"), c("b"), c("c"), c("d"), c("c")], ["a"], 2);
    expect(out).toEqual([c("a"), c("b"), c(OTHER_QUEUE, 3)]);
  });

  it("doesn't count metrics without a queue, or other itself, against the cap", () => {
    const flow: MetricSample = { tenantId: DEFAULT_TENANT, name: METRICS.flows.name, queue: "", labels: 'event="flow.completed"', le: "", value: 1 };
    expect(capQueues([flow, c("a")], ["", OTHER_QUEUE], 1)).toEqual([flow, c("a")]);
  });

  it("a queue that already has its label keeps it even when the table is over the cap", () => {
    expect(capQueues([c("z")], ["x", "y", "z"], 1)).toEqual([c("z")]);
  });
});

describe("renderSamples", () => {
  it("declares every folded metric even with no samples", () => {
    const text = renderSamples([]).join("\n");
    for (const m of Object.values(METRICS)) {
      expect(text).toContain(`# TYPE ${m.name} ${m.type}`);
    }
    expect(text.split("\n").filter((l) => !l.startsWith("#"))).toEqual([]);
  });

  it("renders cumulative buckets, +Inf equal to _count, then _sum and _count", () => {
    const rows = mergeSamples([...observe(METRICS.webhookLatency, DEFAULT_TENANT, "q", 0.2), ...observe(METRICS.webhookLatency, DEFAULT_TENANT, "q", 0.2), ...observe(METRICS.webhookLatency, DEFAULT_TENANT, "q", 4000)]);
    const lines = renderSamples(rows).filter((l) => l.startsWith(METRICS.webhookLatency.name));
    expect(lines).toContain('conveyor_webhook_delivery_seconds_bucket{queue="q",le="0.1"} 0');
    expect(lines).toContain('conveyor_webhook_delivery_seconds_bucket{queue="q",le="0.25"} 2');
    expect(lines).toContain('conveyor_webhook_delivery_seconds_bucket{queue="q",le="1800"} 2');
    expect(lines).toContain('conveyor_webhook_delivery_seconds_bucket{queue="q",le="+Inf"} 3');
    expect(lines).toContain('conveyor_webhook_delivery_seconds_sum{queue="q"} 4000.4');
    expect(lines).toContain('conveyor_webhook_delivery_seconds_count{queue="q"} 3');
    expect(lines.filter((l) => l.includes("_bucket"))).toHaveLength(METRICS.webhookLatency.buckets.length + 1);
  });

  // What makes them aggregate: increments folded by different processes, in any grouping, add up
  // to the same samples as one process folding everything.
  it("increments merged in any grouping render the same", () => {
    const obs = [0.003, 0.7, 12, 0.7, 900, 5000].map((v, i) => observe(METRICS.wait, DEFAULT_TENANT, i % 2 ? "a" : "b", v));
    const all = mergeSamples(obs.flat());
    const split = mergeSamples([...mergeSamples(obs.slice(0, 2).flat()), ...mergeSamples(obs.slice(2).flat())]);
    expect(renderSamples(split)).toEqual(renderSamples(all));
  });

  it("escapes queue names and sorts labels like the registry", () => {
    const lines = renderSamples([{ tenantId: DEFAULT_TENANT, name: METRICS.flows.name, queue: 'we"ird\\', labels: 'event="flow.failed"', le: "", value: 2 }]);
    expect(lines).toContain('conveyor_flows_finished_total{event="flow.failed",queue="we\\"ird\\\\"} 2');
  });
});

describe("foldEvent of a batch finish", () => {
  const finish = (data: Record<string, unknown>): StoredEvent => ({
    tenantId: DEFAULT_TENANT, id: 1, position: 1, uid: "u", type: "batch.completed", jobId: null, queue: null, flowId: null, orderKey: "batch:b", data: data as never, traceparent: null, at: 5000,
  });

  it("counts it by outcome and observes its duration from createdAt", () => {
    const samples = foldEvent(finish({ batchId: "b", outcome: "completed", createdAt: 2000, at: 5000 }));
    expect(samples.filter((x) => x.name === METRICS.batches.name)).toEqual([{ tenantId: DEFAULT_TENANT, name: METRICS.batches.name, queue: "", labels: 'outcome="completed"', le: "", value: 1 }]);
    expect(samples.find((x) => x.name === METRICS.batchDuration.name && x.le === "sum")!.value).toBe(3);
  });

  it("a stored finish with an outcome it doesn't know is counted as other (labels stay bounded), and one without createdAt observes no duration", () => {
    const samples = foldEvent(finish({ batchId: "b", outcome: "exploded", at: 5000 }));
    expect(samples).toEqual([{ tenantId: DEFAULT_TENANT, name: METRICS.batches.name, queue: "", labels: 'outcome="other"', le: "", value: 1 }]);
  });
});
