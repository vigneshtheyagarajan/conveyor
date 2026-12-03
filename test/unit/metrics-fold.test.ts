// src/metrics/fold.ts: how events become stored increments, how the queue label is capped, and how
// the stored samples render. The stores' side (increments in the cursor's transaction, the cap
// read in it) is checked by test/integration/metrics-fold.test.ts.
import { describe, expect, it } from "vitest";
import { METRICS, OTHER_QUEUE, capQueues, mergeSamples, observe, renderSamples, type MetricSample } from "../../src/metrics/fold.js";

const c = (queue: string, value = 1): MetricSample => ({ name: METRICS.enqueued.name, queue, labels: "", le: "", value });

describe("observe", () => {
  it("puts a value in the smallest bucket it fits under (bounds inclusive), +Inf above the last", () => {
    expect(observe(METRICS.wait, "q", 0.005)[0]!.le).toBe("0.005");
    expect(observe(METRICS.wait, "q", 0.0051)[0]!.le).toBe("0.01");
    expect(observe(METRICS.wait, "q", 3600)[0]!.le).toBe("3600");
    expect(observe(METRICS.wait, "q", 3601)[0]!.le).toBe("+Inf");
  });

  it("adds the value to _sum and 1 to _count; a negative value (clock skew) counts as 0", () => {
    expect(observe(METRICS.duration, "q", 1.5).slice(1)).toEqual([
      { name: METRICS.duration.name, queue: "q", labels: "", le: "sum", value: 1.5 },
      { name: METRICS.duration.name, queue: "q", labels: "", le: "count", value: 1 },
    ]);
    expect(observe(METRICS.duration, "q", -2).map((s) => [s.le, s.value])).toEqual([["0.005", 1], ["sum", 0], ["count", 1]]);
  });
});

describe("capQueues", () => {
  it("keeps the known queues and new ones up to the cap; the rest count as other", () => {
    const out = capQueues([c("a"), c("b"), c("c"), c("d"), c("c")], ["a"], 2);
    expect(out).toEqual([c("a"), c("b"), c(OTHER_QUEUE, 3)]);
  });

  it("doesn't count metrics without a queue, or other itself, against the cap", () => {
    const flow: MetricSample = { name: METRICS.flows.name, queue: "", labels: 'event="flow.completed"', le: "", value: 1 };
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
    const rows = mergeSamples([...observe(METRICS.webhookLatency, "q", 0.2), ...observe(METRICS.webhookLatency, "q", 0.2), ...observe(METRICS.webhookLatency, "q", 4000)]);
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
    const obs = [0.003, 0.7, 12, 0.7, 900, 5000].map((v, i) => observe(METRICS.wait, i % 2 ? "a" : "b", v));
    const all = mergeSamples(obs.flat());
    const split = mergeSamples([...mergeSamples(obs.slice(0, 2).flat()), ...mergeSamples(obs.slice(2).flat())]);
    expect(renderSamples(split)).toEqual(renderSamples(all));
  });

  it("escapes queue names and sorts labels like the registry", () => {
    const lines = renderSamples([{ name: METRICS.flows.name, queue: 'we"ird\\', labels: 'event="flow.failed"', le: "", value: 2 }]);
    expect(lines).toContain('conveyor_flows_finished_total{event="flow.failed",queue="we\\"ird\\\\"} 2');
  });
});
