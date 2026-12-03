import { describe, expect, it } from "vitest";
import type { Conveyor } from "../../src/core/conveyor.js";
import { EventBus } from "../../src/core/events.js";
import type { Job, QueueCounts, QueueSettings } from "../../src/core/types.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { emptyCounts } from "../../src/storage/store.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";

function fakeConveyor(queues: Record<string, Partial<QueueCounts>>) {
  const events = new EventBus();
  const store = {
    listQueues: async () => Object.keys(queues).map((name) => ({ name }) as QueueSettings),
    countJobs: async (q: string) => ({ ...emptyCounts(), ...queues[q] }),
  };
  return { conveyor: { events, store, tenant: DEFAULT_TENANT } as unknown as Conveyor, events, queues };
}

const job = (over: Partial<Job>) => ({ tenantId: DEFAULT_TENANT, queue: "q", runAt: 0, startedAt: null, finishedAt: null, terminatedBy: null, ...over }) as Job;
const line = (text: string, prefix: string) => text.split("\n").find((l) => l.startsWith(prefix));

describe("conveyorMetrics", () => {
  it("counts only its own tenant's events: another tenant's queue of the same name is not in it", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    const other = tenantId("acme");
    events.emit("job.enqueued", job({ tenantId: other }));
    events.emit("job.completed", job({ tenantId: other, startedAt: 0, finishedAt: 1000 }));
    events.emit("flow.completed", { tenantId: other, flowId: "f", event: "flow.completed", reason: null, jobId: null, at: 0, dispatchedAt: null });
    events.emit("job.enqueued", job({}));
    const text = await reg.render();
    expect(line(text, 'conveyor_jobs_enqueued_total{queue="q"}')).toBe('conveyor_jobs_enqueued_total{queue="q"} 1');
    expect(line(text, "conveyor_jobs_completed_total{")).toBeUndefined();
    expect(line(text, "conveyor_flows_finished_total{")).toBeUndefined();
  });

  it("counts lifecycle events per queue", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    events.emit("job.enqueued", job({}));
    events.emit("job.enqueued", job({ queue: "other" }));
    events.emit("job.failed", job({}), "e");
    events.emit("job.dead", job({}), "e");
    events.emit("job.reaped", job({}));
    const text = await reg.render();
    expect(line(text, 'conveyor_jobs_enqueued_total{queue="q"}')).toBe('conveyor_jobs_enqueued_total{queue="q"} 1');
    expect(line(text, 'conveyor_jobs_enqueued_total{queue="other"}')).toBe('conveyor_jobs_enqueued_total{queue="other"} 1');
    expect(line(text, "conveyor_jobs_failed_total{")).toBe('conveyor_jobs_failed_total{queue="q"} 1');
    expect(line(text, "conveyor_jobs_dead_total{")).toBe('conveyor_jobs_dead_total{queue="q"} 1');
    expect(line(text, "conveyor_jobs_reaped_total{")).toBe('conveyor_jobs_reaped_total{queue="q"} 1');
  });

  it("observes wait time (run_at to claim) and duration (claim to completion) in seconds", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    events.emit("job.claimed", job({ runAt: 1000, startedAt: 3500 }), "w");
    events.emit("job.claimed", job({ runAt: 5000, startedAt: 4000 }), "w"); // clock skew: clamp to 0
    events.emit("job.claimed", job({ startedAt: null }), "w"); // ignored
    events.emit("job.completed", job({ startedAt: 1000, finishedAt: 1250 }));
    events.emit("job.completed", job({ startedAt: null, finishedAt: 1250 }));
    const text = await reg.render();
    expect(line(text, "conveyor_job_wait_seconds_sum")).toBe('conveyor_job_wait_seconds_sum{queue="q"} 2.5');
    expect(line(text, "conveyor_job_wait_seconds_count")).toBe('conveyor_job_wait_seconds_count{queue="q"} 2');
    expect(line(text, "conveyor_job_duration_seconds_sum")).toBe('conveyor_job_duration_seconds_sum{queue="q"} 0.25');
    expect(line(text, "conveyor_job_duration_seconds_count")).toBe('conveyor_job_duration_seconds_count{queue="q"} 1');
    expect(line(text, "conveyor_jobs_completed_total{")).toBe('conveyor_jobs_completed_total{queue="q"} 2');
  });

  it("observes time spent blocked, in seconds, when a job is released", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    events.emit("job.unblocked", job({}), 2500);
    events.emit("job.unblocked", job({}), 0); // released at insert: its dependencies had finished
    events.emit("job.unblocked", job({ queue: "other" }), 7_200_000);
    const text = await reg.render();
    expect(line(text, 'conveyor_job_blocked_seconds_sum{queue="q"}')).toBe('conveyor_job_blocked_seconds_sum{queue="q"} 2.5');
    expect(line(text, 'conveyor_job_blocked_seconds_count{queue="q"}')).toBe('conveyor_job_blocked_seconds_count{queue="q"} 2');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="q",le="1"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="q",le="1"} 1');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="other",le="3600"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="other",le="3600"} 0');
    expect(line(text, 'conveyor_job_blocked_seconds_bucket{queue="other",le="14400"}')).toBe('conveyor_job_blocked_seconds_bucket{queue="other",le="14400"} 1');
  });

  it("counts jobs cancelled by a dependency, but not jobs cancelled directly", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    events.emit("job.cancelled", job({ terminatedBy: "parent" }));
    events.emit("job.cancelled", job({ terminatedBy: "parent" }));
    events.emit("job.cancelled", job({ terminatedBy: null }));
    const text = await reg.render();
    expect(line(text, "conveyor_jobs_cancelled_by_dependency_total{")).toBe('conveyor_jobs_cancelled_by_dependency_total{queue="q"} 2');
  });

  it("counts flow verdicts by event", async () => {
    const { conveyor, events } = fakeConveyor({});
    const reg = conveyorMetrics(conveyor);
    const outcome = { tenantId: DEFAULT_TENANT, flowId: "f", reason: null, jobId: null, at: 0, dispatchedAt: null };
    events.emit("flow.completed", { ...outcome, event: "flow.completed" });
    events.emit("flow.failed", { ...outcome, event: "flow.failed", reason: "dead" });
    events.emit("flow.failed", { ...outcome, event: "flow.failed", reason: "cancelled" });
    const text = await reg.render();
    expect(line(text, 'conveyor_flows_finished_total{event="flow.completed"}')).toBe('conveyor_flows_finished_total{event="flow.completed"} 1');
    expect(line(text, 'conveyor_flows_finished_total{event="flow.failed"}')).toBe('conveyor_flows_finished_total{event="flow.failed"} 2');
  });

  it("reports blocked jobs per queue in conveyor_queue_jobs", async () => {
    const { conveyor } = fakeConveyor({ q: { blocked: 4 }, r: {} });
    const text = await conveyorMetrics(conveyor).render();
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="blocked"}')).toBe('conveyor_queue_jobs{queue="q",state="blocked"} 4');
    expect(line(text, 'conveyor_queue_jobs{queue="r",state="blocked"}')).toBe('conveyor_queue_jobs{queue="r",state="blocked"} 0');
  });

  it("reports queue depth by state from the store at scrape time", async () => {
    const { conveyor, queues } = fakeConveyor({ q: { waiting: 3, active: 1 } });
    const reg = conveyorMetrics(conveyor);
    let text = await reg.render();
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="waiting"}')).toBe('conveyor_queue_jobs{queue="q",state="waiting"} 3');
    expect(line(text, 'conveyor_queue_jobs{queue="q",state="dead"}')).toBe('conveyor_queue_jobs{queue="q",state="dead"} 0');
    expect(text.match(/^conveyor_queue_jobs\{/gm)).toHaveLength(7);

    delete queues.q;
    queues.r = { completed: 2 };
    text = await reg.render();
    expect(text).not.toContain('queue="q",state=');
    expect(line(text, 'conveyor_queue_jobs{queue="r",state="completed"}')).toBe('conveyor_queue_jobs{queue="r",state="completed"} 2');
  });
});
