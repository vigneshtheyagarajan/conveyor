// Retention's parts that aren't a store's behaviour: the janitor's timer, a replay's pacing, and
// Conveyor driving the archive end to end. In-process SQLite, with fake timers and a manual clock.
// The behaviour itself, on every backend, is the retention contract (retention-contract.ts).
import { afterEach, describe, expect, it, vi } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Job, ReplayResult } from "../../src/core/types.js";
import type { TenantStore } from "../../src/storage/store.js";
import { manualClock, setup } from "../helpers.js";
import { makeJob, T } from "./store-contract.js";

const SEC = 1000;
/** A dead job of `queue`, dead since `ago` ms before T, with a line of history. */
async function dead(store: TenantStore, queue: string, ago: number, over: Partial<Job> = {}): Promise<Job> {
  const job = makeJob({ queue, state: "dead", attempts: 3, maxAttempts: 3, lastError: "boom", finishedAt: T - ago, ...over });
  await store.insertJob(job);
  await store.appendJobEvent(job.id, "failed", { error: job.lastError }, T - ago);
  return job;
}
const replayedOf = (r: ReplayResult) => (r.dryRun ? [] : r.replayed);

describe("the janitor", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("applies a queue's limits on its timer, and the global retention to the other queues", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const clock = manualClock();
    const { conveyor, broker, store } = await setup({ clock, config: { retentionMs: 30 * 24 * 3600 * SEC } });
    await conveyor.updateQueueRetention("short", { completedMaxAgeMs: 60 * SEC });
    expect(await conveyor.queueRetention("short")).toMatchObject({ completedMaxAgeMs: 60 * SEC, deadMaxAgeMs: null });
    const finish = async (queue: string) => {
      const job = await conveyor.enqueue({ queue, name: "x" });
      const lease = (await broker.claim([queue], "w"))!;
      await broker.complete(job.id, lease.token);
      return job.id;
    };
    const short = await finish("short");
    const other = await finish("other");
    const pass = vi.spyOn(store, "deleteExpiredJobs");
    const m = new Maintenance(conveyor, { reaperIntervalMs: 3_600_000, promoteIntervalMs: 3_600_000, reconcileIntervalMs: 3_600_000, eventLogIntervalMs: 3_600_000 });
    m.start();
    try {
      clock.advance(60 * SEC + 1);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(pass).toHaveBeenCalledTimes(1);
      await pass.mock.results[0]!.value;
      await expect(conveyor.getJob(short)).rejects.toThrow("not found");
      expect((await conveyor.getJob(other)).state).toBe("completed"); // the global 30 days
    } finally {
      await m.stop();
    }
  });
});

describe("pacing", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("replays at most ratePerSecond jobs a second, in batches with a pause between", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout"] });
    const { conveyor, store } = await setup();
    const view = store.forTenant(DEFAULT_TENANT);
    for (let i = 0; i < 5; i++) await dead(view, "q", (10 - i) * SEC);
    const waiting = async () => (await view.countJobs("q")).waiting;
    let done: ReplayResult | undefined;
    const call = conveyor.replayDeadJobs("q", { ratePerSecond: 2 }).then((r) => (done = r));
    await vi.advanceTimersByTimeAsync(0);
    expect(await waiting()).toBe(2);
    await vi.advanceTimersByTimeAsync(999);
    expect(await waiting()).toBe(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(await waiting()).toBe(4);
    expect(done).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1000);
    await call;
    expect(await waiting()).toBe(5);
    expect(done).toMatchObject({ cursor: null });
    expect(replayedOf(done!)).toHaveLength(5);
  });
});

describe("the janitor and Conveyor", () => {
  it("archive on a queue's timer pass, then list and restore through Conveyor, audited", async () => {
    const clock = manualClock();
    const { conveyor, broker, store } = await setup({ clock, config: { retentionMs: 30 * 24 * 3600 * SEC } });
    await conveyor.updateQueueRetention("reports", { completedMaxAgeMs: 60 * SEC, archive: true });
    const job = await conveyor.enqueue({ queue: "reports", name: "x", payload: { n: 1 } });
    const lease = (await broker.claim(["reports"], "w"))!;
    await broker.complete(job.id, lease.token, { rows: 3 });
    const finished = await conveyor.getJob(job.id);
    clock.advance(60 * SEC + 1);
    expect(await new Maintenance(conveyor).cleanup()).toBe(1);
    const page = await conveyor.listArchivedJobs("reports");
    expect(page.items).toEqual([{ job: finished, dependencies: [], archivedAt: clock.now(), reason: "age" }]);
    const restored = { ...finished, finishedAt: clock.now(), updatedAt: clock.now() };
    expect(await conveyor.restoreArchivedJob(job.id)).toEqual(restored);
    expect(await conveyor.getJob(job.id)).toEqual(restored);
    expect((await store.listAudit({ action: "job.restore" })).items.map((e) => [e.action, e.targetId, e.actor.kind])).toEqual([["job.restore", job.id, "library"]]);
  });
});

describe("the janitor's configuration", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("runs a pass every CONVEYOR_RETENTION_INTERVAL_MS, of at most CONVEYOR_RETENTION_BATCH jobs", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const clock = manualClock();
    const { conveyor, store } = await setup({ clock, config: { retentionMs: SEC, retentionBatchSize: 2, retentionIntervalMs: 5 * SEC } });
    const view = store.forTenant(DEFAULT_TENANT);
    for (let i = 0; i < 5; i++) await view.insertJob(makeJob({ queue: "q", state: "completed", finishedAt: clock.now() - 10 * SEC - i }));
    const pass = vi.spyOn(store, "deleteExpiredJobs");
    const m = new Maintenance(conveyor, { reaperIntervalMs: 3_600_000, promoteIntervalMs: 3_600_000, reconcileIntervalMs: 3_600_000, eventLogIntervalMs: 3_600_000 });
    m.start();
    try {
      await vi.advanceTimersByTimeAsync(5 * SEC - 1);
      expect(pass).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(pass).toHaveBeenCalledTimes(1);
      expect(pass.mock.calls[0]![2]).toBe(2);
      expect(await pass.mock.results[0]!.value).toEqual({ deleted: 2, archived: 0 });
    } finally {
      await m.stop();
    }
  });
});

describe("a replay call's batches", () => {
  it("a call of several batches writes an entry per batch (100 each), linked by the call's id; a call that finds nothing, one", async () => {
    const { conveyor, store } = await setup();
    const view = store.forTenant(DEFAULT_TENANT);
    for (let i = 0; i < 150; i++) await dead(view, "q", 1000 * SEC - i);
    expect(replayedOf(await conveyor.replayDeadJobs("q"))).toHaveLength(150);
    const replays = (await store.listAudit({ tenantId: DEFAULT_TENANT, action: "job.replay", limit: 10 })).items
      .reverse()
      .map((e) => e.details as { call: string; batch: number; replayed: number });
    expect(replays.map((d) => [d.batch, d.replayed])).toEqual([
      [1, 100],
      [2, 50],
    ]);
    expect(new Set(replays.map((d) => d.call)).size).toBe(1);
    await conveyor.replayDeadJobs("empty");
    expect((await store.listAudit({ tenantId: DEFAULT_TENANT, action: "job.replay", limit: 10 })).items.filter((e) => e.targetId === "empty")).toHaveLength(1);
  });
});
