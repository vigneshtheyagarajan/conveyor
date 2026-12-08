// Job log retention run by Maintenance (CONVEYOR_JOB_LOG_RETENTION_MS; docs/job-logs.md,
// "Retention"), on SQLite and PGlite: each active tenant's finished jobs' lines are pruned through
// its own view, in bounded batches; a suspended tenant's wait; the default (0) prunes nothing.
// The store's side (counters, usage, batches, retries) is in job-log-contract.ts.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import type { ConveyorConfig } from "../../src/core/config.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import { ManualClock } from "../../src/util/clock.js";
import { memoryLogger } from "../helpers.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { expectCountersMatchLines, tenantUsage } from "./job-log-contract.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const DAY = 24 * 60 * 60 * 1000;
const [ACME, BRAVO] = [tenantId("acme"), tenantId("bravo")];

describe.each([sqliteFileSpec, pgliteSpec()] as StoreSpec[])("job log retention in maintenance: $name", (spec) => {
  let h: StoreHarness;
  let clock: ManualClock;
  beforeAll(async () => {
    await spec.prepare?.();
  }, 120_000);
  afterAll(async () => {
    await spec.teardown?.();
  });
  beforeEach(async () => {
    h = await spec.create();
    clock = new ManualClock(T);
  });
  afterEach(async () => {
    await expectCountersMatchLines(h.store);
    await h.cleanup();
  });

  async function world(config: Partial<ConveyorConfig>) {
    const { logger, records } = memoryLogger();
    const root = new Conveyor({ store: h.store, clock, logger, config });
    await root.init();
    for (const id of [ACME, BRAVO]) await h.store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
    let n = 0;
    /** A job of `tenant` that logged `lines` lines and completed now. */
    const finished = async (tenant: TenantId, lines: number) => {
      const c = root.sibling(tenant);
      const broker = new Broker(c);
      const queue = `q${++n}`;
      const job = await c.enqueue({ queue, name: "x" });
      const lease = (await broker.claim([queue], "w"))!;
      await broker.appendLogs(job.id, lease.token, Array.from({ length: lines }, (_, i) => ({ level: "info" as const, message: `m${i}`, at: clock.now() })));
      await broker.complete(job.id, lease.token, null);
      return job.id;
    };
    const kept = async (tenant: TenantId, id: string) => (await h.store.forTenant(tenant).listJobLogs(id, { limit: 500 }))!.items.length;
    return { root, records, finished, kept };
  }

  it("prunes every active tenant's lines of jobs finished longer ago than the setting; leaves the jobs, recent ones and a suspended tenant's", async () => {
    const w = await world({ jobLogRetentionMs: DAY });
    const old = { acme: await w.finished(ACME, 3), bravo: await w.finished(BRAVO, 2), dflt: await w.finished(w.root.tenant, 1) };
    clock.advance(2 * DAY);
    const recent = await w.finished(ACME, 4);
    const suspendedOld = await w.finished(BRAVO, 0); // (no log)
    await h.store.setTenantStatus(BRAVO, "suspended", clock.now());
    const m = new Maintenance(w.root);
    expect(await m.pruneJobLogs()).toMatchObject({ jobs: 2, lines: 4, bytes: 4 * 66, more: false, skipped: false });
    expect(await w.kept(ACME, old.acme)).toBe(0);
    expect(await w.kept(w.root.tenant, old.dflt)).toBe(0);
    expect(await w.kept(ACME, recent)).toBe(4);
    await h.store.setTenantStatus(BRAVO, "active", clock.now());
    expect(await w.kept(BRAVO, old.bravo)).toBe(2);
    expect(await h.store.forTenant(BRAVO).getJob(suspendedOld)).toBeDefined();
    // Resumed: its turn comes.
    expect(await m.pruneJobLogs()).toMatchObject({ jobs: 1, lines: 2, bytes: 2 * 66, more: false });
    expect(await h.store.forTenant(ACME).getJob(old.acme)).toMatchObject({ state: "completed" });
    expect(await tenantUsage(h.store, ACME)).toBe(4 * 66);
    expect(w.records.filter((r) => r.msg === "pruned job log lines").map((r) => [r.jobs, r.lines])).toEqual([
      [2, 4],
      [1, 2],
    ]);
  });

  it("at most 10 bounded batches per tenant per run; the rest waits for the next run", async () => {
    const w = await world({ jobLogRetentionMs: DAY });
    for (let i = 0; i < 25; i++) await w.finished(ACME, 1);
    clock.advance(2 * DAY);
    const m = new Maintenance(w.root, { jobLogPruneBatch: { jobs: 2, lines: 1000 } });
    expect((await m.pruneJobLogs()).jobs).toBe(20);
    expect((await m.pruneJobLogs()).jobs).toBe(5);
    expect((await m.pruneJobLogs()).jobs).toBe(0);
  });

  it("at most jobLogPruneRunBatches batches a run, every tenant together; the next run starts with a tenant the last didn't get to", async () => {
    const w = await world({ jobLogRetentionMs: DAY });
    const jobs = { acme: [] as string[], bravo: [] as string[], dflt: [] as string[] };
    for (let i = 0; i < 30; i++) jobs.acme.push(await w.finished(ACME, 1));
    for (let i = 0; i < 3; i++) jobs.bravo.push(await w.finished(BRAVO, 1));
    for (let i = 0; i < 3; i++) jobs.dflt.push(await w.finished(w.root.tenant, 1));
    clock.advance(2 * DAY);
    const keptOf = async (tenant: TenantId, ids: string[]) => (await Promise.all(ids.map((id) => w.kept(tenant, id)))).reduce((a, b) => a + b, 0);
    // One job a batch, four batches a run: acme's backlog alone would take every run for a while.
    const m = new Maintenance(w.root, { jobLogPruneBatch: { jobs: 1, lines: 1000 }, jobLogPruneRunBatches: 4 });
    const runs = [];
    for (let i = 0; i < 3; i++) runs.push(await m.pruneJobLogs());
    for (const r of runs) expect(r.batches).toBeLessThanOrEqual(4);
    expect(runs.map((r) => r.more)).toEqual([true, true, true]);
    // acme (first by id) had the first run; bravo and the default tenant theirs, before acme was done.
    expect(await keptOf(BRAVO, jobs.bravo)).toBe(0);
    expect(await keptOf(w.root.tenant, jobs.dflt)).toBe(0);
    expect(await keptOf(ACME, jobs.acme)).toBe(26);
    // acme's turn again, and so on until everything is pruned.
    let more = true;
    for (let i = 0; i < 20 && more; i++) more = (await m.pruneJobLogs()).more;
    expect(more).toBe(false);
    expect(await keptOf(ACME, jobs.acme)).toBe(0);
  });

  it("a run that comes due while one is under way is skipped (the caller gets that run's result), not run alongside it", async () => {
    const w = await world({ jobLogRetentionMs: DAY });
    for (let i = 0; i < 3; i++) await w.finished(ACME, 2);
    clock.advance(2 * DAY);
    const m = new Maintenance(w.root);
    const [first, second] = await Promise.all([m.pruneJobLogs(), m.pruneJobLogs()]);
    expect(first).toMatchObject({ jobs: 3, lines: 6, skipped: false });
    expect(second).toMatchObject({ jobs: 3, lines: 6, skipped: true });
    expect(w.records.filter((r) => r.msg === "pruned job log lines")).toHaveLength(1);
    // Once it is over, the next run runs.
    expect(await m.pruneJobLogs()).toMatchObject({ jobs: 0, skipped: false });
  });

  it("refuses a run budget that isn't a positive whole number", async () => {
    const { root } = await world({});
    for (const bad of [0, -1, 1.5, Number.NaN]) expect(() => new Maintenance(root, { jobLogPruneRunBatches: bad })).toThrow(`jobLogPruneRunBatches must be a positive integer, got ${bad}`);
  });

  it.each([
    ["never by default (0: lines live as long as their job)", 0],
    ["on the janitor's interval when the setting is on", DAY],
  ])("start() prunes %s", async (_what, retention) => {
    // Jobs are kept (retentionMs 0): only their lines may go.
    const w = await world({ jobLogRetentionMs: retention, retentionMs: 0 });
    const id = await w.finished(w.root.tenant, 2);
    clock.advance(10 * DAY);
    const m = new Maintenance(w.root, { janitorIntervalMs: 20, reaperIntervalMs: 10_000, promoteIntervalMs: 10_000, reconcileIntervalMs: 10_000, eventLogIntervalMs: 10_000 });
    m.start();
    try {
      if (retention > 0) await vi.waitFor(async () => expect(await w.kept(w.root.tenant, id)).toBe(0), { timeout: 5000 });
      else {
        await new Promise((r) => setTimeout(r, 200));
        expect(await w.kept(w.root.tenant, id)).toBe(2);
      }
    } finally {
      await m.stop();
    }
  });
});
