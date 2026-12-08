import { spawn } from "node:child_process";
import { DatabaseSync } from "node:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { Job } from "../../src/core/types.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { tempDir } from "../helpers.js";
import { sqliteFileSpec } from "../store-specs.js";
import { describeStoreContract, makeJob, makeSchedule, T } from "./store-contract.js";
import { describeTenantContract } from "./tenant-contract.js";
import { describeFairnessContract } from "./fairness-contract.js";
import { describeRetentionContract } from "./retention-contract.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

describeStoreContract(sqliteFileSpec);
describeTenantContract(sqliteFileSpec);
describeFairnessContract(sqliteFileSpec);
describeRetentionContract(sqliteFileSpec);

describe("SqliteStore on a file", () => {
  let tmp: ReturnType<typeof tempDir>;
  const open: SqliteStore[] = [];
  const openStore = (file = tmp.file(), options = {}) => {
    const s = new SqliteStore(file, options);
    open.push(s);
    return s;
  };
  const pragma = (s: SqliteStore, name: string) => Object.values(s.db.prepare(`PRAGMA ${name}`).get() as object)[0];

  beforeEach(() => {
    tmp = tempDir();
  });

  afterEach(async () => {
    for (const s of open.splice(0)) if (s.db.isOpen) await s.close();
    tmp.cleanup();
  });

  it("uses WAL, foreign keys and a busy timeout", async () => {
    const s = openStore();
    expect(pragma(s, "journal_mode")).toBe("wal");
    expect(pragma(s, "foreign_keys")).toBe(1);
    expect(pragma(s, "busy_timeout")).toBe(5000);
    expect(pragma(openStore(tmp.file("other.db"), { busyTimeoutMs: 250 }), "busy_timeout")).toBe(250);
  });

  // Opening never waits longer than the busy timeout for the switch to WAL. (With several
  // processes opening a new file together, SQLite can report SQLITE_BUSY at once, and the
  // constructor retries; that case needs real processes: see cross-process.test.ts.) Here the
  // lock is never released.
  it("gives up switching a new file to WAL after the busy timeout", () => {
    const file = tmp.file("locked.db");
    const holder = new DatabaseSync(file);
    holder.exec("CREATE TABLE t (x); BEGIN EXCLUSIVE; INSERT INTO t VALUES (1)");
    const started = Date.now();
    expect(() => openStore(file, { busyTimeoutMs: 150 })).toThrow(/database is locked/);
    expect(Date.now() - started).toBeGreaterThanOrEqual(140);
    holder.exec("ROLLBACK");
    holder.close();
  });

  it("keeps data across close and reopen", async () => {
    const a = openStore();
    await a.migrate();
    const job = makeJob({ payload: { kept: true } });
    await a.forTenant(DEFAULT_TENANT).insertJob(job);
    await a.close();
    const b = openStore();
    await b.migrate();
    expect(await b.forTenant(DEFAULT_TENANT).getJob(job.id)).toEqual(job);
  });

  it("lets two connections to the same file see each other's writes", async () => {
    const a = openStore();
    const b = openStore();
    await a.migrate();
    await b.migrate();
    const job = makeJob({ state: "active", leaseToken: "tok" });
    await a.forTenant(DEFAULT_TENANT).insertJob(job);
    expect(await b.forTenant(DEFAULT_TENANT).getJob(job.id)).toEqual(job);
    await b.forTenant(DEFAULT_TENANT).completeJob(job.id, "tok", { by: "b" }, T);
    expect((await a.forTenant(DEFAULT_TENANT).getJob(job.id))?.state).toBe("completed");
  });

  it("fails every call after close", async () => {
    const s = openStore();
    await s.migrate();
    await s.close();
    await expect(s.forTenant(DEFAULT_TENANT).getJob("x")).rejects.toThrow();
    await expect(s.forTenant(DEFAULT_TENANT).insertJob(makeJob())).rejects.toThrow();
  });

  it("reads rows with unparseable JSON using safe fallbacks", async () => {
    const s = openStore();
    await s.migrate();
    const job = makeJob();
    await s.forTenant(DEFAULT_TENANT).insertJob(job);
    s.db.prepare("UPDATE jobs SET payload = '{oops', result = 'nope', backoff = '[' WHERE id = ?").run(job.id);
    expect(await s.forTenant(DEFAULT_TENANT).getJob(job.id)).toMatchObject({ payload: null, result: null, backoff: null });
  });

  it("uses an in-memory database without WAL by default", async () => {
    const s = new SqliteStore();
    open.push(s);
    expect(pragma(s, "journal_mode")).toBe("memory");
    await s.migrate();
    await s.forTenant(DEFAULT_TENANT).insertJob(makeJob());
    expect((await s.forTenant(DEFAULT_TENANT).listJobs({})).items).toHaveLength(1);
  });
});

// claimNext first looks for a candidate without a lock, then decides again inside BEGIN
// IMMEDIATE. These tests make another process claim a job after that first look and before
// claimNext gets the write lock: it must go by what it sees inside the transaction.
describe("claimNext against a claim committed by another process while it waited", () => {
  let tmp: ReturnType<typeof tempDir>;
  let store: SqliteStore;

  beforeEach(async () => {
    tmp = tempDir();
    store = new SqliteStore(tmp.file());
    await store.migrate();
  });

  afterEach(async () => {
    await store.close();
    tmp.cleanup();
  });

  /**
   * In another process: take the write lock, activate `jobId`, hold the lock for `holdMs`, then
   * commit. Resolves once the lock is held, with a promise for the child's exit.
   */
  async function claimElsewhere(jobId: string, holdMs: number) {
    const script = `
      const { DatabaseSync } = require("node:sqlite");
      const db = new DatabaseSync(process.argv[1]);
      db.exec("BEGIN IMMEDIATE");
      db.prepare("UPDATE jobs SET state = 'active', lease_token = 'other', worker_id = 'other' WHERE id = ?").run(process.argv[2]);
      process.stdout.write("locked\\n");
      setTimeout(() => { db.exec("COMMIT"); db.close(); }, Number(process.argv[3]));
    `;
    const child = spawn(process.execPath, ["-e", script, tmp.file(), jobId, String(holdMs)], { stdio: ["ignore", "pipe", "pipe"] });
    let stderr = "";
    child.stderr!.on("data", (c) => (stderr += c));
    const exited = new Promise<number | null>((resolve) => child.on("exit", resolve));
    await new Promise<void>((resolve, reject) => {
      child.stdout!.on("data", (c) => String(c).includes("locked") && resolve());
      child.on("exit", (code) => reject(new Error(`child exited (${code}) before taking the lock: ${stderr}`)));
    });
    return { exited };
  }

  const claim = async () => (await store.forTenant(DEFAULT_TENANT).claimNext({ queues: ["q"], workerId: "me", leaseToken: "mine", leaseExpiresAt: T + 1000, now: T }))?.job;

  it("takes the next job when its first choice was claimed", async () => {
    const first = makeJob({ priority: 10 });
    const second = makeJob();
    await store.forTenant(DEFAULT_TENANT).insertJob(first);
    await store.forTenant(DEFAULT_TENANT).insertJob(second);
    const other = await claimElsewhere(first.id, 300);
    // Blocks this thread until the other process commits (well inside the 5s busy timeout).
    expect((await claim())?.id).toBe(second.id);
    expect(await other.exited).toBe(0);
    expect(await store.forTenant(DEFAULT_TENANT).getJob(first.id)).toMatchObject({ state: "active", leaseToken: "other" });
  });

  it("respects a concurrency limit that the other claim used up", async () => {
    await store.forTenant(DEFAULT_TENANT).updateQueue("q", { concurrency: 1 }, T);
    // The other process takes a job claimNext would not pick, so claimNext's first choice is
    // still waiting: only the limit, checked inside the transaction, can stop it.
    const first = makeJob({ priority: 10 });
    const second = makeJob();
    await store.forTenant(DEFAULT_TENANT).insertJob(first);
    await store.forTenant(DEFAULT_TENANT).insertJob(second);
    const other = await claimElsewhere(second.id, 300);
    expect(await claim()).toBeUndefined();
    expect(await other.exited).toBe(0);
    expect(await store.forTenant(DEFAULT_TENANT).countActive("q")).toBe(1);
    expect((await store.forTenant(DEFAULT_TENANT).getJob(first.id))?.state).toBe("waiting");
    });
  });

// The reconcile sweep is a safety net: every transition already settles dependents in its own
// transaction, so the only way to leave work for it is to change a job behind the store's back.
// These tests do that with raw SQL.
describe("SqliteStore.reconcileBlocked", () => {
  let s: SqliteStore;

  beforeEach(async () => {
    s = new SqliteStore();
    await s.migrate();
  });

  afterEach(async () => {
    await s.close();
  });

  const setState = (id: string, state: string) => s.db.prepare("UPDATE jobs SET state = ? WHERE id = ?").run(state, id);

  async function child(parents: string[], policy: "fail" | "continue" = "fail") {
    const job = makeJob({ state: "blocked", runAt: T - 100 });
    await s.forTenant(DEFAULT_TENANT).insertJobs([job], [], parents.map((parentId) => ({ childId: job.id, parentId, onFailure: policy })));
    return job.id;
  }

  it("releases blocked jobs whose dependencies all settled, and cancels the ones a fail dependency ended, with their dependents", async () => {
    const [done, failed, open] = [makeJob(), makeJob(), makeJob()];
    for (const j of [done, failed, open]) await s.forTenant(DEFAULT_TENANT).insertJob(j);
    const release = await child([done.id]);
    const cancel = await child([failed.id]);
    const cancelsToo = await child([cancel]);
    const keep = await child([done.id, open.id]);
    setState(done.id, "completed");
    setState(failed.id, "dead");

    const changed = (await s.reconcileBlocked(T + 5, 100)).jobs;
    expect(changed.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([
      [release, "waiting", null],
      [cancel, "cancelled", failed.id],
      [cancelsToo, "cancelled", cancel],
    ]);
    expect((await s.forTenant(DEFAULT_TENANT).getJob(keep))!.state).toBe("blocked");
    expect((await s.forTenant(DEFAULT_TENANT).getJob(release))!.runAt).toBe(T + 5);
    expect(await s.reconcileBlocked(T + 6, 100)).toEqual({ jobs: [], flowOutcomes: [], events: [] });
  });

  // A job must never run without a dependency it was created with, whatever the policy.
  it("cancels a blocked job whose dependency was deleted, even with others still unfinished", async () => {
    const [p, q] = [makeJob(), makeJob()];
    for (const j of [p, q]) await s.forTenant(DEFAULT_TENANT).insertJob(j);
    const c = await child([p.id, q.id], "continue");
    s.db.prepare("DELETE FROM jobs WHERE id = ?").run(p.id);
    const changed = (await s.reconcileBlocked(T, 100)).jobs;
    expect(changed.map((t) => [t.job.id, t.job.state, t.cause])).toEqual([[c, "cancelled", p.id]]);
    expect(await s.forTenant(DEFAULT_TENANT).getJob(c)).toMatchObject({ terminatedBy: p.id, lastError: `dependency ${p.id} no longer exists` });
    expect((await s.forTenant(DEFAULT_TENANT).listJobEvents(c)).at(-1)!.data).toEqual({ previousState: "blocked", dependencyId: p.id, dependencyState: "deleted" });
    await expect(s.forTenant(DEFAULT_TENANT).retryJob(c, T + 1)).rejects.toThrow(`its dependency ${p.id} no longer exists`);
  });

  it("names every deleted dependency when refusing a retry", async () => {
    const [p, q] = [makeJob({ state: "completed" }), makeJob({ state: "completed" })];
    for (const j of [p, q]) await s.forTenant(DEFAULT_TENANT).insertJob(j);
    const dead = makeJob({ state: "dead", finishedAt: T });
    await s.forTenant(DEFAULT_TENANT).insertJobs([dead], [], [p, q].map((j) => ({ childId: dead.id, parentId: j.id, onFailure: "fail" as const })));
    s.db.prepare("DELETE FROM jobs WHERE id IN (?, ?)").run(p.id, q.id);
    await expect(s.forTenant(DEFAULT_TENANT).retryJob(dead.id, T)).rejects.toThrow(`job ${dead.id} can't be retried: its dependencies ${[p.id, q.id].sort().join(", ")} no longer exist`);
  });

  it("handles at most `limit` jobs per call, counting cascades separately", async () => {
    const p = makeJob();
    await s.forTenant(DEFAULT_TENANT).insertJob(p);
    const kids = [await child([p.id]), await child([p.id]), await child([p.id])];
    setState(p.id, "completed");
    expect((await s.reconcileBlocked(T, 2)).jobs).toHaveLength(2);
    expect((await s.reconcileBlocked(T, 2)).jobs).toHaveLength(1);
    for (const id of kids) expect((await s.forTenant(DEFAULT_TENANT).getJob(id))!.state).toBe("waiting");
  });

  it("skips a job already settled by an earlier job's cascade in the same batch", async () => {
    const p = makeJob();
    await s.forTenant(DEFAULT_TENANT).insertJob(p);
    const a = await child([p.id]);
    const b = await child([a, p.id]); // found by the sweep too, but a's cascade gets there first
    setState(p.id, "cancelled");
    const changed = (await s.reconcileBlocked(T, 100)).jobs;
    // b appears once. Both its dependencies have failed; the lowest id (p, older) is the cause.
    expect(changed.map((t) => [t.job.id, t.cause])).toEqual([
      [a, p.id],
      [b, p.id],
    ]);
  });
});

// A SqliteStore runs each call to the end before the next one starts, in the order they were
// made, so of two calls started together the first one always wins. The store contract allows
// either order (another backend may run them at the same time); this pins SQLite's.
describe("SqliteStore runs calls started together in call order", () => {
  let s: SqliteStore;

  beforeEach(async () => {
    s = new SqliteStore();
    await s.migrate();
  });

  afterEach(async () => {
    await s.close();
  });

  it("of two fires of one slot, the first fires and the second is stale", async () => {
    const schedule = makeSchedule({ nextRunAt: T });
    await s.forTenant(DEFAULT_TENANT).insertSchedule(schedule);
    const [first, second] = [makeJob({ scheduleId: schedule.id }), makeJob({ scheduleId: schedule.id })];
    const fire = (job: Job) =>
      s.forTenant(DEFAULT_TENANT).fireSchedule({ scheduleId: schedule.id, slot: T, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: T + 60_000, now: T + 5, job }).then((r) => r.outcome);
    expect(await Promise.all([fire(first!), fire(second!)])).toEqual(["fired", "stale"]);
    expect((await s.forTenant(DEFAULT_TENANT).listJobs({ scheduleId: schedule.id })).items.map((j) => j.id)).toEqual([first!.id]);
    expect((await s.forTenant(DEFAULT_TENANT).getSchedule(schedule.id))?.lastJobId).toBe(first!.id);
  });

  it("of two reapers ending one lease, the first ends it", async () => {
    const job = makeJob({ state: "active", attempts: 2, workerId: "w1", leaseToken: "tok", leaseExpiresAt: T - 1 });
    await s.forTenant(DEFAULT_TENANT).insertJob(job);
    const params = { id: job.id, leaseToken: "tok", leaseExpiresAt: T - 1, now: T, error: "x", retryAt: T + 1, event: null };
    const results = await Promise.all([s.forTenant(DEFAULT_TENANT).expireLease(params), s.forTenant(DEFAULT_TENANT).expireLease(params)]);
    expect(results.map(Boolean)).toEqual([true, false]);
    expect(await s.forTenant(DEFAULT_TENANT).listJobEvents(job.id)).toHaveLength(1);
  });
});
