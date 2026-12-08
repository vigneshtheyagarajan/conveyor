// Job deadlines: the expiry contract (expiry-contract.ts) on every backend (SQLite, PostgreSQL on
// PGlite, and a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set), and the checks
// enqueue makes, which are the same whatever the backend.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Conveyor, MAX_RUN_AT } from "../../src/core/conveyor.js";
import { ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL } from "../store-specs.js";
import { describeExpiryContract } from "./expiry-contract.js";
import { makeJob, T } from "./store-contract.js";

describeExpiryContract(sqliteFileSpec);
describeExpiryContract(pgliteSpec());
if (TEST_DATABASE_URL) describeExpiryContract(postgresSpec(TEST_DATABASE_URL));

describe("enqueue: deadlines are checked before anything is stored", () => {
  let store: SqliteStore;
  let conveyor: Conveyor;

  beforeEach(async () => {
    store = new SqliteStore();
    conveyor = new Conveyor({ store, clock: new ManualClock(T) });
    await conveyor.init();
  });
  afterEach(async () => {
    await store.close();
  });

  const refused = async (req: Record<string, unknown>, message: string) => {
    await expect(conveyor.enqueue({ queue: "q", name: "x", ...req })).rejects.toThrow(new ValidationError(message));
  };

  it("refuses both forms at once", async () => {
    await refused({ expireAfterMs: 1_000, expiresAt: T + 1_000 }, "give expireAfterMs or expiresAt, not both");
  });

  it("refuses an expireAfterMs that isn't a non-negative number of at most 100 years", async () => {
    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, "10"]) await refused({ expireAfterMs: bad }, "expireAfterMs must be a non-negative number");
    await refused({ expireAfterMs: 101 * 365.25 * 24 * 3600 * 1000 }, `expireAfterMs must be at most ${100 * 365.25 * 24 * 60 * 60 * 1000} (100 years)`);
  });

  it("refuses an expiresAt that isn't a time Conveyor can show", async () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, "2026-01-01"]) await refused({ expiresAt: bad }, "expiresAt must be a finite timestamp (ms since epoch)");
    await refused({ expiresAt: MAX_RUN_AT + 1 }, `expiresAt must be between ${new Date(0).toISOString()} and ${new Date(MAX_RUN_AT).toISOString()}`);
  });

  it("refuses an absolute deadline at or before now, or at or before the job's run time: the job could never start", async () => {
    const msg = "expiresAt must be later than now and than the job's run time";
    await refused({ expiresAt: T }, msg);
    await refused({ expiresAt: T - 1 }, msg);
    await refused({ runAt: T + 10_000, expiresAt: T + 10_000 }, msg);
    // A run time in the past with a deadline still ahead is fine.
    expect((await conveyor.enqueue({ queue: "q", name: "x", runAt: T - 10_000, expiresAt: T + 1 })).expiresAt).toBe(T + 1);
    // A relative one counts from the run time, so it can't be too early.
    expect((await conveyor.enqueue({ queue: "q", name: "x", delayMs: 5_000, expireAfterMs: 5_000 })).expiresAt).toBe(T + 10_000);
  });

  it("takes expireAfterMs 0 as no deadline", async () => {
    expect(await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 0 })).toMatchObject({ expireAfterMs: null, expiresAt: null });
  });

  it("rounds the deadline to whole milliseconds, like every other time", async () => {
    expect((await conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 1_000.5 })).expiresAt).toBe(T + 1_001);
    expect((await conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 2_000.4 })).expiresAt).toBe(T + 2_000);
  });

  it("stores nothing from a bulk enqueue with one bad deadline", async () => {
    await expect(conveyor.enqueueBulk([{ queue: "q", name: "ok", expireAfterMs: 1_000 }, { queue: "q", name: "bad", expiresAt: T }])).rejects.toThrow(ValidationError);
    expect((await conveyor.listJobs({})).items).toEqual([]);
  });

  it("checks a flow job's deadline like any other, naming the job", async () => {
    await expect(conveyor.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x", expiresAt: T }] })).rejects.toThrow(
      new ValidationError("job a: expiresAt must be later than now and than the job's run time"),
    );
    expect((await conveyor.listJobs({})).items).toEqual([]);
  });

  it("a store refuses a job whose expireAfterMs isn't a positive integer", async () => {
    for (const bad of [0, -5, 1.5]) {
      const job = makeJob({ expireAfterMs: bad });
      await expect(store.forTenant(DEFAULT_TENANT).insertJob(job)).rejects.toThrow(new ValidationError(`job ${job.id}: expireAfterMs must be a positive integer or null`));
    }
  });
});
