// Queue hours, stored (schema version 13): both stores write and read them with the other queue
// settings (claims are in queue-hours-claim.test.ts and queue-hours-pg.test.ts).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { queueHoursText, type QueueHours, type QueueHoursInput } from "../../src/core/hours.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { manualClock, setup } from "../helpers.js";
import { pgliteSpec, type StoreHarness } from "../store-specs.js";
import { makeQueue, T } from "./store-contract.js";

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

const LONDON_OFFICE: QueueHoursInput = {
  timezone: "Europe/London",
  weekly: [{ days: ["fri", "mon", "wed", "tue", "thu"], from: "09:00", to: "17:30" }],
  blackouts: [{ start: "2026-12-24T12:00:00Z", end: T + 400 * DAY, label: "Christmas" }],
};
/** LONDON_OFFICE as stored: days in week order, instants as ms. */
const LONDON_OFFICE_STORED: QueueHours = {
  timezone: "Europe/London",
  weekly: [{ days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:30" }],
  blackouts: [{ start: Date.parse("2026-12-24T12:00:00Z"), end: T + 400 * DAY, label: "Christmas" }],
};

describe("queue hours in SqliteStore", () => {
  let sqlite: SqliteStore;
  let store: TenantStore;
  const column = (name: string) => (sqlite.db.prepare("SELECT hours FROM queues WHERE tenant_id = ? AND name = ?").get(DEFAULT_TENANT, name) as { hours: string | null } | undefined)?.hours;

  beforeEach(async () => {
    sqlite = new SqliteStore();
    await sqlite.migrate();
    store = sqlite.forTenant(DEFAULT_TENANT);
  });

  afterEach(async () => {
    await sqlite.close();
  });

  it("a new queue's hours are stored normalized with its other settings, and read back by getQueue and listQueues", async () => {
    const res = await store.updateQueue("office", { concurrency: 2, hours: LONDON_OFFICE }, T);
    const expected = makeQueue({ name: "office", concurrency: 2, hours: LONDON_OFFICE_STORED });
    expect(res).toMatchObject({ before: undefined, after: expected });
    expect(await store.getQueue("office")).toEqual(expected);
    expect(await store.listQueues()).toEqual([expected]);
    // As JSON text, in queueHoursText's fixed form.
    expect(column("office")).toBe(queueHoursText(LONDON_OFFICE_STORED));
  });

  it("an existing queue gets hours (only that column is written), keeps them through other changes, and loses them with null", async () => {
    await store.updateQueue("q", { concurrency: 3 }, T);
    expect(column("q")).toBeNull();
    await store.updateQueue("q", { hours: LONDON_OFFICE }, T + 1);
    expect(await store.getQueue("q")).toEqual(makeQueue({ concurrency: 3, hours: LONDON_OFFICE_STORED, updatedAt: T + 1 }));
    // Pausing, or any other setting, leaves them as they are.
    await store.updateQueue("q", { paused: true, concurrency: 4 }, T + 2);
    expect(await store.getQueue("q")).toMatchObject({ paused: true, concurrency: 4, hours: LONDON_OFFICE_STORED });
    await store.updateQueue("q", { hours: null }, T + 3);
    expect(await store.getQueue("q")).toMatchObject({ paused: true, concurrency: 4, hours: null, updatedAt: T + 3 });
    expect(column("q")).toBeNull();
  });

  it("hours that close nothing are stored as none: an empty object, or blackouts that have all ended", async () => {
    await store.updateQueue("q", { hours: LONDON_OFFICE }, T);
    await store.updateQueue("q", { hours: {} }, T + 1);
    expect((await store.getQueue("q"))?.hours).toBeNull();
    await store.updateQueue("q", { hours: { blackouts: [{ start: T - DAY, end: T }] } }, T + 2);
    expect(column("q")).toBeNull();
  });

  it("hours stored with a blackout that has since ended are read back as written, and don't stand in the way of other changes", async () => {
    await store.updateQueue("q", { hours: { timezone: "UTC", weekly: [{ days: ["mon"], from: "09:00", to: "10:00" }], blackouts: [{ start: T + HOUR, end: T + 2 * HOUR }] } }, T);
    const later = T + 30 * DAY;
    await store.updateQueue("q", { concurrency: 1 }, later);
    expect((await store.getQueue("q"))?.hours?.blackouts).toEqual([{ start: T + HOUR, end: T + 2 * HOUR, label: null }]);
    // Sending them back as they were read drops the ended blackout.
    const read = (await store.getQueue("q"))!.hours!;
    await store.updateQueue("q", { hours: read }, later + 1);
    expect((await store.getQueue("q"))?.hours?.blackouts).toEqual([]);
  });

  it("refuses hours that don't check out, changing nothing (not even the other settings of the patch)", async () => {
    await store.updateQueue("q", { concurrency: 1, hours: LONDON_OFFICE }, T);
    const before = await store.getQueue("q");
    await expect(store.updateQueue("q", { concurrency: 9, hours: { timezone: "+01:00", weekly: [{ days: ["mon"], from: "09:00", to: "17:00" }] } }, T + 1)).rejects.toThrow(
      'hours.timezone "+01:00" is not an IANA time zone',
    );
    await expect(store.updateQueue("q", { hours: { weekly: [{ days: ["mon"], from: "09:00", to: "17:00" }] } }, T + 1)).rejects.toThrow(ValidationError);
    await expect(store.updateQueue("new", { hours: { timezone: "UTC", weekly: [] } }, T + 1)).rejects.toThrow("hours.weekly must not be empty");
    expect(await store.getQueue("q")).toEqual(before);
    expect(await store.getQueue("new")).toBeUndefined();
  });

  it("records no event for a change of hours (only pauses and resumes are events)", async () => {
    expect((await store.updateQueue("q", { hours: LONDON_OFFICE }, T)).events).toEqual([]);
    expect((await store.updateQueue("q", { hours: null }, T + 1)).events).toEqual([]);
  });

  it("a stored value that isn't hours fails the read with a plain Error naming the problem", async () => {
    await store.updateQueue("q", { concurrency: 1 }, T);
    sqlite.db.prepare("UPDATE queues SET hours = ? WHERE name = 'q'").run('{"timezone":"UTC","weekly":[],"blackouts":[]}');
    const err = await store.getQueue("q").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(ValidationError);
    expect((err as Error).message).toBe("stored queue hours are invalid: hours.weekly must not be empty: leave it out to be open all week, or pause the queue to close it");
  });
});

describe("queue hours through Conveyor (SQLite)", () => {
  it("updateQueue sets them, audited as a queue update; queueSettings and queueStats show them", async () => {
    const clock = manualClock();
    const { conveyor, store } = await setup({ clock });
    const after = await conveyor.updateQueue("office", { hours: LONDON_OFFICE });
    expect(after.hours).toEqual(LONDON_OFFICE_STORED);
    expect((await conveyor.queueSettings("office")).hours).toEqual(LONDON_OFFICE_STORED);
    expect((await conveyor.queueStats("office")).hours).toEqual(LONDON_OFFICE_STORED);
    expect((await conveyor.queueSettings("never-configured")).hours).toBeNull();
    const audit = (await store.listAudit({ tenantId: DEFAULT_TENANT })).items;
    expect(audit[0]).toMatchObject({ action: "queue.update", targetId: "office", actor: { kind: "library" } });
    await store.close();
  });
});

describe("queue hours in PostgresStore (PGlite)", () => {
  const spec = pgliteSpec();
  let harness: StoreHarness;
  let pg: PostgresStore;
  let store: TenantStore;

  beforeAll(async () => {
    await spec.prepare!();
  }, 60_000);

  afterAll(async () => {
    await spec.teardown!();
  });

  beforeEach(async () => {
    harness = await spec.create();
    pg = harness.store as PostgresStore;
    await pg.migrate();
    store = pg.forTenant(DEFAULT_TENANT);
  });

  afterEach(async () => {
    await harness.cleanup();
  });

  it("sets hours like SQLite, on a new queue and an existing one, and refuses what doesn't check out, changing nothing", async () => {
    await store.updateQueue("new", { concurrency: 1, hours: LONDON_OFFICE }, T);
    expect(await store.getQueue("new")).toEqual(makeQueue({ name: "new", concurrency: 1, hours: LONDON_OFFICE_STORED }));
    await store.updateQueue("q", { concurrency: 2 }, T);
    await store.updateQueue("q", { hours: LONDON_OFFICE }, T + 1);
    expect(await store.getQueue("q")).toEqual(makeQueue({ concurrency: 2, hours: LONDON_OFFICE_STORED, updatedAt: T + 1 }));
    await expect(store.updateQueue("q", { concurrency: 5, hours: { timezone: "+01:00", weekly: [{ days: ["mon"], from: "09:00", to: "17:00" }] } }, T + 2)).rejects.toThrow(ValidationError);
    expect(await store.getQueue("q")).toEqual(makeQueue({ concurrency: 2, hours: LONDON_OFFICE_STORED, updatedAt: T + 1 }));
    const raw = (await pg.db.query<{ hours: string }>(`SELECT hours FROM "${pg.schema}".queues WHERE name = 'q'`)).rows[0]!.hours;
    expect(raw).toBe(queueHoursText(LONDON_OFFICE_STORED));
  });

  it("reads hours already in the column (say, imported from SQLite) with getQueue and listQueues, and removes them with null", async () => {
    await store.updateQueue("q", { concurrency: 2 }, T);
    await pg.db.query(`UPDATE "${pg.schema}".queues SET hours = $1 WHERE name = 'q'`, [queueHoursText(LONDON_OFFICE_STORED)]);
    expect((await store.getQueue("q"))?.hours).toEqual(LONDON_OFFICE_STORED);
    expect((await store.listQueues()).map((q) => q.hours)).toEqual([LONDON_OFFICE_STORED]);
    await store.updateQueue("q", { hours: null }, T + 1);
    expect(await store.getQueue("q")).toEqual(makeQueue({ concurrency: 2, updatedAt: T + 1 }));
  });
});
