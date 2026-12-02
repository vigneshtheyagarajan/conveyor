// The migration runner's decisions (src/storage/migrate.ts), backend-free.
import { describe, expect, it } from "vitest";
import { assertUpToDate, checksumOf, defineMigrations, migrationStatus, planMigration, runMigrations, type Migration, type MigrationPlan, type MigrationState } from "../../src/storage/migrate.js";

const history = defineMigrations([1, 2, 3].map((v) => ({ version: v, name: `m${v}`, sql: `-- ${v}` })));
const baseline = defineMigrations([
  { version: 9, name: "baseline", sql: "-- all", baseline: true },
  { version: 10, name: "ten", sql: "-- 10" },
]);
const rec = (m: Migration) => ({ version: m.version, checksum: m.checksum });
const versions = (p: MigrationPlan) => ({ record: p.record.map((m) => m.version), apply: p.apply?.version ?? null, version: p.version });

describe("defineMigrations", () => {
  it("computes each migration's SHA-256", () => {
    expect(history[0]!.checksum).toBe(checksumOf("-- 1"));
    expect(history[0]!.checksum).toMatch(/^[0-9a-f]{64}$/);
  });

  it.each<[string, Parameters<typeof defineMigrations>[0], RegExp]>([
    ["a gap", [{ version: 1, name: "a", sql: "" }, { version: 3, name: "c", sql: "" }], /migration 3 does not follow 1/],
    ["a first migration other than 1 that is not a baseline", [{ version: 2, name: "b", sql: "" }], /first migration must be version 1 or a baseline/],
    ["a baseline after the first", [{ version: 1, name: "a", sql: "" }, { version: 2, name: "b", sql: "", baseline: true }], /only the first migration can be a baseline/],
  ])("refuses %s", (_label, list, message) => {
    expect(() => defineMigrations(list)).toThrow(message);
  });
});

describe("planMigration", () => {
  it.each<[string, Migration[], MigrationState, ReturnType<typeof versions>]>([
    ["an empty database: the first migration", history, { version: 0, recorded: [] }, { record: [], apply: 1, version: 1 }],
    ["partway: the next one", history, { version: 1, recorded: [rec(history[0]!)] }, { record: [], apply: 2, version: 2 }],
    ["up to date: nothing", history, { version: 3, recorded: history.map(rec) }, { record: [], apply: null, version: 3 }],
    // A SQLite database migrated before schema_migrations existed: only PRAGMA user_version.
    ["a version without history: record what it has, then go on", history, { version: 2, recorded: [] }, { record: [1, 2], apply: 3, version: 3 }],
    ["up to date without history: record only", history, { version: 3, recorded: [rec(history[0]!)] }, { record: [2, 3], apply: null, version: 3 }],
    ["an empty database and a baseline: the baseline", baseline, { version: 0, recorded: [] }, { record: [], apply: 9, version: 9 }],
    ["after the baseline: the next one", baseline, { version: 9, recorded: [rec(baseline[0]!)] }, { record: [], apply: 10, version: 10 }],
  ])("%s", (_label, migrations, state, expected) => {
    expect(versions(planMigration(migrations, state))).toEqual(expected);
  });

  it.each<[string, Migration[], MigrationState, string]>([
    ["a newer database", history, { version: 5, recorded: [] }, "database schema version 5 is newer than this version of Conveyor supports (3); upgrade Conveyor to open it"],
    [
      "an applied migration that was changed",
      history,
      { version: 2, recorded: [rec(history[0]!), { version: 2, checksum: "0".repeat(64) }] },
      `migration 2 (m2) was changed after it was applied: its checksum is ${history[1]!.checksum}, the database recorded ${"0".repeat(64)}`,
    ],
    ["a recorded migration the code doesn't have", baseline, { version: 9, recorded: [{ version: 4, checksum: "x" }] }, "schema_migrations records migration 4, which this version of Conveyor doesn't have"],
    ["a recorded migration beyond the version", history, { version: 1, recorded: history.slice(0, 2).map(rec) }, "schema_migrations records migration 2, but the database is at version 1"],
    ["a version a baseline can't upgrade", baseline, { version: 3, recorded: [] }, "database schema version 3 can't be upgraded: this version of Conveyor starts at a baseline (version 9)"],
  ])("refuses %s", (_label, migrations, state, message) => {
    expect(() => planMigration(migrations, state)).toThrow(message);
  });
});

describe("runMigrations", () => {
  /** An in-memory target that applies plans; counts the locked steps. */
  function target(initial: MigrationState) {
    const state = structuredClone(initial);
    const t = {
      steps: 0,
      state,
      readState: async () => structuredClone(state),
      step: async (plan: (s: MigrationState) => MigrationPlan) => {
        t.steps++;
        const p = plan(structuredClone(state));
        for (const m of p.record) state.recorded.push(rec(m));
        if (p.apply) {
          state.recorded.push(rec(p.apply));
          state.version = p.apply.version;
        }
        return p;
      },
    };
    return t;
  }

  it("applies one migration per step until up to date, and returns the version", async () => {
    const t = target({ version: 0, recorded: [] });
    expect(await runMigrations(t, history)).toBe(3);
    expect(t.steps).toBe(3); // one per migration, and no extra step once at the latest version
    expect(t.state.recorded.map((r) => r.version)).toEqual([1, 2, 3]);
  });

  it("takes no step (no lock, no write) for an up-to-date database", async () => {
    const t = target({ version: 3, recorded: history.map(rec) });
    expect(await runMigrations(t, history)).toBe(3);
    expect(t.steps).toBe(0);
  });

  it("refuses before taking any step", async () => {
    const t = target({ version: 7, recorded: [] });
    await expect(runMigrations(t, history)).rejects.toThrow(/newer/);
    expect(t.steps).toBe(0);
  });
});

describe("migrationStatus", () => {
  it("lists what a database has (recorded, unrecorded, edited) and what would run, like migrate() would", () => {
    const status = migrationStatus(history, {
      version: 2,
      recorded: [{ version: 2, checksum: history[1]!.checksum, name: "m2", appliedAt: 1000 }],
    });
    expect(status).toEqual({
      version: 2,
      latest: 3,
      applied: [
        { version: 1, name: "m1", checksum: null, expected: history[0]!.checksum, appliedAt: null, status: "unrecorded" },
        { version: 2, name: "m2", checksum: history[1]!.checksum, expected: history[1]!.checksum, appliedAt: 1000, status: "ok" },
      ],
      pending: [history[2]],
      error: null,
    });
    expect(() => assertUpToDate(status)).toThrow("database schema version 2 is behind this version of Conveyor (3), and automatic migration is off");
  });

  it("reports what migrate() would refuse, and shows nothing as pending past it", () => {
    const edited = migrationStatus(history, { version: 3, recorded: [...history.slice(0, 2).map(rec), { version: 3, checksum: "x" }] });
    expect(edited.applied.at(-1)).toMatchObject({ version: 3, status: "changed", checksum: "x", expected: history[2]!.checksum });
    expect(edited.error).toMatch(/^migration 3 \(m3\) was changed after it was applied/);
    expect(() => assertUpToDate(edited)).toThrow(edited.error!);
    const newer = migrationStatus(baseline, { version: 11, recorded: [rec(baseline[0]!), { version: 11, checksum: "y" }] });
    expect(newer.applied.map((m) => [m.version, m.status])).toEqual([
      [9, "ok"],
      [10, "unrecorded"], // this release has it, and the database is past it
      [11, "unknown"],
    ]);
    expect(newer.error).toMatch(/newer than this version of Conveyor supports \(10\)/);
    expect(newer.pending).toEqual([]);
  });

  it("is up to date with nothing pending, and a baseline is all an empty database needs", () => {
    expect(() => assertUpToDate(migrationStatus(history, { version: 3, recorded: history.map(rec) }))).not.toThrow();
    expect(migrationStatus(baseline, { version: 0, recorded: [] }).pending.map((m) => m.version)).toEqual([9, 10]);
  });
});
