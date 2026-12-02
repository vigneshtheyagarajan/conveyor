// Which backend a configuration selects (src/storage/create-store.ts).
import { describe, expect, it } from "vitest";
import { DEFAULT_CONFIG, loadConfig } from "../../src/core/config.js";
import { chooseStore, createStore } from "../../src/storage/create-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";

describe("chooseStore", () => {
  it("keeps SQLite, exactly as before, without a database URL", () => {
    expect(chooseStore(loadConfig({ CONVEYOR_DB: "/data/q.db" }), { env: { CONVEYOR_DB: "/data/q.db" } })).toEqual({ backend: "sqlite", location: "/data/q.db", warnings: [] });
    expect(chooseStore(DEFAULT_CONFIG, { dbPathGiven: true })).toEqual({ backend: "sqlite", location: "./conveyor.db", warnings: [] });
  });

  it("selects PostgreSQL with a URL, shown without its password, and warns that CONVEYOR_DB is ignored", () => {
    const env = { CONVEYOR_DATABASE_URL: "postgres://app:s3cret@db:5432/jobs", CONVEYOR_DB: "/data/q.db", CONVEYOR_DATABASE_SCHEMA: "q" };
    expect(chooseStore(loadConfig(env), { env })).toEqual({
      backend: "postgres",
      location: "postgres://app:***@db:5432/jobs (schema q)",
      warnings: ["CONVEYOR_DB (/data/q.db) is ignored: CONVEYOR_DATABASE_URL is set, so Conveyor uses PostgreSQL"],
    });
    expect(chooseStore(loadConfig({ CONVEYOR_DATABASE_URL: "postgresql://db/jobs" }), { env: {} }).warnings).toEqual([]);
  });

  it("refuses a SQLite path given on the command line together with a URL", () => {
    expect(() => chooseStore(loadConfig({ CONVEYOR_DATABASE_URL: "postgres://db/jobs" }), { dbPathGiven: true })).toThrow(
      "--db selects a SQLite file, but CONVEYOR_DATABASE_URL selects PostgreSQL: use one or the other",
    );
  });

  it("opens a SqliteStore without a URL, passing its options on, and logs the choice's warnings", async () => {
    const warned: string[] = [];
    const logger = { warn: (m: string) => warned.push(m) } as never;
    const { store, choice } = await createStore({ ...DEFAULT_CONFIG, dbPath: ":memory:" }, { logger });
    expect(store).toBeInstanceOf(SqliteStore);
    expect(choice.backend).toBe("sqlite");
    expect(warned).toEqual([]);
    await store.close();
  });
});
