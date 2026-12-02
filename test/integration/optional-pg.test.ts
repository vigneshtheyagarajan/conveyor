// "pg" is an optional peer dependency: SQLite users don't install it. This runs Conveyor in a
// child process where "pg" can't be found at all, and checks that everything SQLite needs
// works without even looking for it, and that opening PostgreSQL says what to install.
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { describe, expect, it } from "vitest";
import { PG_MISSING } from "../../src/storage/postgres/pg-db.js";

const PROBE = fileURLToPath(new URL("../fixtures/no-pg-probe.ts", import.meta.url));

describe("without the pg package", () => {
  it("runs on SQLite without looking for pg, and opening PostgreSQL names the package to install", async () => {
    const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx", PROBE], { timeout: 60_000 });
    expect(JSON.parse(stdout)).toEqual({
      sqliteWorked: true,
      lookupsBeforePostgres: 0,
      lookups: ["pg", "pg"],
      postgresError: PG_MISSING,
      // At startup, as the CLI reports it: exit 1, saying what to install.
      cliCode: 1,
      cliStderr: `error: ${PG_MISSING}\n`,
    });
    expect(PG_MISSING).toContain("npm install pg@^8.23.1");
  }, 60_000);
});
