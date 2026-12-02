// test/setup-env.ts: the shell's Conveyor settings never reach the tests.
import { execFileSync } from "node:child_process";
import { describe, expect, it } from "vitest";

describe("the test environment", () => {
  it("has no CONVEYOR_ settings other than the test ones, here and in child processes", () => {
    const leaked = (env: NodeJS.ProcessEnv) =>
      Object.keys(env).filter((k) => k.startsWith("CONVEYOR_") && !["CONVEYOR_TEST_DATABASE_URL", "CONVEYOR_TEST_RUN", "CONVEYOR_RACE_ROUNDS", "CONVEYOR_REPORT"].includes(k));
    expect(leaked(process.env)).toEqual([]);
    const child = JSON.parse(execFileSync(process.execPath, ["-e", "process.stdout.write(JSON.stringify(process.env))"], { encoding: "utf8" }));
    expect(leaked(child)).toEqual([]);
  });
});
