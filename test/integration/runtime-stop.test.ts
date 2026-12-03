// Stopping `serve`'s runtime drains the work in progress and releases every handle, on SQLite and
// on PostgreSQL (with CONVEYOR_TEST_DATABASE_URL): the child process exits by itself.
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { tempDir } from "../helpers.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";

const CHILD = fileURLToPath(new URL("../fixtures/runtime-stop.ts", import.meta.url));
const run = promisify(execFile);

const backends: { name: string; env: () => Promise<{ env: NodeJS.ProcessEnv; cleanup(): Promise<void> }> }[] = [{ name: "SQLite", env: async () => ({ env: {}, cleanup: async () => {} }) }];
if (TEST_DATABASE_URL) {
  backends.push({
    name: "PostgreSQL",
    env: async () => {
      const schema = testSchema("stop");
      return {
        env: { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema },
        cleanup: async () => {
          const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
          await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
          await admin.close();
        },
      };
    },
  });
}

describe.each(backends)("stopping the runtime on $name", ({ env }) => {
  let tmp: ReturnType<typeof tempDir>;
  afterEach(() => tmp?.cleanup());

  it("finishes the requests in progress, loses none, and leaves no handle open: the process exits by itself", async () => {
    tmp = tempDir();
    const e = await env();
    try {
      // No process.exit in the child: if a handle were left open, it would never exit, and the
      // timeout would fail this test.
      const { stdout } = await run(process.execPath, ["--import", "tsx", CHILD, tmp.file()], { env: { ...process.env, ...e.env }, timeout: 60_000 });
      const result = JSON.parse(stdout) as { receivedBeforeStop: number; created: number; refused: number; lost: string[]; left: string[] };
      expect(result.lost).toEqual([]);
      expect(result.left).toEqual([]);
      expect(result.created + result.refused).toBe(40);
      // At least the requests that had reached the server when stop() began were finished.
      expect(result.created).toBeGreaterThanOrEqual(10);
    } finally {
      await e.cleanup();
    }
  }, 90_000);
});

describe.runIf(TEST_DATABASE_URL)("stopping a worker that listens for wake-ups (PostgreSQL)", () => {
  it("runs the jobs it was woken for, sequences their events, then closes the listener, the sequencer and the pool: the process exits by itself", async () => {
    const schema = testSchema("wstop");
    const WORKER = fileURLToPath(new URL("../fixtures/worker-stop.ts", import.meta.url));
    try {
      const { stdout } = await run(process.execPath, ["--import", "tsx", WORKER], {
        env: { ...process.env, CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema },
        timeout: 60_000,
      });
      // Its poll intervals are 60 s: the five jobs ran because it was woken, and their 15 events
      // got their positions because the sequencer was nudged.
      expect(JSON.parse(stdout)).toEqual({ done: 5, positions: Array.from({ length: 15 }, (_, i) => i + 1), left: [] });
    } finally {
      const admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
      await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await admin.close();
    }
  }, 90_000);
});

