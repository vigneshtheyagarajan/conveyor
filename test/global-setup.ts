// vitest globalSetup: runs once, in the main process, before any test file and after all of them.
// With a real server (CONVEYOR_TEST_DATABASE_URL), it makes sure test schemas never pile up or
// collide (see test/pg-schemas.ts): it gives this run its id, drops schemas left by runs that
// started more than STALE_MS ago (killed runs), and at the end drops every schema of this run.
// Connections of a killed run (listeners included) end with its processes: the server closes a
// session when its socket closes, so there is nothing else to clean up.
import { newRunId, runStartedAt, TEST_SCHEMA_PREFIX } from "./pg-schemas.js";

/** A test run never takes this long; a schema from a run that started earlier is a leftover. */
const STALE_MS = 6 * 60 * 60 * 1000;

async function withAdmin<T>(fn: (q: (sql: string, params?: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>) => Promise<T>): Promise<T | undefined> {
  const url = process.env.CONVEYOR_TEST_DATABASE_URL;
  if (!url) return undefined;
  const { default: pg } = await import("pg");
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    return await fn((sql, params) => client.query(sql, params as unknown[]));
  } finally {
    await client.end();
  }
}

const testSchemas = async (q: Parameters<Parameters<typeof withAdmin>[0]>[0]) =>
  (await q("SELECT nspname FROM pg_namespace WHERE nspname LIKE $1", [`${TEST_SCHEMA_PREFIX}%`])).rows.map((r) => String(r.nspname));

export async function setup(): Promise<() => Promise<void>> {
  const run = newRunId();
  process.env.CONVEYOR_TEST_RUN = run; // inherited by the workers and the processes they start
  await withAdmin(async (q) => {
    for (const schema of await testSchemas(q)) {
      const started = runStartedAt(schema);
      if (started !== undefined && Date.now() - started > STALE_MS) await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    }
  });
  return async () => {
    await withAdmin(async (q) => {
      for (const schema of await testSchemas(q)) if (schema.startsWith(`${TEST_SCHEMA_PREFIX}${run}_`)) await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    });
  };
}
