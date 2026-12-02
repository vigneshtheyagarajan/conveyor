// Names of the PostgreSQL schemas tests create on a real server (CONVEYOR_TEST_DATABASE_URL).
//
// Every one is `cvt_<run>_<tag>_<n>`: <run> identifies the `npm test` run (its start time in
// seconds, base 36, and a random part; set once by test/global-setup.ts and inherited by every
// worker and child process), so no two runs ever use the same name, and a run that was killed
// half-way can't leave a schema behind that a later run would trip over. Global setup drops
// schemas of runs that started long ago (leftovers of killed runs); global teardown drops every
// schema of the run that is ending, even one a failed test didn't clean up.
import { randomBytes } from "node:crypto";

export const TEST_SCHEMA_PREFIX = "cvt_";

/** This run's id (see above). Outside `npm test` (a single file run by hand, say), one of its own. */
export const TEST_RUN = process.env.CONVEYOR_TEST_RUN ?? newRunId();

export function newRunId(now = Date.now()): string {
  return `${Math.floor(now / 1000).toString(36)}${randomBytes(2).toString("hex")}`;
}

/** When the run that made `schema` started (ms), or undefined for a name that isn't a test schema. */
export function runStartedAt(schema: string): number | undefined {
  const m = /^cvt_([0-9a-z]+)[0-9a-f]{4}_/.exec(schema);
  return m ? parseInt(m[1]!, 36) * 1000 : undefined;
}

let n = 0;
/** A new schema name for this run; `tag` says which test file made it. */
export function testSchema(tag: string): string {
  return `${TEST_SCHEMA_PREFIX}${TEST_RUN}_${tag}_${++n}_${process.pid.toString(36)}`;
}
