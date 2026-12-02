// Runs before every test file (vitest.config.ts, setupFiles). Tests must not pick up the
// configuration of the shell that runs them: a developer with CONVEYOR_DATABASE_URL,
// CONVEYOR_DB or CONVEYOR_DATABASE_SCHEMA set for their own use would otherwise have tests
// switch backends, write to their database, or fail. So every CONVEYOR_ setting is removed,
// in this process and (they inherit its environment) in every process the tests start. Only
// the variables meant for the tests themselves are kept.
const FOR_TESTS = new Set(["CONVEYOR_TEST_DATABASE_URL", "CONVEYOR_TEST_RUN", "CONVEYOR_RACE_ROUNDS", "CONVEYOR_REPORT"]);

for (const key of Object.keys(process.env)) {
  if (key.startsWith("CONVEYOR_") && !FOR_TESTS.has(key)) delete process.env[key];
}
