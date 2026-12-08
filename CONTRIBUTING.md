# Contributing

Thanks for helping improve Conveyor.

## Setup

```bash
npm install
npm run typecheck
npm test
```

Node 22.13 or newer is required (the SQLite store uses the built-in `node:sqlite` module).

### PostgreSQL

`npm test` runs the PostgreSQL store's tests on [PGlite](https://pglite.dev) (PostgreSQL in
WebAssembly, in the test process), so no server is needed. PGlite has a single connection, so the
tests of concurrency need a real server. To run them too, start one and pass its URL:

```bash
export CONVEYOR_TEST_DATABASE_URL="$(scripts/pg-dev.sh)"   # a local PostgreSQL 16 under /tmp
npm test
```

Tests never see the `CONVEYOR_` settings of the shell that runs them (`test/setup-env.ts`
removes them, except `CONVEYOR_TEST_DATABASE_URL`, `CONVEYOR_TEST_RUN`, `CONVEYOR_RACE_ROUNDS` and `CONVEYOR_REPORT`),
so a `CONVEYOR_DATABASE_URL` you use for your own work doesn't change what the tests do.

`scripts/pg-dev.sh` is safe to run again at any time: it starts the server if it isn't running,
and prints the URL. Each test uses its own schema, dropped afterwards. With the URL set,
`test/integration/postgres-races.test.ts` runs races between separate connections, 50 rounds each
(`CONVEYOR_RACE_ROUNDS` changes that). Every lock in `PostgresStore` has a race there that fails
without it; keep it that way when adding one. Job logs' locks have theirs in
`test/integration/job-log-races.test.ts` (30 rounds by default).

## Guidelines

- Keep the runtime dependency-free. Dev dependencies are fine. The one exception is `pg`, an
  *optional* peer dependency: it is imported dynamically, only when PostgreSQL is used, so SQLite
  users install nothing (`test/integration/optional-pg.test.ts` checks this). Don't import it
  statically, and don't expose its types in exported declarations.
- New behaviour needs tests. Time-dependent code should take a `Clock` so tests can use `ManualClock`.
- Schema changes go in a **new** entry at the end of `src/storage/migrations.ts` (SQLite) **and**
  of `src/storage/postgres/migrations.ts`, with the same version, and `SCHEMA_VERSION` goes up by
  one. `test/integration/schema-parity.test.ts` checks that both backends end up with the same
  schema. Never edit a released migration: its checksum is recorded in `schema_migrations`, and a
  database that applied it refuses to start with the edited version.
- Anything added to the `Store` interface must be implemented by every store.
- A store method that changes jobs or queues records its events in its own transaction: describe
  the change as a `Transition`, write `eventsFor(transition)` through the store's `recordEvents`
  helper before the transaction ends, and return them in the result's `events`; callers publish
  exactly those (`Conveyor.publish`). `test/integration/outbox-contract.ts` must cover it.
- Run `npm run typecheck && npm run test:coverage` before opening a pull request. CI fails if
  line coverage drops below the threshold in `vitest.config.ts` (85%).
- Known bugs that are out of scope for a change are recorded as `it.fails` tests tagged
  `[KB-n]` and listed in `test/KNOWN_BUGS.md`. If your change makes one of those tests fail,
  you fixed the bug: switch it to `it` and remove the entry.
