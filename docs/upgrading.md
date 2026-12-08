# Upgrading to schema version 13 (tenants, the event log, batches)

This release moves the schema from version 9 (the last released one) to 13. It does this in four
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | batches | adds `batches` (a batch's name, metadata, state, per-state job counts, callback and when it was cancelled, with its tenant: never empty, never changed) and `jobs.batch_id` (empty for existing jobs), the tenants' batch quotas (`max_open_batches`, `max_jobs_per_batch`: empty, so the deployment's defaults apply), with guards (triggers) against a job joining another tenant's batch or changing batch, a check that no count goes below zero, and indexes of a batch's jobs, of open batches and of finished batches. On PostgreSQL the foreign key from `jobs` is added without scanning existing rows (they all have no batch) |

`test/integration/upgrade.test.ts` runs this upgrade on SQLite, PGlite and a PostgreSQL server,
from a database the old release wrote.

## What changes for an existing deployment

Nothing, for a deployment that never creates a second tenant:

- Every existing row belongs to the `default` tenant. Row contents are unchanged: the same ids,
  states, leases, unique keys, schedules and pending deliveries.
- Existing API tokens keep working, as tokens of the `default` tenant, with the same scopes. The API
  serves each request in its token's tenant, so they see exactly what they saw before.
- No quota is set, so nothing is limited. The CLI works in `default` unless given `--tenant`, and
  its output is unchanged.
- Jobs leased before the upgrade complete with their old lease tokens, the queue settings (a
  paused queue) hold, and schedules fire their next slots.

What is new, even for a single tenant:

- Changes to tokens, webhooks, schedules and queue pauses are written to the audit log, which
  keeps 90 days (`CONVEYOR_AUDIT_RETENTION_MS`).
- List cursors in the API are opaque: a client must pass `nextCursor` back unchanged; a raw job
  id is refused. Set `CONVEYOR_CURSOR_SECRET` if several servers share the database.
- Tenant administration (`/v1/tenants`) needs a system token. An upgraded database has none; make
  one with `conveyor tokens create <name> --system` if you need it.

The other changes between 9 and 12 (always-on authentication, webhook address checks, HTTP
hardening) are in the changelog, and affect every deployment.

## Procedure

1. **Back up** the database (the SQLite file, or `pg_dump` of the schema).
2. **Stop every Conveyor process** that uses the database: `serve` and every `worker`. A process
   of the old release can't write to a migrated schema (it doesn't set `tenant_id`, which has no
   default). On PostgreSQL its advisory-lock keys also differ from the new release's, so an old
   and a new process would not coordinate.
3. See what will run, with the new release, without changing anything:

   ```bash
   conveyor migrate --status     # version 9, this release 13; pending: 10 to 13, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 to 13
   ```

4. Migrate: `conveyor migrate`, or let the first process do it (`CONVEYOR_AUTO_MIGRATE`, on by
   default). Each migration runs in one transaction. On SQLite, migration 11 rewrites every row of
   the tables that get the column (not `job_events`). On PostgreSQL, the column is added without
   rewriting the tables, but the job indexes are rebuilt, which blocks writes to `jobs` while it
   runs. Expect it to take a while on large databases.
5. Start the new release's processes.

An export made before the upgrade (schema 9, 10 or 11) can't be imported by this release. Migrate
the SQLite database, then export it again.

## Development databases that must be recreated

Migration 11 was changed several times before release: the fair-share indexes and check
constraints, then `system_tokens`, then the quota columns, `audit_log` and the usage indexes, then
the audit log's delete guard (`audit_retention`) and the dependency edges' tenant guard were added
to it. A database migrated by a development build of this release made before the last of
those changes has a different migration 11 recorded. Every Conveyor process refuses it, with "migration 11
(tenants) was changed after it was applied". Migrations 10 and 12 have not changed since they were written.

Check with `conveyor migrate --status`. Migration 11 applied with the release's checksum is fine:

| Backend | Migration 11 checksum (this release) |
| --- | --- |
| SQLite | `d29acc77fc14a6e7b79c98466c1ad98b52d73b9fd2d3b96bb9a062a18cf68e53` |
| PostgreSQL | `e1a6402d792f5b0cbb1c4c5db5763ce0a89d85b13d04db503eaabb33932aa314` |

Anything else shows as `CHANGED`, and the database must be recreated. These are development and
test databases only: no release ever shipped an earlier migration 11.

- **SQLite**: delete the file (or restore a copy from before migration 11) and run
  `conveyor migrate`. Exporting it doesn't help: an earlier draft's tables don't match this
  release's (the export fails, or the import refuses the file).
- **PostgreSQL**: `DROP SCHEMA <schema> CASCADE` (or restore a dump from before migration 11), then
  `conveyor migrate`.

Databases still at version 9 or 10 are unaffected, and upgrade normally.

Migration 12 (the event log) is checked the same way:

| Backend | Migration 12 checksum (this release) |
| --- | --- |
| SQLite | `0bb43df465c2fddb2f0db02429a4187e9ebe77e5d48dfdc11e450a3afd888d03` |
| PostgreSQL | `1a47e97e3608867b31677ee040fbe6a14f30500fa736fd5c7d1df79f13c83de5` |

A database migrated by a development build of the event log made before it was rebased onto tenants
has a migration 10 (the event log) recorded, which is a different migration here: recreate it.

## Migration 13 (batches)

What it does, on both backends, in one transaction:

- creates `batches`: id, name, metadata, state (`open`, `running`, `completed`, `failed`,
  `cancelled`), one count per job state (each `>= 0`, checked), created/updated/closed/finished/
  cancelled times, the callback (JSON, or NULL) and the tenant (never empty, never changed);
- adds `jobs.batch_id` (NULL for every existing job) with a foreign key to `batches` (on
  PostgreSQL added `NOT VALID`: every existing row has NULL, so there is nothing to check, and the
  table isn't scanned under the migration's lock), and triggers refusing a job that joins another
  tenant's batch or changes batch;
- adds the tenants' `max_open_batches` and `max_jobs_per_batch` (NULL: the deployment's defaults,
  `CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` and `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH`);
- adds the indexes of a batch's jobs, of open batches (quotas) and of finished batches (retention).

Nothing existing changes: no job is in a batch, and no batch exists until one is created. The
creation of the index of a batch's jobs reads the whole `jobs` table once (it is partial, so it is
small), while the migration holds its lock: expect a short pause on a large database.

**Databases migrated with an earlier build of 13.** Migration 13 changed during development (the
callback, the cancel time, the quota columns, the indexes). A database that applied an earlier
build has a different migration 13 recorded, and every process of this release refuses it, with
"migration 13 (batches) was changed after it was applied"; `conveyor migrate --status` shows it as
`CHANGED`. These are development databases only. Recreate them as for migration 11 above (SQLite:
delete the file, or restore a copy from before migration 13, and migrate; PostgreSQL:
`DROP SCHEMA ... CASCADE`, or restore a dump, and migrate). Exporting one doesn't help: its tables
don't match this release's.

| Backend | Migration 13 checksum (this release) |
| --- | --- |
| SQLite | `129b8b62d7d6fa726c3b88e9fe6c78213a22e0c2bbbadeac1f7e0534b3822ba7` |
| PostgreSQL | `020c3fc9c21f05b723183b070231e84a8bc548d3fc69e823074a4d02ba82339e` |

**Rolling back.** Migrations have no down step. An older release refuses a database at a newer
schema version (it names both versions, and changes nothing), so after migrating to 13 the way
back is the backup taken before it (step 1 of the procedure): restore it, and start the older
release. Anything written since (jobs, batches, events) is lost with it. Removing migration 13 by
hand is not supported: its row in `schema_migrations` and the objects it created go together, and
a database with one and not the other is refused.

