# Upgrading to schema version 13 (tenants, the event log, job deadlines)

This release moves the schema from version 9 (the last released one) to 13. It does this in four
migrations, on both SQLite and PostgreSQL (13 is described [below](#schema-version-13-job-deadlines)):

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | job deadlines | adds `jobs.expires_at` and `expire_after_ms`, `queues.default_expire_after_ms` (0) and `audit_log.details` (all empty for existing rows); adds `idx_jobs_expiring` and `idx_jobs_expired` and recreates `idx_jobs_finished` to cover expired jobs |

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
   conveyor migrate --status     # version 9, this release 11; pending: 10 and 11, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 and 11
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

## Schema version 13: job deadlines

Migration 13 ("job deadlines") follows 12 on both backends, in one transaction:

| Change | For |
| --- | --- |
| `jobs.expires_at` (the deadline, ms) and `jobs.expire_after_ms` (a relative deadline's duration) | every job; NULL (no deadline) for existing ones |
| `queues.default_expire_after_ms`, NOT NULL DEFAULT 0 | a queue's default deadline; 0 (none) for existing ones |
| `audit_log.details` | old and new values of `queue.deadline` and `job.deadline` entries; NULL for existing ones |
| index `idx_jobs_expiring` (`tenant_id, expires_at, id` where waiting or delayed with a deadline) | the sweep, the overdue gauge, usage |
| index `idx_jobs_expired` (`tenant_id` where expired) | usage |
| index `idx_jobs_finished` recreated to cover `expired` too | the janitor |

Existing jobs and queues have no deadline, so nothing expires on its own after the upgrade, and
every API body, CLI output, webhook body and stream event of a job without one is as before. The
new columns are added without rewriting a row; the indexes are built by reading `jobs` once (the two
new ones start empty, `idx_jobs_finished` holds what it held). On a very large `jobs` table, run
`conveyor migrate` at a quiet time: writes to `jobs` wait while it runs.

An export made before the upgrade (schema 12) can't be imported by this release: migrate, then
export again.

**Databases migrated with an earlier build of migration 13.** Migration 13 grew during development
(first the deadline column and its index; then the relative duration and the queue default; then
the expired-jobs index and the audit details; then the janitor's index). A database migrated by an
earlier development build has a different migration 13 recorded, and every Conveyor process refuses
it with "migration 13 (job deadlines) was changed after it was applied". Check with `conveyor
migrate --status`:

| Backend | Migration 13 checksum (this release) |
| --- | --- |
| SQLite | `4208b9a7a82c2b59c8eddd68cf87c83e960e80e1efac725b2e9d7cdee2a037d6` |
| PostgreSQL | `c229d05d34530a21831b89bf87734c70f9125830e89e202372d71b110cd298ef` |

Such databases are development and test databases only (no release shipped an earlier 13):
recreate them (SQLite: delete the file; PostgreSQL: `DROP SCHEMA <schema> CASCADE`), then `conveyor
migrate`. If one holds data you need, apply the rollback below (it removes whatever migration 13 of
any build added), then migrate again.

**Rolling back to schema version 12.** The release before this one refuses a database at version 13
("newer than this version of Conveyor supports"). Restoring a backup from before the upgrade is the
simplest way back. Otherwise stop every Conveyor process and run, in one transaction, the SQL
below. It turns expired jobs into cancelled ones (version 12 has no `expired` state), drops what
migration 13 added and restores the janitor's index; deadlines, queue defaults and audit details are
lost. The `job.expired` events already in the event log stay; release 12 doesn't deliver them.
Verified to give the same schema as a database migrated to 12 directly, on SQLite and PostgreSQL.

SQLite:

```sql
BEGIN;
UPDATE jobs SET state = 'cancelled' WHERE state = 'expired';
DROP INDEX idx_jobs_expiring;
DROP INDEX idx_jobs_expired;
DROP INDEX idx_jobs_finished;
CREATE INDEX idx_jobs_finished ON jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
ALTER TABLE jobs DROP COLUMN expires_at;
ALTER TABLE jobs DROP COLUMN expire_after_ms;
ALTER TABLE queues DROP COLUMN default_expire_after_ms;
ALTER TABLE audit_log DROP COLUMN details;
DELETE FROM schema_migrations WHERE version = 13;
PRAGMA user_version = 12;
COMMIT;
```

PostgreSQL (`conveyor` being the schema):

```sql
BEGIN;
UPDATE conveyor.jobs SET state = 'cancelled' WHERE state = 'expired';
DROP INDEX conveyor.idx_jobs_expiring, conveyor.idx_jobs_expired, conveyor.idx_jobs_finished;
CREATE INDEX idx_jobs_finished ON conveyor.jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
ALTER TABLE conveyor.jobs DROP COLUMN expires_at, DROP COLUMN expire_after_ms;
ALTER TABLE conveyor.queues DROP COLUMN default_expire_after_ms;
ALTER TABLE conveyor.audit_log DROP COLUMN details;
DELETE FROM conveyor.schema_migrations WHERE version = 13;
COMMIT;
```
