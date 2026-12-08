# Upgrading to schema version 15 (tenants, the event log, per-queue retention, the job archive, audit details)

This release moves the schema from version 9 (the last released one) to 15. It does this in six
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | per-queue retention | adds six nullable retention columns to `queues` (empty for existing rows: every queue keeps the global `CONVEYOR_RETENTION_MS`, and dead jobs are still kept) and the partial index `idx_jobs_retention` on finished jobs. On PostgreSQL the index build blocks writes to `jobs` while it runs (see docs/retention.md) |
| 14 | job archive | adds `queues.archive` (0: off, for every existing queue) and the empty `job_archive` table with its tenant guards and index; nothing is archived until a queue turns it on |
| 15 | audit details | adds the nullable `audit_log.details` (JSON: what retention's own actions did); existing entries keep null |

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
   conveyor migrate --status     # version 9, this release 15; pending: 10 to 15, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 to 15
   ```

4. Migrate: `conveyor migrate`, or let the first process do it (`CONVEYOR_AUTO_MIGRATE`, on by
   default). Each migration runs in one transaction. On SQLite, migration 11 rewrites every row of
   the tables that get the column (not `job_events`). On PostgreSQL, the column is added without
   rewriting the tables, but the job indexes are rebuilt, which blocks writes to `jobs` while it
   runs. Expect it to take a while on large databases.
   On PostgreSQL, migration 13 also blocks writes to `jobs` while it builds `idx_jobs_retention`
   (a plain `CREATE INDEX`: migrations run in a transaction).
5. Start the new release's processes.

An export made before the upgrade (schema 9, 10 or 11) can't be imported by this release. Migrate
the SQLite database, then export it again.

## The retention migrations (13, 14, 15)

They add per-queue retention, the job archive and audit details (docs/retention.md). All three
only **add**: no existing row changes, and no existing behaviour changes until a queue sets its
own limits or turns the archive on. Dead jobs are still kept, and completed and cancelled jobs
still go after `CONVEYOR_RETENTION_MS`.

| Version | What it does | Slow on a large database? |
| --- | --- | --- |
| 13 per-queue retention | six nullable columns on `queues`; the partial index `idx_jobs_retention (tenant_id, queue, state, finished_at, id)` on finished jobs | **Yes, the index.** It is built over every completed, cancelled and dead job. On PostgreSQL it is a plain `CREATE INDEX` (migrations run in a transaction, where `CONCURRENTLY` isn't allowed), and **writes to `jobs` wait until it is built**: enqueues, claims and completions all stop. On SQLite the migration holds the write lock while it builds. The columns are instant on both. |
| 14 job archive | `queues.archive` (0/1, default 0); the empty `job_archive` table, its tenant guards and its index | No: a column with a constant default (instant on PostgreSQL 11+) and an empty table. |
| 15 audit details | the nullable `audit_log.details` | No: a nullable column, instant on both. |

**What to run first:**
1. **Back up** the database (see the procedure above).
2. **See the size** of what migration 13 indexes, to estimate its time:
   - PostgreSQL: `SELECT count(*) FROM conveyor.jobs WHERE state IN ('completed','cancelled','dead');`
     (your schema for `conveyor`).
   - SQLite: the same query without the schema.

   As a rough guide, building an index over a few million rows takes seconds to minutes,
   depending on the disk. Running cleanup first, with the old release, shrinks it.
3. **Check** what will run: `conveyor migrate --status`, then `conveyor migrate --dry-run`.
4. **Run it in a quiet window**, with every `serve` and `worker` stopped (as for every migration),
   using `conveyor migrate`. Then start the new release.
5. **After it, on PostgreSQL**, run `ANALYZE` on the jobs table (`ANALYZE conveyor.jobs;`) so the
   planner has statistics for the new index before the first cleanup passes.

**Rolling back.** The safe way is to **restore the backup** taken before migrating. The old
release refuses a database whose schema is newer than it knows, so the schema must go back too.

If you must keep data written since, the three migrations can be undone by hand, in one
transaction, with every process stopped. This drops the archive, the per-queue retention settings
and the audit details, so **export the archive first** if you need it (`conveyor archive-export`;
only this release can read the file back). Entries with the new audit actions stay in the audit
log, which is append-only; the old release lists them like any other. The SQL below was checked
on SQLite and PGlite: after it the database reports version 12 with 13 to 15 pending, and the new
release migrates it forward again.

SQLite (3.35 or later, which Node 22's `node:sqlite` is):

```sql
BEGIN;
ALTER TABLE audit_log DROP COLUMN details;
DROP TABLE job_archive;
ALTER TABLE queues DROP COLUMN archive;
DROP INDEX idx_jobs_retention;
ALTER TABLE queues DROP COLUMN completed_max_age_ms;
ALTER TABLE queues DROP COLUMN cancelled_max_age_ms;
ALTER TABLE queues DROP COLUMN dead_max_age_ms;
ALTER TABLE queues DROP COLUMN completed_max_count;
ALTER TABLE queues DROP COLUMN cancelled_max_count;
ALTER TABLE queues DROP COLUMN dead_max_count;
DELETE FROM metric_samples WHERE name IN ('conveyor_jobs_deleted_total', 'conveyor_jobs_archived_total',
  'conveyor_jobs_replayed_total', 'conveyor_jobs_purged_total', 'conveyor_archive_purged_total',
  'conveyor_jobs_restored_total', 'conveyor_archive_jobs');
DELETE FROM schema_migrations WHERE version >= 13;
PRAGMA user_version = 12;
COMMIT;
```

PostgreSQL (schema `conveyor`; use yours):

```sql
BEGIN;
ALTER TABLE conveyor.audit_log DROP COLUMN details;
DROP TABLE conveyor.job_archive;
DROP INDEX conveyor.idx_jobs_retention;
ALTER TABLE conveyor.queues DROP COLUMN archive, DROP COLUMN completed_max_age_ms,
  DROP COLUMN cancelled_max_age_ms, DROP COLUMN dead_max_age_ms, DROP COLUMN completed_max_count,
  DROP COLUMN cancelled_max_count, DROP COLUMN dead_max_count;
DELETE FROM conveyor.metric_samples WHERE name IN ('conveyor_jobs_deleted_total', 'conveyor_jobs_archived_total',
  'conveyor_jobs_replayed_total', 'conveyor_jobs_purged_total', 'conveyor_archive_purged_total',
  'conveyor_jobs_restored_total', 'conveyor_archive_jobs');
DELETE FROM conveyor.schema_migrations WHERE version >= 13;
COMMIT;
```

To go back only to 13 or 14, run just the lines of the later migrations, and delete only their
`schema_migrations` rows (and on SQLite set `user_version` to the version you keep).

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
