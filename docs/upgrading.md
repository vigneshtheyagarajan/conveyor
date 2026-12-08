# Upgrading to schema version 17 (tenants, the event log, job tags, bulk actions, tag filters)

This release moves the schema from version 9 (the last released one) to 17. It does this in eight
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | job tags | adds `jobs.tags` (a JSON array, `NOT NULL DEFAULT '[]'`): every existing job gets no tags, through the default, without the table being rewritten (see [tags.md](tags.md)) |
| 14 | job tag indexes | adds ten partial indexes on `jobs`, `idx_jobs_tag_0` to `idx_jobs_tag_9`, one per tag slot, over the jobs that have a tag in that slot, for listing jobs by tag. Each is built over the existing jobs and reads the whole table. After an upgrade from version 9, no job has tags yet, so the indexes start empty |
| 15 | schedule tags | adds `schedules.tags` (a JSON array, `NOT NULL DEFAULT '[]'`), the tags every job of the schedule gets: every existing schedule gets none, through the default, without the table being rewritten |
| 16 | audit details | adds `audit_log.details` (JSON, nullable): a bulk action's filter and counts. Existing entries get none (NULL, no default: the table is not rewritten), and the log stays append-only |
| 17 | webhook tag filters | adds `webhooks.tags` (a JSON array, `NOT NULL DEFAULT '[]'`) and `webhooks.tag_match` (`'all'` or `'any'`, `NOT NULL DEFAULT 'all'`, checked). Every existing webhook gets no tag filter, so it is sent what it was sent before. Constant defaults, so the table is not rewritten. On PostgreSQL the check reads the table once |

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

- Changes to tokens, webhooks, schedules, queue pauses and job tags, and bulk actions, are written to the audit log, which
  keeps 90 days (`CONVEYOR_AUDIT_RETENTION_MS`).
- Events and webhook bodies are unchanged for jobs without tags, which after the upgrade is every
  job. A job given tags later has them in its events (`data.job.tags`, last) and in its webhook
  bodies (`data.tags`, last). A receiver that refuses unknown fields must accept `tags`.
- `/metrics` has five new metric families, `conveyor_bulk_*` (declared even before the first bulk
  call). Their labels are `action`, `outcome` and `reason` only.
- `GET /v1/webhooks` shows `tags` and `tagMatch` for every webhook (`[]` and `"all"` for existing
  ones).
- A job list filter with a queue or job name no job can have (one that doesn't match
  `A-Z a-z 0-9 _ . : -`, 1-128 characters, starting with a letter or digit) is now a 400
  (`invalid queue name`, `invalid job name`) instead of an empty list. The CLI refuses it the same
  way (exit code 1).
- One tenant may have at most `CONVEYOR_STREAM_MAX_PER_TENANT` (50) event streams open in a
  `serve` process. Before, any tenant could take all `CONVEYOR_STREAM_MAX_CONNECTIONS` (100). A
  single-tenant deployment that keeps more than 50 streams open on one process should raise it.
- A suspended tenant's open event streams now end. Before, a stream opened earlier kept sending.
- Bulk actions are limited to `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` (60) calls per tenant and
  process, and a job's tags to 100 changes (see [tags.md](tags.md#abuse-and-limits)).
- `conveyor import` refuses an export whose tags break the rules (an export made by Conveyor never
  has any).
- List cursors in the API are opaque: a client must pass `nextCursor` back unchanged; a raw job
  id is refused. Set `CONVEYOR_CURSOR_SECRET` if several servers share the database.
- Tenant administration (`/v1/tenants`) needs a system token. An upgraded database has none; make
  one with `conveyor tokens create <name> --system` if you need it.

The other changes between 9 and 17 (always-on authentication, webhook address checks, HTTP
hardening) are in the changelog, and affect every deployment.

## Procedure

1. **Back up** the database (the SQLite file, or `pg_dump` of the schema).
2. **Stop every Conveyor process** that uses the database: `serve` and every `worker`. A process
   of the old release can't write to a migrated schema (it doesn't set `tenant_id`, which has no
   default). On PostgreSQL its advisory-lock keys also differ from the new release's, so an old
   and a new process would not coordinate.
3. See what will run, with the new release, without changing anything:

   ```bash
   conveyor migrate --status     # version 9, this release 17; pending: 10 to 17, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 to 17
   ```

4. Migrate: `conveyor migrate`, or let the first process do it (`CONVEYOR_AUTO_MIGRATE`, on by
   default). Each migration runs in one transaction. On SQLite, migration 11 rewrites every row of
   the tables that get the column (not `job_events`). On PostgreSQL, the column is added without
   rewriting the tables, but the job indexes are rebuilt, which blocks writes to `jobs` while it
   runs. Expect it to take a while on large databases. Migration 14 builds ten more indexes on
   `jobs` the same way (in its transaction, so not `CONCURRENTLY`): each build reads the table
   once, and writes to `jobs` wait until it commits.
5. Start the new release's processes.

An export made before the upgrade (schema 9 to 16) can't be imported by this release. Migrate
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
