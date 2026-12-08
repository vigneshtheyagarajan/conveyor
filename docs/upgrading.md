# Upgrading to schema version 15 (tenants, the event log, concurrency groups)

This release moves the schema from version 9 (the last released one) to 15. It does this in six
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | concurrency groups | adds `jobs.concurrency_key` (empty for existing rows: no job is in a group), the partial index `idx_jobs_group_active` of active jobs that have a key, and the empty `group_limits` table (per tenant, queue and key; its tenant is required, never empty and never changed, like the tables of 11). See [concurrency-groups.md](concurrency-groups.md) |
| 14 | audit details | adds `audit_log.detail` (empty for existing entries): the values an audited change changed, as JSON (a group limit's key, and its limit before and after). No row is rewritten or updated |
| 15 | schedule keys and held jobs | adds `schedules.concurrency_key` (empty for existing schedules: their jobs get no key) and the partial index `idx_jobs_group_waiting` of waiting jobs that have a key (for the held-back view) |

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
- No existing job has a concurrency key and no group has a limit, so claims are as before (see
  concurrency-groups.md for what changes once they do).

What is new, even for a single tenant:

- Changes to tokens, webhooks, schedules, queue pauses and concurrency group limits are written to
  the audit log (group limits with their values before and after), which
  keeps 90 days (`CONVEYOR_AUDIT_RETENTION_MS`).
- List cursors in the API are opaque: a client must pass `nextCursor` back unchanged; a raw job
  id is refused. Set `CONVEYOR_CURSOR_SECRET` if several servers share the database.
- A job webhook body's `data`, and a job event's snapshot (`GET /v1/events`), get a
  `concurrencyKey` field for a job that has a key. A job without one, which is every job until you
  use keys, gets exactly the body it had before.
- `/metrics` has `conveyor_group_jobs`, `conveyor_group_limit` and
  `conveyor_group_metrics_truncated` once a group has a limit (none before), at most 50 groups per
  tenant (`CONVEYOR_METRICS_MAX_GROUPS`, `0` for none). New route `GET /v1/jobs/:id/explain` and
  CLI command `conveyor explain <id>`. None of these needs a migration.
- Tenant administration (`/v1/tenants`) needs a system token. An upgraded database has none; make
  one with `conveyor tokens create <name> --system` if you need it.

### A group's `maxActive` is now `limit`

If you used concurrency groups from a pre-release build, the group's limit was called `maxActive`.
It is `limit` everywhere now. No migration: the stored limits are unchanged (the column keeps its
first name, `max_active`), and so are stored events.

| Where | Before | Now | Old name still works? |
| --- | --- | --- | --- |
| `PUT /v1/queues/:name/group-limit` body | `{"maxActive": n}` | `{"limit": n}` | Yes, until the next minor release. The response then has the header `conveyor-deprecation: maxActive is deprecated: send "limit" ...`. Both names with the same value are accepted; with different values the request is refused (`400`, `limit (2) and maxActive (3) differ: send only limit ...`). Errors about an invalid `maxActive` name `maxActive` |
| group limit responses (`GET`/`PUT` of a limit, `GET /v1/group-limits`), `GET /v1/queues/:name/held` groups | `maxActive` | `limit` | No: read `limit` |
| `group.limit_set` / `group.limit_removed` data (webhooks, `GET /v1/events`) | `maxActive`, `previousMaxActive` | `limit`, `previousLimit` | No: read the new names. Events already in the log are read in the new shape too (nothing to replay differently). A webhook delivery made before the upgrade keeps its body when retried or redelivered |
| `/metrics` | `conveyor_group_max_active{queue,key}` | `conveyor_group_limit{queue,key}` | Yes: both are emitted, with the same values, for this release; `conveyor_group_max_active` is removed in the next one. Move dashboards and alerts now |
| `GET /v1/jobs/:id/explain` `group_full` details | `maxActive` | `limit` | No |
| CLI | `group-limit-set <q> <key> <max>`; `MAXACTIVE` column; `--json` `maxActive` | `<limit>`; `LIMIT` column; `limit` | The command line is unchanged (the limit is positional); scripts that parse the table header or the JSON must read the new name. The audit detail reads `limit 2 -> 5` |
| TypeScript | `GroupLimit.maxActive`, `HeldGroup.maxActive`, `GroupGauge.maxActive` | `.limit` | No (the argument of `setGroupLimit` is positional and unchanged) |

The other changes between 9 and 15 (always-on authentication, webhook address checks, HTTP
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
   runs. Migrations 13 and 15 add their columns without rewriting `jobs` or `schedules` on either
   backend, and each builds one partial index, which reads `jobs` once (on PostgreSQL, blocking
   writes to it meanwhile). Expect
   it to take a while on large databases.
5. Start the new release's processes.

An export made before the upgrade (schema 9 to 14) can't be imported by this release. Migrate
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
