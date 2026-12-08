# Upgrading to schema version 19 (tenants, the event log, the worker registry)

This release moves the schema from version 9 (the last released one) to 19. It does this in ten
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | worker registry and job labels | adds `workers` (empty; keyed by tenant and worker id) and `jobs.required_labels` (NULL for every existing job: it requires no labels and is claimed as before). On SQLite it also rebuilds the claim index `idx_jobs_claim` with the new column last, which reads the whole `jobs` table once; on PostgreSQL the column is added without rewriting the table and no index changes |
| 14 | stale worker indexes | adds two partial indexes for the stale sweep: `idx_workers_heartbeat` (workers not yet stale, by heartbeat) and `idx_jobs_worker` (running jobs by worker). Building `idx_jobs_worker` reads `jobs` once (on PostgreSQL it blocks writes to `jobs` meanwhile); it holds only running jobs |
| 15 | worker drain and unroutable jobs | lets a worker be `left` (drained) and adds `workers.drain_deadline`: on SQLite the `workers` table is rebuilt (it is small), on PostgreSQL its state check is replaced in place; recreates `idx_workers_heartbeat` for active and draining workers only; adds `idx_jobs_labelled` (waiting jobs that require labels), which reads `jobs` once to build (on PostgreSQL blocking writes to it meanwhile) |
| 16 | worker details | adds `workers.name`, `version`, `host` and `concurrency` (what a worker says about itself when it registers; empty for existing rows); no rewrite |
| 17 | worker quotas | adds `tenants.max_workers` and `max_labels_per_job` (null for every tenant: the deployment's defaults apply); no rewrite |
| 18 | worker retention indexes | adds two partial indexes on `workers` (active workers; stale and left ones by state and age); small, as `workers` is |
| 19 | worker list index | adds `idx_workers_state` on `workers` (tenant, state, id), for the worker list by state; small |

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

And from the worker registry (13-19), nothing changes until a worker registers:

- Every existing job requires no labels, and is claimed by any worker as before, at the same cost
  (the same statements, and on PostgreSQL the same rows read: see "Bounded work" in
  [operations.md](operations.md)).
- A worker that doesn't register (the built-in worker without `--name` or `--label`; an HTTP worker
  that never calls `POST /v1/workers`) claims as before. No quota limits workers or labels unless
  set (`CONVEYOR_MAX_WORKERS` is 0, unlimited; `CONVEYOR_MAX_LABELS_PER_JOB` 32).
- The maintenance loop of `serve` and `worker` also sweeps the registry (stale workers, finished
  drains) and removes old stale and left workers (`CONVEYOR_WORKER_RETENTION_MS`, 7 days): with no
  registered worker, there is nothing to do.
- New events (`worker.*`, `job.released`) appear in the event log only once workers register. A
  webhook subscribed to `*` receives them then.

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
   conveyor migrate --status     # version 9, this release 19; pending: 10 to 19, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 to 19
   ```

4. Migrate: `conveyor migrate`, or let the first process do it (`CONVEYOR_AUTO_MIGRATE`, on by
   default). Each migration runs in one transaction. On SQLite, migration 11 rewrites every row of
   the tables that get the column (not `job_events`). On PostgreSQL, the column is added without
   rewriting the tables, but the job indexes are rebuilt, which blocks writes to `jobs` while it
   runs. Migrations 13 (SQLite: the claim index is rebuilt), 14 and 15 (each builds a partial index
   of `jobs`) read `jobs` once more; 16 to 19 touch only `tenants` and `workers`. Expect it to take
   a while on large databases.
5. Start the new release's processes.

An export made before the upgrade (schema 9 to 18) can't be imported by this release. Migrate
the SQLite database, then export it again.

## Rolling back

There are no down migrations. To go back to the previous release after migrating:

1. Stop every process of this release.
2. Restore the backup taken before migrating (the SQLite file, or the `pg_dump` of the schema).
   Everything written since is lost: jobs enqueued, run or changed, and the registry.
3. Start the previous release's processes.

Don't run the previous release on the migrated database (see step 2 of the procedure: it can't
write to it correctly), and don't remove this release's migrations by hand (`DROP TABLE workers`,
deleting rows of `schema_migrations`): the recorded history would no longer match the schema. An
export of the migrated database can't help either: `conveyor import` takes only an export of its
own schema version.

Going back from a later build of this release to an earlier one is the same. The migration runner
refuses a database a newer build migrated (a database at 19 is refused by a build that ends at 18,
with an error naming the version), so the only way back is the backup.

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

Migrations 13 to 19 (the worker registry) are checked the same way. They were written during the
development of this release, and some were changed before it: a database migrated by an earlier
development build whose recorded checksum differs from this table is refused ("migration N (...)
was changed after it was applied") by every process, and must be recreated as above (SQLite: delete
the file or restore a copy from before; PostgreSQL: drop the schema). `conveyor migrate --status`
shows the recorded and expected checksums.

| Version | SQLite checksum | PostgreSQL checksum |
| --- | --- | --- |
| 13 | `35003c662a6b4fc7b6f727bd408f5e682ae976d305f64d6ce170fa79ae5cdd6c` | `f284d38ea0b8aa94ccc65e9731f94911fe60d352f0ea4feaea2ca4db4dfce742` |
| 14 | `7b0247c80dd33af4606b080f1a758022316c40ac5e72bed806f2976b53f45c33` | `896a05746ae8aaaa1f05dd207a7e052a2d2e5cb767ad2b6c75ddb9052110e2e1` |
| 15 | `0c5afbee54a1475d3c0ad498215591218b747af29065b418c4f0335e3aaacba1` | `6f5e93e1b9a494cdc5b15b40bcd91c8e2373265331becb7f714a994a8d32443d` |
| 16 | `3e24576f79b7174c9e5d3c938b666cf4d696285d2a4549bd57ce8cf73a24f3f9` | `025eea8709d790fc8af04915d54b306cde4dc8ef03a8d2a328392602077f844d` |
| 17 | `32a8a841c805db44ab8bce66b8338abc2f952107ba612701fd92cf98d6499d85` | `e95db05a4f119bfe48fd23f27b4ac7f35b8c88aedb7e81e1004ef10646344c1e` |
| 18 | `7387bfd5257dab9ac5768727acfa00019d1339673a9a4b0b0de1c8e7ab6ba704` | `9931108ea7a3c64827d27b0045019b0aa9c1cc60bf6973f98ccd9e3398ae7779` |
| 19 | `3c4219b3fcec6ea1103d6c85ae027a29f70cd59f3bed2f3f4ae0a0da5ec7d799` | `7fbd1330565946a6a1d0dc68b5d7386127a101d4ef6039c8ddab89195b4d43e6` |

A development database at 18 whose 13 to 18 match only needs migration 19, which
`conveyor migrate` applies.
