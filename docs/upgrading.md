# Upgrading to schema version 17 (fair claiming: rate limits, groups, aging)

This release adds five migrations after version 12, on both SQLite and PostgreSQL. What they are
for, and every setting they store, is in [fairness.md](fairness.md).

| Version | Name | What it does | On a large `jobs` table |
| --- | --- | --- | --- |
| 13 | rate limit buckets | adds `rate_limit_buckets` (one row per tenant and rate-limited queue; empty) | quick |
| 14 | job groups | adds `jobs.group_key` (`''`: no group) and `job_groups` (the group turns; empty); rebuilds `idx_jobs_claim` with `group_key` in it | **slow**: the index is rebuilt from every job (PostgreSQL: every waiting job, after reading the table). SQLite: writes wait until it is done (readers go on). PostgreSQL: dropping the old index locks `jobs` for reads and writes until the migration commits |
| 15 | per-group limits | adds `queues.group_concurrency`, `group_rate_limit_max`, `group_rate_limit_interval_ms` (0: none) and `job_groups.served_at`, `tokens`, `refilled_at`; PostgreSQL also builds `idx_jobs_group_active` (running grouped jobs only) | quick on SQLite; PostgreSQL reads the whole table once to build the (small) index, and writes to `jobs` wait meanwhile |
| 16 | priority aging | adds `queues.aging_ms` (0: off) | quick |
| 17 | audited queue changes | adds `audit_log.changes` (NULL on every existing entry) | quick |

New columns get a constant default, so neither backend rewrites the table to add them (SQLite
edits the schema; PostgreSQL 11 and later stores the default). Each migration runs in one
transaction. Nothing changes for existing jobs and queues: every job has no group, no queue has
a rate limit bucket, per-group limit or aging until one is set, and claims are as before.

## Procedure

1. **Back up** the database (the SQLite file, or `pg_dump -n <schema>`).
2. **Stop every Conveyor process** (`serve` and every `worker`). A version 12 release refuses a
   version 17 database ("newer than this version of Conveyor supports"), so old and new processes
   can't run side by side anyway. An old process that is still running when the migration commits
   would keep claiming without the new limits.
3. See what will run: `conveyor migrate --status` (version 12, pending 13 to 17, with their
   checksums, below) and `conveyor migrate --dry-run` (their SQL).
4. Migrate explicitly, in a maintenance window sized for migration 14: `conveyor migrate`. (With
   `CONVEYOR_AUTO_MIGRATE` on, the first process to start would do it, while the others wait.)
   To size the window, time the index rebuild on a copy: it takes about as long as `REINDEX` of
   `idx_jobs_claim`.
5. Start the new release's processes. Set fairness settings as needed (`conveyor queue-set`, `PUT
   /v1/queues/:name`, or `conveyor queues-import` from another database).

| Migration | SQLite checksum | PostgreSQL checksum |
| --- | --- | --- |
| 13 | `5b6121b6725747760b83ea6721fb06a83e8c1bb537ebc8ce6e7f38099170e7d1` | `4174896cd5c7e6922809ca435a3edca3792e0db65c1ad562716229b48960b4ac` |
| 14 | `4787f04fb38c839ec0dadd9d703fe1749b0ef6dee8a6dd17c42e59f92d15917c` | `78a0c01b1867d957497c507c06f4697df238ea204d3fe2be795df58a38cc473d` |
| 15 | `77e8b17edb2a38275aa13d255e10a4b0293814652ba23a6d0de219d1186715c8` | `68d5fd432957ad3886777ffdbbfee3277637839291ccd6e654ced6d33701dc3e` |
| 16 | `f9133ed7f38f0085dae3fee730c3e43e72b7907287456232534dc9e2e0911ebf` | `496c361b573e674884d3a1a7f5a709e82d0fcfb40d905efe25ecb4f08589a8ed` |
| 17 | `7524b351172fdc17028a6dda0a033105e13328eef6eb8a5037fb24dd87999a9b` | `fe9f4cf8ebd7f677ff072aaceb4bf46667f1e039a8afd0b9974fed890e367a8d` |

A whole-database export (`conveyor export`) is of one schema version: export a version 17 database
to import it into a version 17 schema.

## Rolling back

To go back to the version 12 release after migrating (better: restore the backup from step 1, if
nothing that matters happened since):

1. Stop every Conveyor process, and back up the database as it is now.
2. Run the rollback script of your backend, which undoes 17, 16, 15, 14 and 13 in one
   transaction (all of it, or nothing) and records the database as version 12:
   - SQLite: `sqlite3 conveyor.db < scripts/rollback/17-to-12.sqlite.sql`
   - PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/17-to-12.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
     (with your schema's name; quoted, `"My-Schema"`, if it needs quotes).
3. Start the version 12 release.

What is lost: each job's group, every rate-limit bucket, per-group limit and aging setting, the
group turns, the `changes` of `queue.update` audit entries, and the fairness metrics. Everything
version 12 has is kept: jobs (their states, leases and history), queues (pause, concurrency, rate
limit settings), schedules, webhooks, tokens, tenants, the rest of the audit log and the event log.
On SQLite, dropping `jobs.group_key` rewrites the jobs table (as slow as migration 14); on
PostgreSQL the columns are dropped at once, and `idx_jobs_claim` is rebuilt from the waiting jobs.

`test/integration/rollback.test.ts` runs both scripts (SQLite, PGlite and a PostgreSQL server) on a
version 17 database with data in every new table and column, checks that the schema then matches a
fresh version 12 database exactly (tables, columns, indexes, constraints, triggers), that the jobs
and queue settings are still there, and that `conveyor migrate` takes it to version 17 again.

# Upgrading to schema version 12 (tenants, the event log)

This release moves the schema from version 9 (the last released one) to 17. It does this in eight
migrations, on both SQLite and PostgreSQL:

| Version | Name | What it does |
| --- | --- | --- |
| 10 | token expiry and rotation, webhook secret rotation | adds `api_tokens.expires_at` and `replaced_by`, and `webhooks.previous_secret` and `previous_secret_expires_at` (all empty for existing rows) |
| 11 | tenants | adds the `tenants` table with one row, `default`; gives `jobs`, `job_dependencies`, `queues`, `schedules`, `webhooks`, `flow_events` and `api_tokens` a `tenant_id`, set to `default` on every existing row; adds `system_tokens` and `audit_log` (both empty) and `audit_retention`; adds guards (triggers) against changing a row's tenant, an empty tenant, a dependency edge across tenants, and updating or deleting audit entries other than by retention; rebuilds the job indexes with the tenant first; adds the quota and usage indexes |
| 12 | the event log | adds `events` (every change of a job, flow, queue or schedule, with its tenant: never empty, never changed), `event_sequence`, `event_consumers` (keyed by tenant and name) and `metric_samples` (per tenant); adds `jobs.traceparent` and the webhook delivery columns that make deliveries leased and fenced; and copies the flow verdicts no dispatcher had delivered into the log (as events of their flow's tenant), marks them dispatched and drops the index that found them. An existing webhook gets its consumer from the first dispatcher that runs, starting at the oldest event |
| 13 | queue hours | adds `queues.hours` (NULL, no hours, for every existing queue). Changes only the catalog: no row is rewritten |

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
   conveyor migrate --status     # version 9, this release 12; pending: 10 to 12, with their checksums
   conveyor migrate --dry-run    # the SQL of migrations 10 to 12
   ```

4. Migrate: `conveyor migrate`, or let the first process do it (`CONVEYOR_AUTO_MIGRATE`, on by
   default). Each migration runs in one transaction. On SQLite, migration 11 rewrites every row of
   the tables that get the column (not `job_events`). On PostgreSQL, the column is added without
   rewriting the tables, but the job indexes are rebuilt, which blocks writes to `jobs` while it
   runs. Expect it to take a while on large databases. Migration 14 builds ten more indexes on
   `jobs` the same way (in its transaction, so not `CONCURRENTLY`): each build reads the table
   once, and writes to `jobs` wait until it commits.
5. Start the new release's processes.

An export made before the upgrade (schema 9 to 11) can't be imported by this release. Migrate
the SQLite database, then export it again.

## Rolling back

There are no down migrations. To go back to the previous release after migrating:

1. Stop every process of this release.
2. Restore the backup taken before migrating (the SQLite file, or the `pg_dump` of the schema).
   Everything written since is lost: jobs enqueued, run or changed.
3. Start the previous release's processes.

Don't run the previous release on the migrated database (see step 2 of the procedure: it can't
write to it correctly), and don't remove this release's migrations by hand (deleting rows of `schema_migrations`): the recorded history would no longer match the schema. An
export of the migrated database can't help either: `conveyor import` takes only an export of its
own schema version.

Going back from a later build of this release to an earlier one is the same. The migration runner
refuses a database a newer build migrated (a database at 12 is refused by a build that ends at 11,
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

## The retention migrations (18, 19, 20)

They add per-queue retention, the job archive and audit details (docs/retention.md). All three
only **add**: no existing row changes, and no existing behaviour changes until a queue sets its
own limits or turns the archive on. Dead jobs are still kept, and completed and cancelled jobs
still go after `CONVEYOR_RETENTION_MS`.

| Version | What it does | Slow on a large database? |
| --- | --- | --- |
| 18 per-queue retention | six nullable columns on `queues`; the partial index `idx_jobs_retention (tenant_id, queue, state, finished_at, id)` on finished jobs | **Yes, the index.** It is built over every completed, cancelled and dead job. On PostgreSQL it is a plain `CREATE INDEX` (migrations run in a transaction, where `CONCURRENTLY` isn't allowed), and **writes to `jobs` wait until it is built**: enqueues, claims and completions all stop. On SQLite the migration holds the write lock while it builds. The columns are instant on both. |
| 19 job archive | `queues.archive` (0/1, default 0); the empty `job_archive` table, its tenant guards and its index | No: a column with a constant default (instant on PostgreSQL 11+) and an empty table. |
| 20 audit details | the nullable `audit_log.details` | No: a nullable column, instant on both. |

**What to run first:**
1. **Back up** the database (see the procedure above).
2. **See the size** of what migration 18 indexes, to estimate its time:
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
on SQLite and PGlite: after it the database reports version 17 with 18 to 20 pending, and the new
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
DELETE FROM schema_migrations WHERE version >= 18;
PRAGMA user_version = 17;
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
DELETE FROM conveyor.schema_migrations WHERE version >= 18;
COMMIT;
```

To go back only to 18 or 19, run just the lines of the later migrations, and delete only their
`schema_migrations` rows (and on SQLite set `user_version` to the version you keep).

## Migration 21 (batches)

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
- adds `job_archive.batch_id` (NULL), so an archived job keeps its batch when it is restored;
- adds the indexes of a batch's jobs, of open batches (quotas) and of finished batches (retention).

Nothing existing changes: no job is in a batch, and no batch exists until one is created. The
creation of the index of a batch's jobs reads the whole `jobs` table once (it is partial, so it is
small), while the migration holds its lock: expect a short pause on a large database.

**Databases migrated with an earlier build of 21.** Migration 21 changed during development (the
callback, the cancel time, the quota columns, the indexes). A database that applied an earlier
build has a different migration 21 recorded, and every process of this release refuses it, with
"migration 21 (batches) was changed after it was applied"; `conveyor migrate --status` shows it as
`CHANGED`. These are development databases only. Recreate them as for migration 11 above (SQLite:
delete the file, or restore a copy from before migration 21, and migrate; PostgreSQL:
`DROP SCHEMA ... CASCADE`, or restore a dump, and migrate). Exporting one doesn't help: its tables
don't match this release's.

| Backend | Migration 21 checksum (this release) |
| --- | --- |
| SQLite | `1eb6afcbfed6bc691e5673695b9cc0d41a50d34022cf5fc817bf967f4428577c` |
| PostgreSQL | `8a1ca93b966ec234dd9fc74774d5d66d357a75dfe7185e51d50aba76d71f5713` |

**Rolling back.** With every process stopped and a backup taken, run the script of your backend, which
undoes migration 21 in one transaction (all of it, or nothing) and records the database as version 20:

- SQLite: `sqlite3 conveyor.db < scripts/rollback/21-to-20.sqlite.sql`
- PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/21-to-20.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
  (with your schema's name).

It loses the batches (counts, outcomes, callbacks), each job's batch (the jobs stay), the tenants'
batch quotas and the batch metrics; `batch.*` entries stay in the audit log and the event log as
history. Restoring the backup taken before the migration is still better, if nothing that matters
happened since. `test/integration/rollback.test.ts` runs the script together with the retention
and fairness ones, and checks the schema against a fresh older one.


## The worker registry migrations (22 to 28)

They add the worker registry and label routing, and the claim rules that use them. All of them
only **add**: no existing row changes, and no job is claimed differently until a worker registers
or a job requires a label.

| Version | Name | What it does |
| --- | --- | --- |
| 22 | worker registry and job labels | adds `workers` (empty; keyed by tenant and worker id) and `jobs.required_labels` (NULL for every existing job: it requires no labels and is claimed as before). On SQLite it also rebuilds the claim index `idx_jobs_claim` with the new column last, which reads the whole `jobs` table once; on PostgreSQL the column is added without rewriting the table and no index changes |
| 23 | stale worker indexes | adds two partial indexes for the stale sweep: `idx_workers_heartbeat` (workers not yet stale, by heartbeat) and `idx_jobs_worker` (running jobs by worker). Building `idx_jobs_worker` reads `jobs` once (on PostgreSQL it blocks writes to `jobs` meanwhile); it holds only running jobs |
| 24 | worker drain and unroutable jobs | lets a worker be `left` (drained) and adds `workers.drain_deadline`: on SQLite the `workers` table is rebuilt (it is small), on PostgreSQL its state check is replaced in place; recreates `idx_workers_heartbeat` for active and draining workers only; adds `idx_jobs_labelled` (waiting jobs that require labels), which reads `jobs` once to build (on PostgreSQL blocking writes to it meanwhile) |
| 25 | worker details | adds `workers.name`, `version`, `host` and `concurrency` (what a worker says about itself when it registers; empty for existing rows); no rewrite |
| 26 | worker quotas | adds `tenants.max_workers` and `max_labels_per_job` (null for every tenant: the deployment's defaults apply); no rewrite |
| 27 | worker retention indexes | adds two partial indexes on `workers` (active workers; stale and left ones by state and age); small, as `workers` is |
| 28 | worker list index | adds `idx_workers_state` on `workers` (tenant, state, id), for the worker list by state; small |

And from the worker registry (22 to 28), nothing changes until a worker registers:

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

Migration 22 also rebuilds `idx_jobs_claim` (it gains `required_labels`, after the group key the
fairness claim added), which on SQLite and PostgreSQL reads `jobs` once; 23 and 24 each build a
partial index of `jobs`; 25 to 28 touch only `tenants` and `workers`. Expect a pause on a large
database, as for the migrations above. Migration 22 gives `job_archive` a
`required_labels` column (NULL), so an archived job keeps its labels when it is restored.

**Rolling back.** With every process stopped and a backup taken, run the script of your backend,
which undoes migrations 22 to 28 in one transaction (all of it, or nothing) and records the
database as version 21:

- SQLite: `sqlite3 conveyor.db < scripts/rollback/28-to-21.sqlite.sql`
- PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/28-to-21.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
  (with your schema's name).

It loses the registry (every worker row), the labels jobs and archived jobs require (the jobs stay,
and are then claimed by any worker), the tenants' worker and label quotas and the worker metrics;
`worker.*` entries stay in the audit log and the event log as history. Restoring the backup taken
before the migration is still better, if nothing that matters happened since.
`test/integration/rollback.test.ts` runs the script together with the batch, retention and fairness
ones (a worker and a labelled job included), and checks the schema against a fresh version 12.

**Databases migrated with an earlier build.** Migrations 22 to 28 were written during development
and some were changed before release: a database migrated by an earlier build whose recorded
checksum differs from this table is refused ("migration N (...) was changed after it was applied")
by every process, and must be recreated (SQLite: delete the file or restore a copy from before;
PostgreSQL: drop the schema). `conveyor migrate --status` shows the recorded and expected checksums.

| Version | SQLite checksum | PostgreSQL checksum |
| --- | --- | --- |
| 22 | `44b2ad203e1a0fab7cb8134c22f887e9750c01ac7bf1bad9ad30b64f79a5a7aa` | `209c14509acf3e787597f39076555bb55e7f5c32ba33737a81416047d8b0e2d6` |
| 23 | `7b0247c80dd33af4606b080f1a758022316c40ac5e72bed806f2976b53f45c33` | `896a05746ae8aaaa1f05dd207a7e052a2d2e5cb767ad2b6c75ddb9052110e2e1` |
| 24 | `0c5afbee54a1475d3c0ad498215591218b747af29065b418c4f0335e3aaacba1` | `6f5e93e1b9a494cdc5b15b40bcd91c8e2373265331becb7f714a994a8d32443d` |
| 25 | `3e24576f79b7174c9e5d3c938b666cf4d696285d2a4549bd57ce8cf73a24f3f9` | `025eea8709d790fc8af04915d54b306cde4dc8ef03a8d2a328392602077f844d` |
| 26 | `32a8a841c805db44ab8bce66b8338abc2f952107ba612701fd92cf98d6499d85` | `e95db05a4f119bfe48fd23f27b4ac7f35b8c88aedb7e81e1004ef10646344c1e` |
| 27 | `7387bfd5257dab9ac5768727acfa00019d1339673a9a4b0b0de1c8e7ab6ba704` | `9931108ea7a3c64827d27b0045019b0aa9c1cc60bf6973f98ccd9e3398ae7779` |
| 28 | `3c4219b3fcec6ea1103d6c85ae027a29f70cd59f3bed2f3f4ae0a0da5ec7d799` | `7fbd1330565946a6a1d0dc68b5d7386127a101d4ef6039c8ddab89195b4d43e6` |

A development database at 27 whose 22 to 27 match only needs migration 28, which `conveyor migrate`
applies.

## Migration 29 (job deadlines)

Migration 29 ("job deadlines", after the worker registry's 22 to 28) is one transaction on both
backends. It only **adds** (and widens two indexes): no existing row changes, and nothing expires on
its own after the upgrade, since existing jobs and queues have no deadline.

| Change | For |
| --- | --- |
| `jobs.expires_at` (the deadline, ms) and `jobs.expire_after_ms` (a relative deadline's duration) | every job; NULL (no deadline) for existing ones |
| `queues.default_expire_after_ms`, NOT NULL DEFAULT 0 | a queue's default deadline; 0 (none) for existing ones |
| `batches.jobs_expired`, NOT NULL DEFAULT 0 | the batches' count of expired jobs; 0 for existing ones |
| index `idx_jobs_expiring` (`tenant_id, expires_at, id` where waiting or delayed with a deadline) | the expiry sweep, the overdue gauge, usage; starts empty |
| index `idx_jobs_expired` (`tenant_id` where expired) | usage; starts empty |
| indexes `idx_jobs_finished` and `idx_jobs_retention` recreated to cover `expired` too | the janitor: it deletes expired jobs like cancelled ones |

Every API body, CLI output, webhook body and stream event of a job without a deadline is as before
(a batch's `counts` now has `expired`, 0 for existing batches). The new columns are added without
rewriting a row; the two recreated indexes are built by reading `jobs` once (they hold what they held
before), and the two new ones start empty. On a very large `jobs` table, run `conveyor migrate` at a
quiet time: writes to `jobs` wait while it runs. One cost to know about: the claim now checks a job's
deadline on the row itself, so its pick reads each candidate job's row, not only the claim index
(docs/architecture.md, "Expiry").

An export made before the upgrade (schema 28 or earlier) can't be imported by this release:
migrate, then export again.

Checksums of migration 29 as this release has it (`conveyor migrate --status` shows the one a
database recorded; a different one means a development build of the migration was applied, and the
database must be recreated or rolled back below):

| Backend | Migration 29 checksum (this release) |
| --- | --- |
| SQLite | `7446b8c671504ea3955d0e512382942e3b2c4462e04be90ed9d790da3952deac` |
| PostgreSQL | `08a70d6e204fa868630a27747fbaa57858f1bf6c18ca5212e427c504c0dc6a47` |

**Rolling back to schema version 28.** The release before this one refuses a database at version 29
("newer than this version of Conveyor supports"). Restoring a backup from before the upgrade is the
simplest way back. Otherwise stop every Conveyor process and run the script of your backend, in one
transaction (all of it, or nothing):

- SQLite: `sqlite3 conveyor.db < scripts/rollback/29-to-28.sqlite.sql`
- PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/29-to-28.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
  (with your schema's name; quoted, `"My-Schema"`, if it needs quotes).

It turns expired jobs into cancelled ones (version 28 has no `expired` state; a batch's expired jobs
are counted as cancelled) and drops what migration 29 added, restoring the two indexes. Lost:
every job's deadline and the queues' default deadlines. The `job.expired` events already in the
event log stay (version 28 doesn't deliver them), and so do the `job.deadline` audit entries.
`test/integration/rollback.test.ts` runs this script together with the older ones, on SQLite, PGlite
and (with `CONVEYOR_TEST_DATABASE_URL`) a PostgreSQL server, and checks that the schema then matches
a fresh version 12 database exactly.

## The concurrency group migrations (30, 31)

This release adds two migrations after version 29, on both SQLite and PostgreSQL. What the feature
does, and what it costs, is in [concurrency-groups.md](concurrency-groups.md).

| Version | Name | What it does |
| --- | --- | --- |
| 30 | concurrency groups | adds `jobs.concurrency_key` (empty for existing rows: no job is in a group), the partial index `idx_jobs_concurrency_active` of active jobs that have a key, and the empty `group_limits` table (per tenant, queue and key; its tenant is required, never empty and never changed, like the tables of 11) |
| 31 | schedule keys and held jobs | adds `schedules.concurrency_key` (empty for existing schedules: their jobs get no key) and the partial index `idx_jobs_concurrency_waiting` of waiting jobs that have a key (for the held-back view) |

Both columns are nullable without a default, so neither backend rewrites `jobs` or `schedules`. Each
migration builds one partial index, which reads `jobs` once (on PostgreSQL, blocking writes to it
meanwhile): expect it to take a while on a large table.

**What changes for an existing deployment.** Nothing, until a job is enqueued with a
`concurrencyKey` or a limit is set: no existing job has a key and no group has a limit, so claims
are as before. New, even without using it:

- A job webhook body's `data`, and a job event's snapshot (`GET /v1/events`), get a
  `concurrencyKey` field for a job that has a key. A job without one, which is every job until you
  use keys, gets exactly the body it had before.
- `/metrics` has `conveyor_group_jobs`, `conveyor_group_limit` and
  `conveyor_group_metrics_truncated` once a group has a limit (none before), at most 50 groups per
  tenant (`CONVEYOR_METRICS_MAX_GROUPS`, `0` for none). New route `GET /v1/jobs/:id/explain` and CLI
  command `conveyor explain <id>`. None of these needs a migration.
- Webhooks can subscribe to `group.limit_set` and `group.limit_removed`; a limit's change is
  written to the audit log as `group_limit.set` or `group_limit.delete`, with `details` (the key and
  the limit before and after).
- On PostgreSQL a queue with at least one group limit is claimed under its exclusive queue lock, as
  a queue with a concurrency limit is. Queues without group limits claim as before.

An export made before the upgrade (schema 29 or earlier) can't be imported by this release: migrate,
then export again.

### A group's `maxActive` is now `limit`

If you used concurrency groups from a pre-release build, the group's limit was called `maxActive`.
It is `limit` everywhere now. No migration: the stored limits are unchanged (the column keeps its
first name, `max_active`), and so are stored events.

| Where | Before | Now | Old name still works? |
| --- | --- | --- | --- |
| `PUT /v1/queues/:name/group-limit` body | `{"maxActive": n}` | `{"limit": n}` | Yes, until the next minor release. The response then has the header `conveyor-deprecation`. Both names with the same value are accepted; different values are a 400 |
| group limit responses (`GET`/`PUT` of a limit, `GET /v1/group-limits`), `GET /v1/queues/:name/held` groups | `maxActive` | `limit` | No: read `limit` |
| `group.limit_set` / `group.limit_removed` data (webhooks, `GET /v1/events`) | `maxActive`, `previousMaxActive` | `limit`, `previousLimit` | No: read the new names. Events already in the log are read in the new shape too |
| `/metrics` | `conveyor_group_max_active{queue,key}` | `conveyor_group_limit{queue,key}` | Yes: both are emitted, with the same values, for this release; `conveyor_group_max_active` is removed in the next one. Move dashboards and alerts now |
| `GET /v1/jobs/:id/explain` `group_full` details | `maxActive` | `limit` | No |
| CLI | `group-limit-set <q> <key> <max>`; `MAXACTIVE` column; `--json` `maxActive` | `<limit>`; `LIMIT` column; `limit` | The command line is unchanged (the limit is positional); scripts that parse the table header or the JSON must read the new name |
| TypeScript | `GroupLimit.maxActive`, `HeldGroup.maxActive`, `GroupGauge.maxActive` | `.limit` | No (the argument of `setGroupLimit` is positional and unchanged) |

Checksums of migrations 30 and 31 as this release has them (`conveyor migrate --status` shows the
ones a database recorded; a different one means a development build of the migration was applied,
and the database must be recreated or rolled back below):

| Backend | Migration 30 checksum | Migration 31 checksum |
| --- | --- | --- |
| SQLite | `255a12baa678b349257eaaae2225ec720aa0380bf2a7bc4bd2b75abb80f6deb4` | `691232aeafb77c697be0e876f41b4ec650269da6e06f6be2cf58745246c9ca4e` |
| PostgreSQL | `897aed7ce7652472fa2438284b1dde44ed5948b6c6f235128e4caee6b49911fd` | `eecce4f5b217cde45ef96e71df8e6df6b5f78496a63208c34dff024e48a3eea6` |

**Rolling back to schema version 29.** The release before this one refuses a database at version 31
("newer than this version of Conveyor supports"). Restoring a backup from before the upgrade is the
simplest way back. Otherwise stop every Conveyor process and run the script of your backend, in one
transaction (all of it, or nothing):

- SQLite: `sqlite3 conveyor.db < scripts/rollback/31-to-29.sqlite.sql`
- PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/31-to-29.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
  (with your schema's name; quoted, `"My-Schema"`, if it needs quotes).

It drops what migrations 30 and 31 added. Lost: every group's limit, and every job's and schedule's
concurrency key. The `group.limit_set` and `group.limit_removed` events already in the event log
stay (version 29 doesn't deliver them), and so do the `group_limit.*` audit entries.
`test/integration/rollback.test.ts` runs this script together with the older ones, on SQLite, PGlite
and (with `CONVEYOR_TEST_DATABASE_URL`) a PostgreSQL server, and checks that the schema then matches
a fresh version 12 database exactly.

## The tag migrations (32 to 36)

This release adds five migrations after version 31, on both SQLite and PostgreSQL. The feature (job
and schedule tags, tag filters, bulk actions) is in [tags.md](tags.md).

| Version | Name | What it does |
| --- | --- | --- |
| 32 | job tags | adds `jobs.tags` (a JSON array, `NOT NULL DEFAULT '[]'`): every existing job gets no tags, through the default, without the table being rewritten |
| 33 | job tag indexes | adds ten partial indexes on `jobs`, `idx_jobs_tag_0` to `idx_jobs_tag_9`, one per tag slot, over the jobs that have a tag in that slot, for listing jobs by tag. Each is built over the existing jobs and reads the whole table. No job has tags yet, so they start empty |
| 34 | schedule tags | adds `schedules.tags` (a JSON array, `NOT NULL DEFAULT '[]'`), the tags every job of the schedule gets: every existing schedule gets none |
| 35 | webhook tag filters | adds `webhooks.tag_match` (`'all'` or `'any'`, `NOT NULL DEFAULT 'all'`, checked) and `webhooks.tags` (a JSON array, `NOT NULL DEFAULT '[]'`). Every existing webhook gets no tag filter, so it is sent what it was sent before |
| 36 | archive tags | adds `job_archive.tags` (a JSON array, `NOT NULL DEFAULT '[]'`), so the archive keeps a job's tags and a restore brings them back: every job archived before gets none |

The tag columns have constant defaults, so no table is rewritten (on PostgreSQL, 35's check reads
the webhooks once). Migration 33 builds ten indexes on `jobs` in its own transaction (not
`CONCURRENTLY`): each build reads the table once, and writes to `jobs` wait until it commits, so
run `conveyor migrate` at a quiet time on a very large table. Bulk actions record what they did in
the audit log's `details` column, which migration 20 added.

**What changes for an existing deployment.** Nothing, until a job is enqueued with tags or a bulk
action is run. New, even without using them:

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
- Archived jobs keep their tags: archiving copies them and a restore brings them back.

An export made before the upgrade (schema 31 or earlier) can't be imported by this release: migrate,
then export again.

**Rolling back to schema version 31.** The release before this one refuses a database at version 32
or later. Restoring a backup from before the upgrade is the simplest way back. Otherwise stop every
Conveyor process and run the script of your backend, in one transaction (all of it, or nothing):

- SQLite: `sqlite3 conveyor.db < scripts/rollback/36-to-31.sqlite.sql`
- PostgreSQL: `sed 's/{{schema}}/conveyor/g' scripts/rollback/36-to-31.postgres.sql | psql "$CONVEYOR_DATABASE_URL"`
  (with your schema's name; quoted, `"My-Schema"`, if it needs quotes).

It drops what the migrations added: every job's and schedule's tags, the tag indexes, and the
webhooks' tag filters, and the archive's tags. Lost: those tags and filters. The `job.tags_changed` events already in the
event log stay, and so do the audit entries of tag changes and bulk actions.
`test/integration/rollback.test.ts` runs this script together with the older ones, and checks that
the schema then matches a fresh version 12 database exactly.

## The job log migrations (37 to 40)

Job logs (lines a handler writes while its job runs, with caps, retention and metrics) add four
migrations after the tag migrations, on both SQLite and PostgreSQL. What they store, and every
setting, is in [job-logs.md](job-logs.md).

| Version | Name | What it does | On a large `jobs` table |
|---|---|---|---|
| 37 | job logs | adds `job_logs`, `job_log_attempts` and `job_log_usage` (all empty) with their triggers: the lines handlers write while their jobs run, deleted with their jobs ([job-logs.md](job-logs.md)). Existing tables are not changed | quick |
| 38 | job log level counts | adds per-level line counts to `job_log_attempts` (counted once from the lines already there), kept by the job log trigger, for the log summary | quick (the tables are empty before the first lines) |
| 39 | job log retention | adds `job_log_attempts.pruned_at` and the pruning watermark of `job_log_usage` (empty); adds the index `idx_jobs_ended` on a tenant's finished jobs (completed, dead, cancelled or expired) by finish time, and a trigger. Nothing is pruned unless `CONVEYOR_JOB_LOG_RETENTION_MS` is set | PostgreSQL builds the index in the migration's transaction, so not `CONCURRENTLY`: it reads the table once, and writes to `jobs` wait until it commits |
| 40 | per-tenant job log caps and job log metrics | adds the tenants' own job log caps (empty: the server's settings apply, as before), `job_log_attempts.capped`, and the counters of `job_log_usage` for `/metrics` (lines kept, and lifetime dropped, pruned and capped jobs), filled in from what is there (capped jobs start at 0: they weren't recorded before); replaces the job log triggers | quick |

### Rolling back

`scripts/rollback/40-to-36.sqlite.sql` and `scripts/rollback/40-to-36.postgres.sql` (with the schema's
name in place of `{{schema}}`, as for the other rollback scripts) take a database from version 40
back to 36, in one transaction. Stop every Conveyor process first and back up the data. They LOSE every
job log line and the tenants' own job log caps; the jobs are untouched, and `tenant.log_caps` events
stay in the event log as history.

## Migration 41 (circuit breakers)

Queue circuit breakers ([circuit-breaker.md](circuit-breaker.md)) add one migration after the job log
migrations, on both SQLite and PostgreSQL.

| Version | Name | What it does | On a large `jobs` table |
|---|---|---|---|
| 41 | circuit breakers | adds six nullable breaker setting columns to `queues` (all NULL: no queue has a breaker) and the table `queue_breakers` (empty: a breaker with no row is closed) with its tenant trigger | nothing: it does not touch `jobs` |

### Rolling back

`scripts/rollback/41-to-40.sqlite.sql` and `scripts/rollback/41-to-40.postgres.sql` (with the schema's
name in place of `{{schema}}`, as for the other rollback scripts) take a database from version 41
back to 40, in one transaction. Stop every Conveyor process first and back up the data. They LOSE every
queue's breaker, its settings and its state; the jobs are untouched, and `queue.breaker_opened` and
`queue.breaker_closed` events stay in the event log as history.

## Migration 42 (queue hours)

Queue hours ([queue-hours.md](queue-hours.md)) add one migration after the circuit breaker migration,
on both SQLite and PostgreSQL.

| Version | Name | What it does | On a large `jobs` table |
|---|---|---|---|
| 42 | queue hours | adds the nullable column `queues.hours` (all NULL: no queue has hours, so every queue hands out jobs at any time, as before) | nothing: it does not touch `jobs`, and on PostgreSQL only the catalog changes |

An export made at schema version 41 (before hours) still imports: its queues get no hours. Exports of
any other older version are refused, as before.

### Rolling back

`scripts/rollback/42-to-41.sqlite.sql` and `scripts/rollback/42-to-41.postgres.sql` (with the schema's
name in place of `{{schema}}`, as for the other rollback scripts) take a database from version 42
back to 41, in one transaction. Stop every Conveyor process first and back up the data. They LOSE every
queue's hours; the jobs are untouched, and `queue.opened` and `queue.closed` events stay in the event
log as history.
