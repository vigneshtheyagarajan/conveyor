# Retention, archive, replay and purge

This guide is for operators. It covers:
- how long Conveyor keeps finished jobs, and per-queue settings;
- the archive, and getting jobs back from it;
- replaying and purging dead jobs, and moving an archive between databases;
- the audit trail, metrics and quotas;
- what to do when cleanup falls behind.

Everything here works the same on SQLite and PostgreSQL, and always within one tenant (`--tenant`
on the CLI; a Conveyor's own tenant in the library). There is no HTTP API for it yet.

Contents:
1. [Settings per queue](#1-settings-per-queue)
2. [How cleanup runs, and sizing it](#2-how-cleanup-runs-and-sizing-it)
3. [Archive and restore](#3-archive-and-restore)
4. [Replaying dead jobs](#4-replaying-dead-jobs)
5. [Purging dead and archived jobs](#5-purging-dead-and-archived-jobs)
6. [Exporting and importing the archive](#6-exporting-and-importing-the-archive)
7. [The audit trail](#7-the-audit-trail)
8. [Metrics](#8-metrics)
9. [Quotas and suspended tenants](#9-quotas-and-suspended-tenants)
10. [When cleanup falls behind](#10-when-cleanup-falls-behind)
11. [Cost: the bench](#11-cost-the-bench)
12. [How it works inside](#12-how-it-works-inside)

## 1. Settings per queue

A finished job is `completed`, `cancelled` or `dead`. For each of those states, a queue can set a
**max age** (how long after finishing a job is kept) and a **max count** (how many of the newest
are kept). A job goes once **either** limit says so. It never goes while a job that depends on it is
unfinished (blocked, delayed, waiting or active): that job may still read its result.

| Setting | Unset (the default) | `keep` / `0` | A value |
| --- | --- | --- | --- |
| completed / cancelled max age | the global `CONVEYOR_RETENTION_MS` (7 days) | never by age | deleted that long after finishing |
| dead max age | **kept forever** (dead jobs are kept by default) | never by age | deleted that long after dying |
| max count (each state) | no cap | (refused: use unset) | keep the newest n; older ones go |
| archive | off | | on: copy each job into the archive before it is deleted |

`CONVEYOR_RETENTION_MS=0` turns retention **off altogether**, per-queue settings included: nothing
is deleted or archived.

```bash
conveyor retention emails                       # show; "(default)" marks a fallback
conveyor retention-set emails --completed-age 2d --dead-age 30d --dead-max 10000 --archive on
conveyor retention-set emails --completed-age default --dead-max none   # back to the defaults
conveyor retention-usage                         # every queue: jobs by state, archive size, oldest finished / dead
```

Ages are a duration (`30s`, `15m`, `12h`, `7d`), `keep`, or `default`. Counts are a number, or
`none`. In the library: `conveyor.updateQueueRetention(queue, { completedMaxAgeMs, cancelledMaxAgeMs,
deadMaxAgeMs, completedMaxCount, cancelledMaxCount, deadMaxCount, archive })`, where `null` means
unset. Every change is audited as `queue.update`.

## 2. How cleanup runs, and sizing it

Every `serve` and `worker` process runs a **cleanup pass** every `CONVEYOR_RETENTION_INTERVAL_MS`
(default 60 s).
- **Bounded:** a pass deletes (or archives) at most `CONVEYOR_RETENTION_BATCH` jobs (default
  1000), in one transaction.
- **Order and fairness:** tenants with work share the batch equally; within a tenant, its
  oldest finished jobs go first, whatever their queue.
- **Suspended tenants** are skipped.
- **Several processes:** passes from several processes never delete a job twice. On SQLite they
  take turns for the write lock. On PostgreSQL a second pass skips the queues the first one is
  working on.
- **Purges:** a pass also skips a queue that is being purged (§5).

**Sizing.** A pass's time grows with its batch (bench: §11):
- **Capacity:** one process removes at most `BATCH × 60000 / INTERVAL_MS` jobs a minute; 1000 a
  minute with the defaults.
- **Compare it** with how many jobs finish a minute (`rate(conveyor_jobs_completed_total[5m])`
  and the dead and cancelled ones). Capacity should be well above that.
- **SQLite:** a pass holds the database's write lock for its whole transaction, and workers can't
  claim or finish jobs meanwhile. Keep a pass short: in the bench, 1000 jobs took about 80 to
  110 ms. To remove more, run passes more often (a lower `CONVEYOR_RETENTION_INTERVAL_MS`) before
  making them bigger. Each process's passes count: they take turns.
- **PostgreSQL:** a pass locks only the rows it deletes, so batches of 5000 to 10000 are fine.
  Passes of several processes on the same queues mostly skip each other, so adding processes adds
  little capacity for one busy queue; a bigger batch does.
- **Library:** `new Maintenance(conveyor, { batchSize, janitorIntervalMs })` overrides both for
  that instance.

## 3. Archive and restore

With `--archive on`, each job a pass would delete is first copied into the archive:
- **What is kept:** the whole job row, its dependency edges, and when and why (`age` or `count`).
- **One transaction:** the copy and the delete happen in the same transaction, so a job is always
  either live or archived, never both and never neither. Not even a crash between the two can
  change that.
- **Not archived:** the job's history (`conveyor job <id>` events) is deleted as before.
- **No limit:** the archive itself isn't cleaned up. Purge it (§5).

```bash
conveyor archive emails --limit 20              # newest first; --cursor for more
conveyor archive-restore <job-id>               # put it back
```

**Restore** puts the job back exactly as it was, with its dependency edges, and removes it from the
archive. One thing changes: its finish time becomes *now*, so the next pass doesn't take it again
straight away. A restore is refused (nothing changes) when:
- a job with the same id exists, or a job of its queue has its unique key (in any state);
- a job of its flow has its flow key, or its flow has no jobs left and its result was deleted
  (restoring it could record a second result);
- the tenant is at its job quota (§9);
- the tenant is suspended.

## 4. Replaying dead jobs

Replay puts dead jobs back to `waiting`, as `conveyor retry` does, in bulk:
- **What changes:** same id, payload and history (a `retried` entry is added). Attempts are
  reset, and the dead state and finish time are cleared. A job with an unfinished dependency again
  goes to `blocked`. The dependents its death cancelled come back too.

```bash
conveyor replay emails --error timeout --died-after 2h --dry-run   # what would happen
conveyor replay emails --error timeout --died-after 2h --limit 500 --rate 50
conveyor replay emails --ids 01j...,01j...                        # these jobs only
```

- **Filters** (all must match): `--error` (the last error contains the text; case-sensitive),
  `--min-attempts`, `--died-before` / `--died-after` (an ISO time, or a duration ago; exclusive),
  and `--ids` (at most 1000). Only dead jobs, of this tenant, are ever replayed.
- **`--dry-run`** does exactly what a real run would, then rolls it all back. It shows the jobs
  it would replay, the ones it would skip and why (including a second job with a unique key an
  earlier one of the same run takes), and where it would stop. While it runs it holds the same
  locks a real run holds.
- **`--limit`** is how many jobs one run looks at (default 1000, at most 10000). Jobs go in death
  order. A run that stops early prints `--cursor ...` to go on from.
- **`--rate n`** replays in batches of n, with a pause between them: at most n a second. Without
  it, the batches are of 100, with no pause.
- **Skips:** a job retry refuses (a live job holds its unique key, a dependency is gone or
  failed) is skipped with the reason and stays dead. At the tenant's job quota the run stops. The
  CLI then exits 1, and the cursor goes on from the job that hit it.
- **Audit:** each batch is a transaction with **its own audit entry** (§7), linked by a call id.
  A paced replay of 500 at `--rate 50` writes ten entries. Holding one transaction open across
  the pauses would hold its locks (on SQLite, the whole database) for that long.

## 5. Purging dead and archived jobs

A purge deletes jobs for good, with their history:

```bash
conveyor purge emails --error "bad input" --died-before 30d   # says how many would go: nothing is deleted
conveyor purge emails --error "bad input" --died-before 30d --confirm 1234
conveyor archive-purge emails --older-than 90d                # the same for the archive
conveyor archive-purge emails --older-than 90d --confirm 56789 --limit 60000   # error: above 10000
```

- **Never by accident.** Without `--confirm` a purge only counts. A real run must pass back
  **exactly** that count.
- **All or nothing.** A confirmed purge runs in **one transaction**, which:
  1. counts again under the queue's purge lock;
  2. refuses if the count isn't the confirmed one;
  3. refuses if it is more than `--limit` (default 1000, at most 10000);
  4. deletes them, and checks it deleted exactly that many.

  So it deletes exactly the confirmed jobs, or nothing, and says why. The reasons: new jobs died,
  cleanup or another purge took some, a replay was holding one, or it was over the limit. There
  is no half-done purge. To purge more than 10000, narrow the filter (`--died-before` in steps)
  and purge each part.
- **Dependents:** dead jobs an unfinished job depends on are never purged; they are counted as
  `kept`.
- **`--older-than` and `--died-before 30d`** are measured from the moment of each run. If jobs
  cross the line between the dry run and the confirmed run, the count differs and the purge is
  refused. Run the dry run again. `--died-before` also takes an ISO time, which doesn't move;
  `--older-than` takes only a duration.
- **`--limit` is not replay's `--limit`:** here it is the most one purge may delete; for replay it
  is how many jobs one run looks at.
- **Cost:** the purge holds its transaction while it deletes. On SQLite that is the write lock for
  about as long as a cleanup pass of the same size takes (§11).
- **Concurrency:** purges of one queue take turns, with each other and with cleanup passes.

In the library: `conveyor.purgeDeadJobs(queue, { ...filters, confirm, max })` and
`conveyor.purgeArchive(queue, { archivedBefore, confirm, max })`. Both return
`{ dryRun, matched, kept, deleted, limit }`.

## 6. Exporting and importing the archive

```bash
conveyor archive-export emails --older-than 30d --out emails-archive.jsonl   # one JSON object a line
conveyor archive-import emails-archive.jsonl                                 # into this tenant's archive
```

- **The file:** one object a line, `{ job, dependencies, archivedAt, reason }`, newest first,
  with the job's tenant. `--limit` caps it. Export prints how many it wrote (on stderr when the
  lines go to stdout).
- **Import checks every line first:** a line that isn't an archived job, or is another tenant's,
  refuses the whole file before anything is written.
- **Skips:** a job whose id is archived already, or is a live job, is skipped and listed.
- **Reading:** the file is read whole and imported in transactions of 500. There is no
  compression.
- **Whole-database moves:** the archive is **not** part of the database export
  (`conveyor export`/`import`, SQLite to PostgreSQL). Move it with these commands.

## 7. The audit trail

Every entry commits **in the same transaction as the work it describes**. So a crash can't leave
work without its entry, and a refused or failed call leaves neither. All entries are in the
tenant's audit log (`conveyor audit --action retention.cleanup`), append-only, with their details
as JSON.

| Action | One entry per | Target | Details |
| --- | --- | --- | --- |
| `retention.cleanup` | cleanup pass and tenant it did something in (none when it did nothing). Actor kind `system` | the queue, or `*` | `deleted` and `archived` by state; `queues` (≤ 50), `queueCount` |
| `job.replay` | replay **batch** (a run of one batch: one entry; none for a dry run) | the queue | `call`, `batch`, `filter`, `replayed`, `skipped`, `quotaReached`, `dryRun: false` |
| `job.purge` | confirmed purge | the queue | `filter`, `confirmed`, `limit`, `deleted`, `kept`, `dryRun: false` |
| `archive.purge` | confirmed archive purge | the queue | `archivedBefore`, `confirmed`, `limit`, `deleted`, `dryRun: false` |
| `archive.import` | import transaction (500 jobs) | the queue, or `*` | `call`, `batch`, `imported`, `skipped`, `queues`, `queueCount` |
| `job.restore` | restore | the job id | `queue`, `state` |
| `queue.update` | retention setting change | the queue | none |

- **Filters in entries:** `filter` records the error text cut at 200 characters, and for ids their
  count with the first 20.
- **What writes no entry:** dry runs, and refusals (a restore at the quota, a purge whose count
  changed). The error says what was refused.

## 8. Metrics

Each tenant's `/metrics` shows its own. The labels are only the job's `state` or the `outcome`,
never the queue or the tenant. The counters are written in the transaction of the change, so
they are the same in every process, and dry runs count nothing.

| Metric | Type | Labels |
| --- | --- | --- |
| `conveyor_jobs_deleted_total` | counter | `state`: finished jobs cleanup deleted without archiving |
| `conveyor_jobs_archived_total` | counter | `state`: finished jobs cleanup archived |
| `conveyor_jobs_replayed_total` | counter | `outcome`: `replayed`, or `skipped` (left dead) |
| `conveyor_jobs_purged_total` | counter | `state` (`dead`) |
| `conveyor_archive_purged_total` | counter | `state` |
| `conveyor_jobs_restored_total` | counter | `state` |
| `conveyor_archive_jobs` | gauge | `state`: jobs in the archive |

The gauge is a running total, updated wherever the archive changes, not counted at each scrape.
After a whole-database move it keeps its value, but the archive isn't moved (§6).

## 9. Quotas and suspended tenants

- **Archived jobs don't count** against `maxUnfinishedJobs`.
- **A restore is refused at the quota.** A restored job is finished, so it doesn't raise the
  count either. But a restore is admitted like an enqueue: while the tenant is at its quota, it is
  refused with the same error (`quota maxUnfinishedJobs (n) reached`, code `quota_exceeded`),
  nothing changes, and no entry is written.
- **Replay** is held to the quota job by job (it is a retry): the run stops at it.
- **Suspended tenants:** a cleanup pass leaves a suspended tenant alone. Its replay (dry run too),
  purge, archive purge, restore and import are refused like every other call of a suspended
  tenant.

## 10. When cleanup falls behind

**Signs:**
- `conveyor retention-usage` shows a queue's *oldest finished* (or *oldest dead*, with a dead max
  age) well past its max age plus one interval.
- The completed rate is above `rate(conveyor_jobs_deleted_total[5m]) + rate(conveyor_jobs_archived_total[5m])`
  for a long time.
- The jobs table keeps growing.

**What to do, in this order:**
1. **Check it runs at all.** `CONVEYOR_RETENTION_MS` isn't `0`, some `serve` or `worker` runs,
   and the tenant isn't suspended. The log says `deleted finished jobs` after each pass that did
   something.
2. **Check for jobs kept on purpose.** A finished job stays while an unfinished job depends on it.
   `retention-usage` counts them as finished, and a blocked flow can hold many. Finish or cancel
   the dependents.
3. **Raise capacity** (§2). On SQLite, lower `CONVEYOR_RETENTION_INTERVAL_MS` first. On
   PostgreSQL, raise `CONVEYOR_RETENTION_BATCH`. Restart the processes to apply it.
4. **On PostgreSQL, check the plans.** After a bulk load or a restore, run `ANALYZE` on the jobs
   table (autovacuum does it eventually). Also check `idx_jobs_retention` exists (migration 13).
5. **Catch up once, by hand.** For a one-off backlog, a temporary process with a big batch helps,
   for example a worker started with `CONVEYOR_RETENTION_BATCH=10000`. Dead jobs you don't need:
   purge them (§5).
6. **Archive growth** is not cleanup's job: purge the archive, or export it first (§6).

## 11. Cost: the bench

`npm run bench:retention -- --jobs 50000` times cleanup passes, as the janitor runs them (batch
1000), over 50,000 finished jobs (completed, cancelled and dead, in 10 queues) beside 2,000
waiting ones. Run once, on this machine (4 CPUs, Node 22.21):

| Backend | Mode | Passes | Rows/s | Per pass: median | p95 | max | Idle pass |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SQLite (file, WAL) | delete | 50 | 10,943 | 82.5 ms | 107.5 ms | 382.1 ms | 0.3 ms |
| SQLite (file, WAL) | archive | 50 | 10,906 | 94.3 ms | 118.4 ms | 134.0 ms | 0.2 ms |
| PGlite | delete | 50 | 4,009 | 242.6 ms | 315.7 ms | 367.3 ms | 8.2 ms |
| PGlite | archive | 50 | 3,042 | 315.0 ms | 399.0 ms | 471.5 ms | 18.5 ms |

**These are not PostgreSQL production numbers.** PGlite is PostgreSQL compiled to WebAssembly,
running in the benchmark's own process, with one connection, no statistics (`ANALYZE`) and no
tuning. A PostgreSQL server is usually much faster per pass. Measure a server of your own
with `CONVEYOR_DATABASE_URL=... npm run bench:retention -- --backend postgres` (it works in a
schema of its own, and drops it after), or from the log and the metrics in production.
The SQLite numbers are for one machine's disk. On SQLite, a pass of 1000 holding the write lock
for about 100 ms is the figure to size against (§2).

The bench found one real problem, now fixed. Without statistics, PostgreSQL planned the "no
unfinished dependent" check as a walk over every unfinished job of the tenant, for each
candidate: about 10 to 16 s for a pass of 1000 with 2000 waiting jobs. The check is now written
so it can only be planned from the job's own dependency edges (§12).

## 12. How it works inside

**A cleanup pass** is `SystemStore.deleteExpiredJobs(now, defaults, limit)`, in one transaction:
1. **Groups.** List the `(tenant, queue, state)` groups of finished jobs in active tenants: a loose
   scan of `idx_jobs_retention (tenant_id, queue, state, finished_at, id)`, one seek per group.
2. **Bound per group.** Each group's bound is the later of `now − maxAge` and the `maxCount`-th
   newest job. What is past it is a range scan of that index.
3. **Share.** Tenants with work get an equal share of `limit`. On PostgreSQL the pass first tries
   each queue's purge lock, and skips a queue it can't get.
4. **Delete.** The picked rows are locked (`FOR UPDATE SKIP LOCKED` on PostgreSQL, after a check
   that they haven't changed), then copied to the archive, if the queue archives, and deleted, in
   one statement. That statement checks again for unfinished dependents. It also writes the pass's
   audit entry and metrics.

**Unfinished dependents.** The check goes from the job's own edges (`idx_job_deps_parent`) to
each dependent's state by primary key. On PostgreSQL that is a scalar subquery the planner can't
turn into a join; on SQLite, `CROSS JOIN` and a unary `+` do the same. Written as a plain join,
without statistics, it walked the tenant's unfinished jobs per candidate (§11).

**Storage** (migrations 13 to 15; docs/upgrading.md):
- nullable limit columns and `archive` (0/1) on `queues`;
- `job_archive` (the job row, `dependencies`, `archived_at`, `archive_reason`), tenant-guarded like
  every tenant table;
- `audit_log.details`.

**Where it is tested:**
- `test/integration/retention-contract.ts`: the same cases on SQLite, PGlite and a PostgreSQL
  server.
- `retention-races.test.ts`: two connections at once. Two cleanups, two replays, two purges,
  cleanup with restores and replays of the same jobs, and a purge racing cleanup.
- `retention-runtime.test.ts`: timers and pacing.
- `cli-retention.test.ts`: the commands.

**Known limits:**
- Jobs kept for their dependents are stepped over on every pass.
- A max count reads n index entries per capped group per pass.
- Migration 13's index is built without `CONCURRENTLY` (docs/upgrading.md).
- The old `SystemStore.deleteFinishedBefore` (the global rule only; Conveyor no longer calls it)
  still has the slow plan on both backends.
