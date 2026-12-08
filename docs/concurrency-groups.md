# Concurrency groups (design note)

Status: **claims enforce group limits**, on SQLite and PostgreSQL alike (migration 13 on both;
schema version 15 with the audit detail and the held-back index). Keys and limits are managed
through `Conveyor`, the HTTP API and the CLI (see "Using groups"). A job's key is in its events and
webhook bodies, groups have metrics, and one job's wait can be explained (see "Seeing what is held
back" and after).

A job may name a **concurrency key** when it is enqueued (`concurrencyKey`, for example one
customer, or one outside API). The jobs of a queue with the same key form a **group**, per
tenant: `(tenant, queue, key)`. A **group limit** caps how many of the group's jobs run at once,
across every worker and process sharing the database. The same key in another queue, or in another
tenant, is another group.

## How a running job counts against its group

A job counts while its state is `active`, that is while it holds a lease. Nothing else counts:
`waiting`, `delayed` and `blocked` jobs don't hold a slot.

The count is read from the jobs themselves (`state = 'active'` with that tenant, queue and key),
the same way a queue's `concurrency` is counted today. It is never kept in a counter, so there is
nothing that can drift or be left behind by a crash. Migration 13 adds a partial index for this
count, `idx_jobs_concurrency_active (tenant_id, queue, concurrency_key) WHERE state = 'active' AND
concurrency_key IS NOT NULL`.

A job of a full group is never leased. The claim doesn't stop there: it passes over every job of
a full group and takes the best job after them (another key's, or one without a key). A full group
never blocks its queue, and a claim never returns nothing while a claimable job is waiting. Queue
pauses, queue `concurrency` limits and rate limits (the queues a broker leaves out of a claim) apply
as before, on top.

## How a claim decides

The decision is made by the claim's SQL, never by code looking at rows it read: the statement that
activates a job does so only if the job has no key, or its group has no limit, or fewer of the
group's jobs are active than the limit. Both backends first take the best waiting, due job exactly
as before groups existed, and only if that job's group is full, pass over full groups:

1. **The head.** The best job is picked as before (on SQLite through the claim index alone, on
   PostgreSQL `FOR NO KEY UPDATE SKIP LOCKED`). A job without a key is activated as before, in the
   same statement on PostgreSQL. A job with a key is activated by an `UPDATE` that repeats the
   group condition.
2. **Passing over full groups.** If that `UPDATE` changed nothing, the head's group is full, and a
   second statement picks the best job whose group has room (the group condition in its `WHERE`)
   and activates it. Only this case reads the jobs it passes over (see "Cost").

**SQLite.** The claim runs in one `BEGIN IMMEDIATE` transaction: the single writer means no other
claim, completion or limit change can commit between a group's count and the activation, in any
process. Nothing else is needed; no lock of its own.

**PostgreSQL.** Transactions run side by side, so claims of one group are serialized by an advisory
lock keyed by the schema, tenant, queue and key (`lockGroup`; the key is the last part, and nothing
before it can contain the separator, so two groups never share a key string; a hash collision only
makes two groups wait for each other). A claim takes it after picking the job (which is locked
`FOR NO KEY UPDATE`) and before the `UPDATE` that decides, in a new statement, so that statement
sees every claim of the group that committed before. The lock is exclusive while the group has a
limit: two claims can't both count the last free slot. It is shared while the group has none, so
claims of unlimited groups run side by side; such a claim activates its job only if the group
still has no limit, and otherwise starts again with the lock exclusive. Setting or removing a limit
takes the lock exclusively: it waits for the claims of the group in flight, and every claim after it
sees the new limit, so once `setGroupLimit` has returned no claim takes the group past it. (Removing
a limit only loosens it; its lock orders it with the claims, but nothing could go wrong without it.)
When the head's group is found full, the claim's transaction ends and the pass over full groups runs
in a new one, so a transaction holds at most one group lock, and group locks can't deadlock. Lock
order: the queue locks, the job's row, the group's lock.

## How a slot comes back

A slot comes back when its job leaves `active`, in the same transaction as that transition:
complete, fail (retry later as `delayed`, or `dead`), release (a worker shutting down hands its jobs
back), cancel (of the job, or of its flow), or the reaper ending an expired lease. There is no
separate release step to forget, and nothing else removes an active job: retention deletes only
completed and cancelled jobs, so a job that still counts is never deleted, and once it has finished
its slot is already free. Each of these is checked end to end, on every backend, in the store
contract ("every way a running job stops gives its slot back"); none leaked. Consequences:

- A worker that crashes holds its slot until its lease expires and a reaper ends it (up to
  `leaseMs` plus the reaper's interval). A suspended tenant's leases aren't reaped until it is
  active again (the sweeps skip it), but its claims are refused meanwhile too.
- A job that timed out keeps its lease while its handler winds down (see "Handlers and their signal"
  in architecture.md), so it keeps its slot for that time too.
- A handler that lost its lease and ignores its signal may still be running after its slot came
  back. The limit is on leases, not on code running somewhere (at-least-once).
- Lowering a limit below the number running stops nothing that is running. The group takes no new
  job until it is below the new limit.

## Waking idle workers

A worker that found only held jobs sleeps until its next poll, unless something wakes it. It is
woken, for the queue concerned, when a held job may have become claimable, through the paths that
already wake it for new jobs:

- **In the same process** (every backend): the events the change published. A job with a key
  leaving `active` (`job.completed`, `job.retrying`, `job.dead`, `job.cancelled`, `job.released`;
  the reaper's change ends in `job.retrying` or `job.dead`), a limit raised (`group.limit_set` with
  a higher value than before), or removed (`group.limit_removed`). Nothing is read to decide: a
  wake-up is only a hint, and the woken loops claim as usual.
- **From another process** (PostgreSQL): the NOTIFY (`<tenant>:<queue>`) sent in the change's own
  transaction, so only once it has committed. A job leaving `active` sends one when its queue has a
  `concurrency` limit (as before) or its group has a limit: that is known from the transition's own
  `RETURNING` for completions and failures, and costs one lookup by key for the others (the reaper,
  cancel, release), and nothing for a job without a key. A limit raised or removed sends one; a new
  or lowered limit, which frees nothing, doesn't. No group is scanned.
- **SQLite across processes**: by polling, as for every other kind of work.

`test/integration/group-wakeups.test.ts` checks each of these with a worker that only polls every
60 s, in one process (SQLite, PGlite) and across processes (a PostgreSQL server).

## Events and audit entries

Setting or changing a limit records `group.limit_set`, removing one records `group.limit_removed`,
in the same transaction as the change (the event log: delivered to webhooks, shown by `GET
/v1/events`, published on the process's bus once committed). Their data, in the log and in webhook
bodies: `queue`, `concurrencyKey`, `limit` (null once removed) and `previousLimit` (null if
the group had none); the tenant is the event's. On the bus: `group.limit_set` gets the limit and the
previous limit (a number), `group.limit_removed` the limit removed. Events written before the field
was renamed keep their stored data (the log is never rewritten); every reader of the log (webhook
fan-out, `GET /v1/events`, `listEvents`) gets them in today's shape (`currentEventData` in
`toStoredEvent`), so a replay shows `limit` and `previousLimit` for old and new events alike (store
contract, webhooks and event-stream tests). A webhook delivery already made keeps the body it was
made with: a retry or a redelivery sends the same body, as for every delivery. A group's events share one ordering
key, so webhooks get them in order. Removing a limit a group doesn't have records nothing.

**A job's key in its events.** Every job event's job snapshot (`data.job` in the log and the event
stream; what the bus publishes is the job itself) has `concurrencyKey` when the job has a key, and
a job webhook body's `data` has it too. A job **without** a key gets no `concurrencyKey` field at
all, not `null`: its snapshot and webhook body are exactly what they were before groups, field for
field, so a receiver that compares bodies, or a strict schema, sees no change for jobs that don't
use groups. (The job's JSON in the HTTP API is a view, not an event, and always has
`concurrencyKey`, `null` when unset.) Events recorded before this release have no key in their
snapshot. The store contract ("visibility") pins the snapshot's field list on every backend.

Each change also writes an audit entry in the same transaction (when the caller gives one:
`Conveyor.setGroupLimit` and `deleteGroupLimit` always do, with the actor they are given, the
library by default): `group_limit.set` or `group_limit.delete`, the queue as the target, and in
`detail` the key and the limit before and after (`audit_log.detail`, schema version 14).

## Cost

A job without a key costs nothing more: on PostgreSQL the claim is the same one statement as
before; on SQLite the same two (the pick through the claim index alone, and the activation, which
now also checks that the job has no key). A job with a key whose group has room costs one primary
key lookup in `group_limits` and, if the group has a limit, a count of its active jobs through
`idx_jobs_concurrency_active`, which holds only active jobs with a key (so the count reads at most as many
entries as the group has running), plus, on PostgreSQL, one more statement and the lock. No claim
statement scans `jobs`: `test/integration/group-claim-cost.test.ts` checks the plans, on SQLite and
PostgreSQL.

A full group at the head costs more. The pass over full groups examines each waiting, due job ahead
of the first claimable one, with a `group_limits` lookup (and the group's count) for each keyed one,
and on SQLite reads each of those jobs' rows (the head pick reads the claim index alone). Measured
by `group-claim-cost.test.ts` (EXPLAIN ANALYZE of the claim's own statements, 5,000 finished jobs,
a group with a limit of 1 and one job running, 200 of its jobs waiting ahead of one without a key;
PGlite and PostgreSQL 16 gave the same counts):

| Head of the queue | Claim statements | Group lookups | Buffers |
| --- | ---: | ---: | ---: |
| a job without a key | 1 (as before) | 0 | 37-39 |
| a job with a key, group has room | 2 | 2 | 42 |
| 200 jobs of a full group, then one that can run | 3 | 202 | 854-855 |

So the extra work grows with the number of waiting jobs of full groups ahead of the first claimable
job (about 4 buffers per held job here), on every claim while the group stays full. An idle worker
whose queues hold only jobs of full groups pays it on each poll, and on SQLite takes the write lock
to do so: the first look without a lock doesn't check groups.

## How the limit is stored

`group_limits`: one row per `(tenant_id, queue, concurrency_key)` with the limit (a whole number
from 1; column `max_active`, the field's first name: renaming the column would need a migration
and a quoted reserved word, and nobody reads it but the store), `created_at` and `updated_at`. A group without a row has **no limit**. A limit can
exist before any job carries its key, and deleting it makes the group unlimited again. `0` is
refused rather than meaning "unlimited" (or "paused"), so that a stored row always means a real
cap. `tenant_id` is guarded like every tenant table: required, never empty, and never changed (on
SQLite by triggers; on PostgreSQL by NOT NULL, the check `group_limits_tenant_id_not_empty` and
the shared `tenant_id_immutable` trigger). On PostgreSQL the text columns are `COLLATE "C"`, so keys
compare and sort in byte order on both backends.

The store methods, on `TenantStore` (`setGroupLimit`, `getGroupLimit`, `listGroupLimits`,
`deleteGroupLimit`) and on `SystemStore` with a tenant id (for tools that work across tenants; they
work whatever the tenant's status; no route or CLI command uses them yet: the API and the CLI go
through the tenant's `Conveyor`). `set` is one upsert that keeps `created_at`. `list` pages
through one queue's limits, or every queue's, in queue then key order (byte order), through the
primary key; its store cursor is the last limit's queue and key. Changing a limit records its event
and audit entry (above). On PostgreSQL it takes the group's lock (above). `conveyor export` and
`import` carry both the jobs' keys and `group_limits`.

## Using groups: the HTTP API and the CLI

Both go through `Conveyor`, in the caller's tenant, with the same checks (a valid queue name, a key
as a job's, a limit a whole number from 1):

| | HTTP (scope) | CLI |
| --- | --- | --- |
| set or change a limit | `PUT /v1/queues/:name/group-limit?key=` `{"limit": n}` (admin) | `group-limit-set <queue> <key> <limit>` |
| read a limit | `GET /v1/queues/:name/group-limit?key=` (jobs:read; 404 without one) | `group-limit <queue> <key>` |
| list limits | `GET /v1/group-limits?queue=&cursor=&limit=` (jobs:read; signed cursors) | `group-limits [--queue q] [--cursor c]` |
| remove a limit | `DELETE /v1/queues/:name/group-limit?key=` (admin; 404 without one) | `group-limit-rm <queue> <key>` |
| what full groups hold back | `GET /v1/queues/:name/held?limit=&countCap=` (jobs:read) | `held <queue> [--limit n] [--count-cap n]` |
| a job's key | `concurrencyKey` in `POST /v1/jobs`, `/bulk`, `/v1/flows`; every job's JSON | `enqueue --concurrency-key` |
| jobs of a group | `GET /v1/jobs?concurrencyKey=` | `jobs --concurrency-key` |
| a schedule's jobs' key | `concurrencyKey` in `POST`/`PATCH /v1/schedules` (`null` removes it) | `schedule-add --concurrency-key` |
| the audit detail | `detail` in `GET /v1/audit` | the `detail` column of `audit` |

The key is a query parameter rather than a path segment: it may hold any character but NUL, and
the server refuses paths with a backslash or a `.`/`..` segment (raw or encoded).

## Seeing what is held back

`heldGroups(queue, {limit, countCap})` (`Conveyor.heldBack`, the routes above) lists the queue's
**full** groups, those whose running jobs are at or above their limit, in key order, at most `limit`
(default 50, at most 500; `truncated` says there are more), each with its limit, its running jobs
and its **waiting** jobs, counted up to `countCap` (default 10,000, at most 100,000;
`waitingCapped` says there are at least that many). Delayed and blocked jobs aren't counted: they
aren't claimable yet, full group or not.

It never reads every waiting job. A full group always has a running job (a limit is at least 1), so
the one statement starts from the queue's **running** jobs with a key (`idx_jobs_concurrency_active`),
counted per key, looks up each of those groups' limits by key (`group_limits`' primary key), keeps
the full ones (at most `limit` + 1), and only for those counts their waiting jobs, each up to the
cap, through `idx_jobs_concurrency_waiting` (migration 15: waiting jobs that have a key). Jobs without a
key, groups with room and groups without a limit are never read. What it reads is bounded by the
number of jobs running with a key in the queue, plus at most `limit` × `countCap` waiting entries.

Measured by `test/integration/group-held-cost.test.ts` (EXPLAIN ANALYZE of the real statement on
PGlite and a PostgreSQL 16 server; the plan on SQLite), on a queue with 3,290 waiting jobs (2,000
without a key, 50 groups with room with 20 each, 200 in a group without a limit, 3 full groups with
30 each) and 53 running with a key, next to 5,000 finished jobs:

| Count cap | `jobs` rows read: running with a key | waiting of the full groups | Buffers |
| --- | ---: | ---: | ---: |
| 10,000 (default) | 53 | 90 | 44 |
| 10 | 53 | 30 | 42 |

The same on PGlite and the server; no scan of `jobs`. On SQLite the plan reads the same two partial
indexes (covering) and the limits' key.

The cost of the new index is on writes: a job with a key is added to `idx_jobs_concurrency_waiting` when
it becomes waiting and removed when it is claimed (or otherwise leaves waiting), one more index
entry per keyed job, none for a job without a key.

## Metrics

Scrape-time gauges, per tenant, from `TenantStore.groupGauges({limit, countCap})`:

- `conveyor_group_jobs{queue,key,state="active"}`: the group's running jobs.
- `conveyor_group_jobs{queue,key,state="waiting"}`: its waiting jobs, counted up to 1,000
  (`GROUP_WAITING_CAP`; a value of 1,000 means at least that many). Not delayed or blocked ones.
- `conveyor_group_limit{queue,key}`: its limit. (In this release the same values are also under
  the metric's earlier name, for one release: see upgrading.md.)
- `conveyor_group_metrics_truncated`: 1 if the tenant has more limits than got series.

**Which groups.** Only groups with a limit: a key without one has no cap to watch, and listing them
would mean reading every waiting key. At most `CONVEYOR_METRICS_MAX_GROUPS` (default 50, 0 to 1000;
`0` turns them off), so at most 3 × that + 1 series per tenant (4 × in this release, with the
deprecated name) whatever the number of keys. The
full groups come first, so the groups most worth seeing are the last to be left out: the statement
takes the full groups (from the tenant's running jobs with a key, counted per group and compared
with each group's limit looked up by key, at most `limit` of them), then the first `limit` limits
in queue and key order through `group_limits`' primary key, merges the two, and keeps `limit`, full
ones first. The series are then sorted by queue and key. Which groups with room are shown is stable
(queue and key order), not "the busiest": ranking by waiting jobs would mean counting every group.

**What a scrape reads.** The tenant's running jobs with a key (`idx_jobs_concurrency_active`; bounded by
the jobs running, not by the backlog), at most 2 × `limit` limit rows, and for each chosen group its
running jobs and its waiting jobs up to the cap (`idx_jobs_concurrency_waiting`): at most `limit` × 1,000
waiting index entries, 50,000 with the defaults. Jobs without a key and groups without a limit are
never read, and nothing scans `jobs`. One more statement counts the tenant's limits up to `limit` + 1,
for the truncated flag. Measured by `group-held-cost.test.ts` on the same data as the held-back
view above (53 groups with a limit: 3 full, 50 with room; 3,290 waiting jobs in the queue), the 10
groups chosen being the 3 full ones and the first 7 with room:

| `groupGauges` | `jobs` rows read: running with a key | the chosen groups' running | their waiting | Buffers |
| --- | ---: | ---: | ---: | ---: |
| 10 groups, cap 1,000 | 53 | 10 | 230 (3 × 30 + 7 × 20) | 90 |
| 10 groups, cap 5 | 53 | 10 | 50 | 86 |

The same on PGlite and a PostgreSQL 16 server; no scan of `jobs`. On SQLite the plan searches the
same covering indexes (`idx_jobs_concurrency_active` twice, `idx_jobs_concurrency_waiting`), no scan.

**Labels.** `key` is the job's key as given (escaped as Prometheus requires; any character but NUL
is allowed). Whoever can read the tenant's `/metrics` sees the keys of its limited groups, as they
could see them through `GET /v1/group-limits`: keep secrets out of keys.

## Why hasn't my job started?

`Conveyor.explainJob(id)`, `GET /v1/jobs/:id/explain` (jobs:read) and `conveyor explain <id>` say,
for one job, what holds it back. They read a few bounded facts and `explainWait` (a pure function,
`src/core/explain.ts`) turns them into reasons, so the wording and order are the same on every
backend:

| Fact | Read how | Bound |
| --- | --- | --- |
| the job | by id | 1 row |
| its queue's settings and running jobs (waiting jobs only) | by name; a count of active jobs | as `conveyor_queue_jobs` |
| its group's limit and running jobs (waiting jobs with a key) | by key; `idx_jobs_concurrency_active` | the group's running jobs |
| its unfinished dependencies (blocked jobs) | its dependency edges | at most 1,000 (`MAX_DEPENDENCIES`) |
| the waiting, due jobs a claim takes before it | the claim index, in claim order | 1,001 entries (`EXPLAIN_AHEAD_CAP`) |

The reasons follow the claim's checks in its order, each with a stable `code`, a `message` for
people, `blocking` (whether it alone stops a claim) and `details` (the numbers behind it):

- not waiting: `finished` (completed, dead, cancelled: how, and the last error), `running` (which
  worker, since when) plus `lease_expired` if its lease ran out (its worker stopped heartbeating; a
  reaper will end it), `blocked` (the unfinished dependencies with their states, or none left: the
  reconcile sweep settles it), `delayed` (its run time), `retry_backoff` (a failed attempt: the
  error and when it is retried), `promotion_due` (due, waiting for the next promotion pass);
- waiting: `delayed` (not due yet), `queue_paused`, `queue_full` (running vs `concurrency`),
  `group_full` (running vs `limit`; also when a lowered limit is below the running count), then
  `jobs_ahead` (not blocking: how many, "at least" past 1,000), or `ready` when nothing is ahead or
  in the way.

`claimable` is true when the job is waiting and no reason blocks. Two notes say what the database
can't show, rather than guess: `rate_limit` (a queue's rate limit is a token bucket in each
process's memory) and `workers` (nothing records which workers claim which queues; shown only when
nothing blocks). The jobs ahead are counted in claim order without asking whether their own groups
are full (that would mean a group lookup per job), so some of them may be passed over; the message
says so. It is a snapshot: each fact is read on its own, not in one transaction, and can change
right after.

## Jobs without a key

A job without a key (`null`: the default, and every job that existed before migration 13) is in
no group. Only its queue's `concurrency` applies to it, as before. It is not in the partial index,
so it adds no index writes, and the claim path for such jobs must stay as cheap as it is today.

## The key

`concurrencyKey` is 1 to 256 characters (string length, like `uniqueKey`), any characters but NUL.
Absent or `null` means no group. It is checked by `Conveyor.enqueue` (also in bulk and in flows);
the store refuses NUL on every insert path. Both stores write it on every insert path (single,
batch, flow, schedule) and read it with every job; a job row read without the column is an error
rather than "no key", so a query that leaves it out fails instead of dropping it. The key is set at
enqueue and never changes: a retry is the same row and keeps it. It is independent of `uniqueKey`. A job's key appears in its events'
job snapshot and its webhook bodies only when it has one (see "Events and audit entries"). A schedule can give the jobs it enqueues a key
(`schedules.concurrency_key`, migration 15), checked the same way.

## Walkthrough on a fresh database (SQLite, and a PostgreSQL 16 server)

Done as a user would, with nothing but the CLI, the HTTP API and a handler module: `conveyor
migrate`, `conveyor token-create walkthrough --scopes admin`, `conveyor serve`, and two `conveyor
worker --queues wt --concurrency 4` processes. The settings were a 4 s lease, a 1 s heartbeat and a
0.5 s reaper interval, so that a crash shows within seconds. Each job ran 1.5 s, and logged its
start and end. Enqueued in one `POST /v1/jobs/bulk`: 14 jobs with `customer:A`, 6 with
`customer:B` (which has no limit) and 6 without a key. Afterwards every `customer:A` start was
checked against the limit in force: how many `customer:A` runs were still going at that moment. The
checker had to be fixed once: for a killed worker's run it first guessed "kill time + 4 s" as the
end. The job history showed the reaper had freed that slot earlier (`lease_expired` at 53.525, the
next claim at 53.530). It now reads each killed job's `lease_expired` time. What we saw, the same
on both backends unless noted:

| Step | Seen |
| --- | --- |
| `PUT .../group-limit?key=customer%3AA` `{"limit": 2}` | `200`, the limit view with `limit: 2` |
| workers running | at most 2 `customer:A` runs at once. Claims passed over the full group to `customer:B` and to jobs without a key, which ran alongside |
| `GET /v1/queues/wt/held` | `customer:A`, limit 2, active 2, waiting 10-12. On the server the first look came before the workers had started (they took about 3 s to start there): `[]`, which was right (no running job, so no full group) |
| `/metrics` | `conveyor_group_jobs{state="active"} 2`, `{state="waiting"}` 10-14, `conveyor_group_limit` 2, the deprecated name with the same value, `conveyor_group_metrics_truncated 0` |
| explain of a waiting `customer:A` job (`GET /v1/jobs/:id/explain`, `conveyor explain`) | `claimable: false`; `*group_full {"active":2,"limit":2}`, then `-jobs_ahead` (11 on the server). The CLI printed the same reasons. In one SQLite run it explained a job that had just been claimed: `running`, correct for that moment |
| raise to 4 while jobs run | `200`; within 2 s, 4 running (metrics `active 4`). No run started over 4 |
| lower with the old name: `{"maxActive": 1}` | `200`, the view shows `limit: 1`, header `conveyor-deprecation: maxActive is deprecated: send "limit" ...` |
| `{"limit": 1, "maxActive": 2}` | `400` `limit (1) and maxActive (2) differ: send only limit (maxActive is its deprecated name)` |
| right after lowering | held: active 3-4 with limit 1. The running jobs were not stopped; no new `customer:A` run started until the group was below 1 |
| SIGTERM to the worker running jobs (8 jobs of 3 s without a key, added first) | it took no new job and exited after 2.8 s, once its running jobs had finished (grace 30 s) |
| SIGKILL to the other worker mid-job (one `customer:A` job, one without a key) | held: active 1 (the dead worker's lease still counts). After the lease ran out, the reaper retried both jobs (attempt 2), and the held view was empty |
| restart both workers | they carried on; limit 1 still held |
| `DELETE` the limit | `204`. In the first SQLite run 3 `customer:A` jobs were still waiting and then ran at once; in the later runs none was left by then. `/metrics` had no group series left, only `conveyor_group_metrics_truncated 0` |
| end | all 34 jobs completed, 2 of them on a second attempt (the killed ones). Most `customer:A` runs going at once, by limit: 2 under 2, 4 under 4, 1 under 1. Starts over the limit: none |
| `conveyor audit --action group_limit.set` | one line per change, the token's id and request id, detail `"customer:A": limit none -> 2`, `limit 2 -> 4`, `limit 4 -> 1` |

One difference between the backends, as documented: on SQLite the second worker, idle in another
process, didn't pick up new jobs at once (it polls, up to 5 s); on the server both workers had
jobs within a second (NOTIFY). Nothing seen contradicted this note, so no code changed.

## Not done yet

- Waking idle workers of *other processes* on SQLite: they find held jobs by polling (up to the
  `Worker`'s `maxPollMs`, 5 s by default), as they find every other kind of work there.
- A wake-up for a job with a key leaving `active` doesn't know whether any job of its group is
  held: in one process it wakes the queue's idle loops for any keyed job (a claim attempt each, which
  finds nothing if nothing is held). On PostgreSQL it is sent only for a group with a limit.
- The SQL audit (`scripts/sql-audit.ts`) doesn't list `group_limits` among the tenant tables, so
  it reports the group-limit statements as "lock-key: no table" instead of checking their tenant
  condition. They do bind `tenant_id`, and the tenant contract checks them on every backend.
- The held-back view counts waiting jobs only of groups that are full when it looks; it is a
  snapshot (one statement), and a group can fill or empty right after.
- Group metrics cover only groups with a limit, and the groups with room beyond the first
  `CONVEYOR_METRICS_MAX_GROUPS` in key order aren't shown (the truncated gauge says so). A waiting
  count stops at 1,000.
- `explainJob` can't see rate-limit tokens or which workers are running; it says so instead. It
  doesn't tell which of the jobs ahead are themselves held by full groups.

## Summary (final check)

**What was built.** A job's optional `concurrencyKey` (1-256 characters, no NUL) puts it in a
group: its tenant, queue and key. A group's `limit` caps how many of its jobs are active at once,
across every process sharing the database, on SQLite, PGlite and PostgreSQL 16. The claim's SQL
enforces it: head first, then a pass over full groups, so a full group never blocks its queue.
PostgreSQL adds a per-group advisory lock. A slot comes back in the same transaction as the job
leaving `active`. Limits are stored in `group_limits` (migrations 13-15) and managed through
`Conveyor`, HTTP and the CLI, with audit entries and `group.limit_set` / `group.limit_removed`
events. On top: idle workers are woken when a slot frees (in-process, and across processes by
NOTIFY on PostgreSQL); a held-back view; scrape-time metrics; the key in job events and webhook
bodies; and "why hasn't my job started?". `maxActive` was renamed `limit`, with a deprecated alias
in requests and the old metric name kept for one release.

**What was decided.** The count is read from the jobs, never kept in a counter. `0` is refused; no
row means no limit. A limit lowered below the jobs running stops none of them. The key goes in the
query string, not the path. Jobs without a key cost nothing more on the claim path. The
held-back view and the metrics read the group indexes only, with caps (`limit`, `countCap`,
`CONVEYOR_METRICS_MAX_GROUPS`, 1,000 waiting per group). A job without a key gets exactly the
snapshot and webhook body it had before. Explain gives facts, and says what it can't see (rate
limits, workers) instead of guessing. The `max_active` column keeps its name (no migration). Old
events are translated when read; the log is never rewritten.

**What is slow or timing-sensitive.**
- The full suite takes about 6.5 minutes (388 s, 121 files). The PGlite contract file is the
  slowest: about 4 minutes for the group cases alone.
- `postgres-group-races.test.ts` (server only) takes about 48 s a run: 49, 48 and 38 s in the
  final check. Its tests assert that the calls really overlapped. "Limit set while claiming"
  overlapped 39, 40 and 34 of 50 rounds (the last run the least), and "limit between claims" held
  in 25, 23 and 24; the minimum asked for is 10 of each. Every run had 50/50 overlapping claim
  rounds and no excess.
- `group-wakeups.test.ts` takes 14-25 s a run. It waits for wake-ups against a 60 s poll.
- A crashed worker holds its group's slot until its lease expires and a reaper runs.
- On SQLite an idle worker in another process finds held jobs only when it polls.
- While a group is full, every claim of its queue re-examines the group's waiting jobs ahead of the
  first claimable one (about 4 buffers per held job).
- `postgres-races.test.ts` (older, 125 s) has a latency assertion that failed once on the baseline
  too. It passed in the final check.

**What is left open.** The list above ("Not done yet"). Also:
- Responses, webhook bodies and stream data give only `limit`: a reader of `maxActive` must
  change.
- The `maxActive` request alias and the `conveyor_group_max_active` metric go in the next minor
  release.
- The SQL audit script doesn't list `group_limits` among the tenant tables (a one-line change to
  the script, which this work doesn't touch).
- The `SystemStore` group methods have no route or CLI command.

