# Fair queue limits: the operator's guide

Everything about fairness in Conveyor, in one place: the settings, the order in which claims take
jobs, how the pieces interact, moving settings between tenants or databases, the metrics and the
audit log, what to check when something looks wrong, and what it costs. (How it works inside, for
developers: [Design notes](#design-notes), below.)

## The settings

All are settings of a queue, in a tenant: `PUT /v1/queues/:name`, `conveyor queue-set <queue>`, or
`updateQueue()`. They are changed, checked and audited the same way. Each is a whole number, 0 or
more; 0 clears it.

| Setting | API field(s) | CLI | Unset (0) means |
| --- | --- | --- | --- |
| Queue concurrency | `concurrency` | `--concurrency n` | no limit on the queue's running jobs |
| Queue rate limit | `rateLimitMax` per `rateLimitIntervalMs` | `--rate-max n --rate-interval ms` | no limit. The interval is required with a maximum |
| Group concurrency | `groupConcurrency` | `--group-concurrency n` | no limit on one group's running jobs. Absent from responses |
| Group rate limit | `groupRateLimitMax` per `groupRateLimitIntervalMs` | `--group-rate-max n --group-rate-interval ms` | no limit per group. The interval is required with a maximum. Absent from responses |
| Priority aging | `agingMs` | `--aging 10m` (`0` or `none`: off) | off. Absent from responses |

A job's **group** is given when it is enqueued (`group`, `--group name`): a customer, a source.
Up to 128 characters; none (or `""`) means no group. It is scoped to the tenant and the queue. A
queue's limits and turns never involve another tenant, even with the same queue and group names.

Limits hold across every process sharing the database (the buckets and counts are in it). Several
workers don't get several times a limit.

## The order in which a claim takes jobs

A worker's claim names one or more queues. It takes one job:

1. **Queues that can't start a job are left out**: paused, at their concurrency limit, or out of
   queue rate-limit tokens. A queue out of tokens doesn't hold up the others.
2. **Each remaining queue offers one job.**
   - If it has grouped jobs waiting (or group limits), **its groups take turns**. The group served
     longest ago goes first; a group never served goes before every group that was. Among those,
     the group whose best job is best goes first. A group at its group concurrency limit, or out
     of group tokens, is passed over for the next one. Jobs without a group are one more group in
     the turns, and are never held back by a group limit.
   - The queue (or the group whose turn it is) offers its best job: **with aging on, its oldest
     aged job** if it has one (ready for at least `agingMs`). Otherwise its highest priority, then
     the earliest ready, then the oldest id.
3. **Across queues, the best offer wins**: an aged job before any job that isn't aged (aged jobs
   oldest first), then the highest priority, then the earliest ready, then the oldest id.
4. The job's queue pays one rate-limit token, and its group pays one group token and goes to the
   back of the turns.

"Ready" is when the job last became due: its enqueue or run time, a retry's time, the moment it
was released from `blocked`. A job released by its worker (for example on shutdown) doesn't count
the time it spent with the worker as waiting: it keeps the waiting it had before the claim. One
whose lease expired is retried from its retry time.

**A worked example.** Queue `emails`: `groupConcurrency` 1, `agingMs` 10 minutes. It is 12:00.
Group `acme` was served at 11:58; `bravo` and the jobs without a group never were. Waiting:

| Job | Group | Priority | Ready since |
| --- | --- | --- | --- |
| a1 | acme | 5 | 12:00 |
| a2 | acme | 0 | 11:45 |
| b1 | bravo | 0 | 11:59 |
| u1 | (none) | 9 | 12:00 |

- Claim 1: the groups never served go first: bravo and the jobs without a group. Their best jobs
  are b1 (priority 0) and u1 (priority 9), so **u1**.
- Claim 2: bravo is now the only group never served: **b1**.
- Claim 3: acme's turn (served 11:58, before the other two). a2 has waited 15 minutes, longer
  than `agingMs`, so it counts as acme's highest priority: **a2**, before a1 (priority 5).
- Claim 4: acme has a2 running, its limit of 1; bravo and the jobs without a group have none
  waiting: **nothing**. Once a2 finishes, the next claim takes **a1**.

Without aging, claim 3 would take a1, and a2 would wait as long as acme keeps getting
higher-priority jobs. Without groups, the order would be u1, a1, a2, b1 (priority, then ready time).

## How the pieces interact

- **Queue limits come first.** A paused queue, or one at its concurrency or rate limit, offers no
  job at all, whatever its groups. Group limits only decide which group's job it offers.
- **A group limit holds back one group, never the queue.** The claim moves to the next group in
  turn. If every group with jobs is at its limit, the queue offers nothing (and jobs without a
  group, if any, are taken).
- **Turns are by claim, not by time.** A group with 500 jobs and one with 3 alternate. With 100
  active groups, each gets about 1 claim in 100.
- **Aging works inside a group's turn.** It picks which of the group's jobs goes, never which
  group goes. An aged job still waits for its group's turn and its group's limits. In a queue
  without groups it picks among all the queue's jobs, and across queues it beats jobs that aren't
  aged.
- **Everything is per tenant**: buckets, turns, limits, aging and the group listing.

## Moving settings: `queues-export` and `queues-import`

`conveyor queues-export [--out file] [--tenant id]` writes a tenant's fairness settings as JSON
(format `conveyor-queue-settings`, version 1). It covers every queue of the tenant, with
`rateLimitMax`, `rateLimitIntervalMs`, `groupConcurrency`, `groupRateLimitMax`,
`groupRateLimitIntervalMs` and `agingMs`, 0 meaning unset. It holds configuration only: no token
bucket, no group turn, no count of running jobs. `conveyor queues-import <file|-> [--tenant id]`
applies such a file to a tenant, the same one or another, here or on another database. Library:
`exportQueueSettings()` / `importQueueSettings()`.

- The file is checked first, with the API's rules. An unknown field, a value the API would refuse
  (negative, fractional, not a number), a bad queue name or a queue listed twice refuses the whole
  file, as does a file of more than 1000 queues. The message names the place (`queues[1]
  (reports): agingMs must be a non-negative integer, got -1`), the command exits 1, and nothing
  changes.
- Then every queue in the file is written in one transaction: all of them, or, if one is refused
  against its current settings (a rate limit without its interval), none.
- One `queue.update` audit entry per queue, with old and new values.
- It prints, for each queue, what changed, marking `(overwrote)` where the tenant had a value
  before. Queues not in the file, and settings missing from a queue in the file, are left as they
  are.

The whole-database `conveyor export` / `conveyor import` (SQLite to PostgreSQL) carries these
settings too, as part of the `queues` table. It also leaves out the runtime state (the
`job_groups` and `rate_limit_buckets` tables).

## Metrics

| Metric | What | How fresh |
| --- | --- | --- |
| `conveyor_jobs_claimed_aged_total` | jobs claimed because they had aged | at each scrape (folded from the event log) |
| `conveyor_claims_throttled_total` | claims that got no job because a queue they named was out of rate-limit tokens, with jobs due | up to 10 s behind |
| `conveyor_claims_group_skipped_total{reason}` | claims that passed over a group at its `concurrency` or `rate` limit | up to 10 s behind |
| `conveyor_job_wait_seconds{queue}` | from ready to started, by queue (a histogram) | at each scrape |

Each tenant's `/metrics` shows its own counts, and no label names a queue, group or tenant (except
`queue` on the older job metrics). The two claim counters are counted in memory by every process
that claims (workers and `serve`) and written every 10 s, so a claim costs no extra write. A
process that dies loses at most its last 10 s of counts. `GET /v1/queues/:name/groups` and
`conveyor groups <queue>` show, per group: jobs waiting and running, whether it is at its
concurrency or rate limit now, and when it was last served (50 groups a page by default, at most
500; the text output ends with the command for the next page).

## The audit log

Every settings change, from the API, the CLI, the library or an import, writes one `queue.update`
entry. It records the actor, the queue, the time, and `changes`: each setting that changed, old
and new (`null`: unset), for example `{"agingMs": {"from": null, "to": 600000}}`. Claims write
none. Read them with `conveyor audit --action queue.update` (a `changes` column, `--json` for the
full values) or `GET /v1/audit`.

## What to check

**One group seems starved** (its jobs wait while others run): `conveyor groups <queue>`.
- `atConcurrencyLimit: true`: its running jobs aren't finishing. Look at them
  (`conveyor jobs --queue q --state active`): slow handlers, or stuck ones (their leases expire,
  and the reaper retries them). Raise `groupConcurrency` if the limit is too low.
- `atRateLimit: true`: its `groupRateLimitMax` per interval is all it gets. Raise the limit.
- Neither, and `lastServedAt` is recent: it is being served, one turn in as many as there are
  active groups. 100 busy groups means about 1% of the claims each.
- Neither, and `lastServedAt` is old (or null) with jobs waiting: the whole queue isn't being
  claimed. Check the queue itself (paused? at its concurrency or rate limit?), that workers serve
  this queue (`--queues`), and that the tenant is active.
- Its jobs get claimed, but its low-priority jobs never do: that is priority inside the group.
  Turn on aging (`--aging`).
- In a worker serving several queues, another queue's higher-priority jobs win every claim. Aging
  on this queue makes its old jobs win, or give it workers of its own.

**A queue seems throttled** (claims slower than workers could go):
- `conveyor queues`, or `GET /v1/queues/:name`: its `rateLimitMax` per `rateLimitIntervalMs` is
  the most it gets, **across all processes**. More workers don't raise it.
- `conveyor_claims_throttled_total` rising means claims really find the bucket empty (up to 10 s
  behind). If it isn't rising, look elsewhere: queue `concurrency`, or
  `conveyor_claims_group_skipped_total` for group limits.
- A changed limit keeps the tokens left (no fresh burst). An imported queue's bucket starts full.
- Clocks: buckets refill by the claiming process's clock. A host whose clock is far behind gets
  fewer tokens than it should (never more), so keep hosts in sync.
- Who changed it: `conveyor audit --action queue.update`.

## What it costs

`npm run bench:fairness` (`bench/fairness.ts`) claims and completes jobs in one queue, keeping 10
running, on an in-process SQLite file and on PGlite. It measures only the time spent claiming.
**These are not production PostgreSQL numbers**: one connection, no network, nothing competing,
and PGlite is PostgreSQL compiled to WebAssembly. Compare the rows with each other, not with a
server. Measured once, 4 CPUs, Node v22.21.0, 72 s in all:

| Backend | Scenario | Jobs | Claims/s | ms per claim | Cost vs plain |
| --- | --- | --- | --- | --- | --- |
| SQLite (file) | plain queue | 3000 | 2731 | 0.366 | 1.00x |
| SQLite (file) | 100 groups | 3000 | 764 | 1.310 | 3.58x |
| SQLite (file) | 100 groups, group limit 2 | 3000 | 398 | 2.514 | 6.87x |
| SQLite (file) | aging (1/3 aged) | 3000 | 2309 | 0.433 | 1.18x |
| PGlite | plain queue | 600 | 97 | 10.298 | 1.00x |
| PGlite | 100 groups | 600 | 66 | 15.240 | 1.48x |
| PGlite | 100 groups, group limit 2 | 600 | 58 | 17.372 | 1.69x |
| PGlite | aging (1/3 aged) | 600 | 82 | 12.252 | 1.19x |

- Groups cost per group with jobs waiting: the claim steps through every such group (one index
  probe each) to find whose turn it is. With 100 groups that is several times a plain claim on
  SQLite.
- A group limit adds, for every group, a count of its running jobs and a look at its bucket: about
  twice the cost of groups alone here.
- Aging adds one step through the priority levels of the group whose turn it is (5 levels here):
  about 20%.
- On PGlite the plain claim itself is slow (about 10 ms). Part of that is that the plain claim
  sorts the queue's waiting jobs (`queue = ANY(...)` keeps PostgreSQL from reading the claim index
  in order), a known cost left for a later change. So the relative costs there look smaller.
- On PostgreSQL, claims on a queue with groups, group limits, aging or a rate limit also take the
  queue's lock exclusively, one at a time. That bounds such a queue's claim rate by one claim's
  time, which this single-connection bench doesn't show.

## Upgrading

The fairness features are migrations 13 to 17: what each does, which are slow on a large `jobs`
table, and how to roll back, in [upgrading.md](upgrading.md).

---

# Design notes

How the features work inside, in the order they were built. Step 1: the cluster-wide rate limit.
Step 2: job groups that take turns. Step 3: limits per group. Step 4: priority aging. Step 5:
tenants, audit, events and metrics.

## Where the rate limit state lives

Settings stay in `queues` (`rate_limit_max`, `rate_limit_interval_ms`; audited and evented by
`updateQueue` as before). The bucket is a new table, migration 13 on both backends:

```
rate_limit_buckets (queue, tokens REAL/double precision, refilled_at INTEGER/bigint, tenant_id)
  PRIMARY KEY (tenant_id, queue)
```

No row means a full bucket; the first claim that takes a token creates it. Tokens are fractional
and refill when read, never by a sweep:
`available = min(max, tokens + max(0, now - refilled_at) * max / interval)`, from the queue's
current settings. So a new limit keeps the tokens left (capped) and grants no fresh burst, and a
limit of 0 ignores the row. `now` is the caller's clock, as everywhere in the store. A clock behind
the bucket adds nothing, and `refilled_at` only moves forward. The row is runtime state: no audit
entry, no event, and `conveyor export` leaves it out (an imported queue starts full).

## Taking a token in the claim

`claimNext` takes the token in its own transaction, only from the queue that supplied the job.
Nothing is given back, and a claim that fails or finds nothing takes nothing.

- **SQLite** (under `BEGIN IMMEDIATE`): the per-queue check that skips paused and full queues
  also reads the bucket (`LEFT JOIN` on the settings row) and skips queues with less than one
  token. After the job's `UPDATE`, one upsert writes `available - 1`. The look before the lock
  does the same check, so polling a throttled queue never takes the write lock.
- **PostgreSQL**: a rate-limited queue's advisory lock is taken exclusively, like a
  concurrency-limited one, so the bucket read (under the lock) and the write after the job's
  `UPDATE` can't interleave with another claim. A limit set after the hint is caught under the
  lock and the claim restarts with the exclusive lock, as for concurrency today. If the hint
  names rate-limited queues, a second look outside any transaction drops those out of tokens, so
  a throttled poll opens no transaction.

A plain claim (no rate limit) takes no exclusive lock, reads no bucket and writes nothing extra.
On PostgreSQL, where every statement is planned (no named prepared statements), the bucket join
is kept out of its statements: it costs about 0.4 ms of planning. The hint plans in 0.55 ms, against
0.47 ms before this change. `Broker.claim` no longer reads each queue's settings before a claim
(one round trip less). A `RateLimiter` passed to the `Broker` still applies, as an extra
per-process limit (deprecated).

## Backing off when throttled

A throttled claim returns nothing, like an empty queue. Workers keep their idle backoff (`pollMs`
250 ms doubling to `maxPollMs` 5 s, reset by a job, cut short by enqueue wake-ups). Throttled
polls are cheap (see above), so they don't slow claims on other queues. Next step: the miss
carries "next token in N ms" (the bucket read has it), the worker sleeps that plus jitter instead
of doubling, and `POST /v1/leases` returns it as `Retry-After`. That touches the worker, the
broker's return type and the API, so it's not in step 1.

## Job groups: taking turns (step 2)

A job may have a group (`group`, up to 128 characters; stored as `jobs.group_key`, `''` for none),
scoped to its tenant and queue. Within a queue that has grouped jobs waiting, a claim takes the
next job of the group served longest ago; jobs without a group are one more group. Inside a
group, priority, then `run_at`, then id, as before.

**Where "served last" lives: a small table**, `job_groups (tenant_id, queue, group_key, turn)`.
A claim on a grouped queue sets its group's `turn` to the queue's highest plus one, so the lowest
turn is the group served longest ago, and a group never served (no row) goes first. Ties among
those go to the best job. A counter, not a time: claims in the same millisecond (or under a frozen
test clock) would tie. Not derived from the jobs: that needs the latest `started_at` per group,
which means an index every claim updates, and retention deletes the history. Plain queues never
touch the table. Rows are not deleted yet, so a group that has gone idle keeps its place.

**The claim.** `group_key` is part of the claim index, after the state (PostgreSQL: after the
queue, waiting jobs only). One step per group finds the groups with jobs waiting (a recursive
skip over the index), and one probe per group finds its best job. So a grouped claim costs one
probe per group with work, not per job. A queue with thousands of active groups would want a
maintained list of ready groups instead.

**Several processes at once.** SQLite: claims take turns on the write lock, so each claim sees
the turn the previous one recorded. PostgreSQL: a queue with grouped jobs is locked exclusively,
like a concurrency-limited queue, with the same effect. The order is exact, and no job is
leased twice (each lease is still a conditional `UPDATE` of a waiting job). Without the lock the
outcome would be the same, but claims at once all pick the same job, and all but one start over:
33 transactions for 8 claims in the test, against 8 with the lock. The price: claims on a grouped
queue run one at a time.

**Plain queues cost the same.** SQLite asks, under the lock, whether the queue has grouped jobs
waiting (one cached probe of the index), and reads its best job with `group_key = ''`, so the
index keeps its order. PostgreSQL's first look, outside the transaction, already asked whether
anything is due. It now asks for the largest group among the due jobs of each queue: `NULL` means
none, `''` means no groups. That is one backward step of the same index, and plans in 0.40 ms
against 0.38 ms. (Asking separately added 0.2-0.3 ms to every claim.) The claim statement itself
is unchanged. If grouped jobs arrive between the look and the claim, that one claim takes them in
the old order.

## Per-group limits (step 3)

Two optional queue settings, applied to each group of the queue on its own: `groupConcurrency`
(at most n of one group's jobs active at once) and `groupRateLimitMax` per
`groupRateLimitIntervalMs` (a token bucket per tenant, queue and group). They are changed like the
other limits (`updateQueue`, `PUT /v1/queues/:name`, `queue-set`), which also records
`queue.update` in the audit log. 0 clears one, and an unset one is absent from the settings, so a
queue without them looks exactly as before. Jobs without a group are held to the queue's own
limits only: a per-group limit is about groups, and leaving them out keeps the extra index below
to grouped jobs.

**What lives where.**

| State | Where |
| --- | --- |
| The limits | three columns of `queues` (0 = none) |
| A group's turn, when it was last served, its bucket | its `job_groups` row: `turn`, `served_at`, `tokens`, `refilled_at` (no row, or `tokens` NULL: a full bucket) |
| How many of a group's jobs are running | counted from the jobs, never kept: SQLite through the claim index (state, then `group_key`); PostgreSQL through `idx_jobs_group_active`, which holds running grouped jobs only |
| The queue's own bucket | `rate_limit_buckets`, as in step 1 |

The group bucket refills like the queue bucket (the same formula, `bucketTokens` in
`src/storage/shared.ts`; the queue bucket's is in SQL). Nothing is written for a group at a
limit; the row written for its turn (one upsert per claim, as in step 2) also takes the token.

**The claim.** On a queue with group limits, the claim reads all of its ready groups in turn order,
each with its running count and bucket, and takes the first group not at a limit. A group at its
limit, or out of tokens, is passed over, so it never holds up the groups behind it. On a queue
without group limits the claim runs step 2's statements.

**Several processes at once.** The count and the bucket are read and acted on under the lock the
claim already holds for a grouped queue: the write lock on SQLite; on PostgreSQL, the queue's
exclusive lock, which a queue with group limits now always takes (it is in the first look's
`limited`, read from the same settings row). Such a queue always takes turns, even when the first
look saw no grouped job waiting, so a grouped job that arrives in between can't be taken past its
group's limit. So the limits hold exactly. (Tests: eight claims at once from four connections,
on SQLite, PGlite and a real server, take exactly the allowed number per group, one transaction
each.)

**Plain queues cost the same.** The first look's `limited` condition has two more columns to test,
and the settings read under the lock three more columns. Both plan and run as before: 0.528 ms
against 0.533 ms, and 0.396 ms against 0.391 ms.

## Priority aging (step 4)

**The setting and the rule.** `agingMs`, an optional queue setting (absent or 0: off), changed and
audited like the other limits. A waiting job that has been ready for at least `agingMs` is *aged*:
it counts as the highest priority inside its group, and aged jobs go oldest first (`run_at`, then
id). Group turns and per-group limits are unchanged: aging only changes which job a group (or a
queue without groups) offers, never which group's turn it is.

**Across queues.** In a claim that names several queues, an aged job also comes before the other
queues' jobs that are not aged, whatever their priority, and aged jobs of different queues go
oldest first. Without this, a worker serving `a,b` would still starve `a`'s old job behind `b`'s
stream of higher-priority jobs.

**"Ready since" is `run_at`**, which is when the job last became due:
- Enqueued: its run time. Delayed or retried: the time it was given, when it is promoted. Released
  from `blocked`: the moment it was released (time spent blocked doesn't count).
- A lease that expired: the reaper sends the job to `delayed` with a retry time (or to `dead`), so
  it counts from that retry time. It doesn't come back aged.
- Released back to the queue by its worker (`release()`, for example on shutdown): in a queue with
  aging, its `run_at` moves forward by the time it was leased. The time it spent with a worker
  doesn't count; the waiting it had before it was claimed does. (A queue without aging keeps the
  old rule: a released job keeps its place exactly.)

**Finding aged jobs cheaply: no new index.** An index on ready time would be written by every job
of every queue, aging or not. Instead, the claim index orders each priority level of a group by
`run_at`, so the group's oldest waiting job is the first job of one of its levels. The claim steps
through the group's priority levels (one index probe each, like the step through groups) and takes
the oldest of their first jobs. If that one was ready before `now - agingMs`, it is the oldest aged
job; if not, no job of the group is aged. Migration 16 adds only the setting (`queues.aging_ms`).

**What it costs when on.** One more statement for each aging queue a claim names (for the group
whose turn it is, in a grouped queue), with one probe per priority level that has waiting jobs
(two for "high and low"; at most 2001, the range of priorities). On PostgreSQL the claim takes
the queue's exclusive lock, as for grouped and limited queues, so claims on an aging queue take
turns, and several processes claiming at once get the same jobs one process would. A queue with
aging off keeps its statements, and the plain claim statement's text is unchanged. The first look
tests one more column: it plans in 0.279 ms against 0.275 ms, and the settings read under the lock
in 0.185 ms against 0.180 ms (medians of 300, this session; the machine was faster than in step 3,
so compare within a pair).

## Tenants, audit, events and metrics (step 5)

**Tenants.** Every table and statement of the fairness features is keyed by tenant (the SQL audit
checks each statement), so two tenants using the same queue and group names share nothing: not
turns, not buckets (the queue's or a group's), not limits, not aging, not the group listing. A
suspended tenant is refused by the groups endpoint and by queue settings changes (403
`tenant_unavailable`), like every call through its store view. A grouped job counts toward the
tenant's unfinished-job quota like any other job. Conveyor has no way to delete a queue or purge a
tenant's data, so nothing cleans up `job_groups` and `rate_limit_buckets` rows either. They stay
(small: one row per tenant, queue and group served, and per rate-limited queue) until such an
operation exists.

**Audit.** A `queue.update` entry records what it changed (`changes`, migration 17): each setting
whose value changed, with its old and new value, `null` for an unset per-group limit or aging, for
example `{"agingMs": {"from": null, "to": 600000}}`. Pause, resume and every other entry have no
`changes`. Claims write no audit entry.

**Events.** Job events carry the job's `group` only when it has one (in the event log and the event
stream as part of the job, and in webhook bodies as `data.group`), and nothing extra otherwise. A
`job.claimed` event has `aged: true` when the job was taken because it had aged, and nothing
extra otherwise.

**Metrics.** No queue, group or tenant names as labels, and no write on any claim.

| Metric | Kept | What |
| --- | --- | --- |
| `conveyor_jobs_claimed_aged_total` | the event log, folded once | jobs claimed because they had aged |
| `conveyor_claims_throttled_total` | memory of each process, written every 10 s | claims that got no job because a queue they named was out of rate-limit tokens (with jobs due) |
| `conveyor_claims_group_skipped_total{reason}` | memory of each process, written every 10 s | claims that passed over a group at its per-group limit; `reason` is `concurrency` or `rate` |

The aged count comes from the `job.claimed` event the claim writes anyway. The other two have no
event to come from: a throttled poll writes nothing at all, and a row per claim would be a write on
every claim. So each process counts its own claims in memory, by tenant
(`SystemStore.claimStats`), and a `ClaimStatsFlusher` adds the counts to `metric_samples` every
10 seconds, in one transaction and only if there is something to add. It runs in every `Worker`
(so in `conveyor worker` and in embedded workers) and in `serve`, which also writes its own
counts before each scrape. Every serve renders the stored samples like the folded metrics, for the
scraped tenant: the counts cover every process that claims, workers included. What this costs
and leaves out:
- At most one small write per process every 10 s (none while nothing is throttled or passed over).
- Up to 10 s of delay before a worker's claims show in /metrics.
- A process that dies loses what it counted since its last write (at most 10 s). `Worker.stop()`
  and `serve`'s stop write what is left. A write that fails keeps the counts for the next one.
- Code that claims through `Broker.claim()` without a `Worker` or `serve` in the process must
  call `flushClaimStats(conveyor.system)` itself (or start a `ClaimStatsFlusher`), or its counts
  are never written.

**Tests.** Each feature's behaviour with one connection is in the fairness contract
(`test/integration/fairness-contract.ts`), which SQLite, PGlite and a real PostgreSQL server all
run. What must hold with many connections at once is in `fairness-races.test.ts` (real
PostgreSQL): rate-limit tokens spent once each, group limits held while jobs complete, a claim
racing a settings change, and claims racing releases, retries and expiries of aged jobs. The
backend-specific files keep the concurrency tests on SQLite threads and PGlite.

## Later

Not done yet: cleaning up `job_groups` rows of groups gone idle (and of deleted queues or tenants,
once those can be deleted).
