# Architecture

```
            producers (app code, HTTP API, CLI, scheduler)
                              |
                         Conveyor  ── EventBus ──> in-process listeners (embedding apps)
                              |
                            Store (SQLite or PostgreSQL) ── events table: every change's events,
                              |                             written in the change's transaction,
                              |                             read by webhooks, GET /v1/events, metrics
                              |
                           Broker  (claim / heartbeat / complete / fail / appendLogs)
                         /         \
              in-process Worker    HTTP worker endpoints (/v1/leases ...)
                                        |
                                   Worker over HTTP (HttpLeaseSource), or any client

           Maintenance: reaper, delayed-job promoter, janitor, reconcile sweep
```

## Components

| Path | Responsibility |
| --- | --- |
| `src/core/conveyor.ts` | Producer API: enqueue, cancel, retry, queue settings and stats; the worker registry (register, heartbeat, list, drain, resume, unroutable jobs) |
| `src/core/events.ts` | Typed in-process event bus, and the events the event log records (`DomainEvent`) |
| `src/core/flow.ts` | Flow validation and ordering (`planFlow`), flow status |
| `src/core/hours.ts` | Queue hours: weekly ranges in a time zone and blackouts, checked (`parseQueueHours`), and whether a queue is open at a moment and when that changes (`hoursAt`); see [queue-hours.md](queue-hours.md) |
| `src/core/dependencies.ts` | What a running job sees of its dependencies (`dependencyResult`, `isVisibleToDependent`, `DependencyError`) |
| `src/storage/` | `Store` interface, SQLite implementation, migrations, and the logic every backend shares (`shared.ts`: the child check, flow verdicts, flow-order validation, error texts, row mapping) |
| `src/broker/broker.ts` | Lease protocol used by every kind of worker |
| `src/broker/maintenance.ts` | Reaper (expired leases), worker sweep (stale workers and their jobs, finished drains, drain deadlines), job log pruning (the lines of finished jobs past `CONVEYOR_JOB_LOG_RETENTION_MS`), promoter (delayed → waiting), janitor (retention per queue: deletes, or archives, finished jobs past their queue's limits; dead jobs are kept unless a queue sets a limit; docs/retention.md; and old stale and left workers), expiry sweep (overdue waiting and delayed jobs → expired), reconcile sweep (blocked jobs whose dependencies settled) |
| `src/worker/` | Worker (its jobs from a `LeaseSource`: a `Broker` in process, or `HttpLeaseSource` over HTTP; optionally registered, with labels, which needs a `Broker`; drains when told), handler registry, the job log writer behind `ctx.log`, worker-thread runner |
| `src/scheduler/` | Cron parser and the scheduler that turns schedules into jobs |
| `src/ratelimit/` | An in-memory token bucket and per-queue limiter: an optional extra, per-process limit a `Broker` can be given (deprecated). Queue rate limits, groups, group limits and aging are in the store's claim: [fairness.md](fairness.md) |
| `src/webhooks/` | Delivery of job, batch and worker events and flow verdicts to HTTP endpoints, signing |
| `src/api/` | Router, auth, HTTP server and route handlers |
| `src/metrics/` | Prometheus-format metrics: the registry, metrics folded from the event log (`fold.ts`, `folder.ts`), gauges |
| `src/cli/` | `conveyor` command |

## Job states

```
 enqueue ─┬─> blocked ──(every dependency settled)──┬─> waiting
          │      │                                  └─> delayed (run_at still ahead)
          │      └──(a `fail` dependency ended dead or cancelled)──> cancelled
          ├─> delayed ──(run_at reached)──┐
          └─> waiting <───────────────────┘<──── retry(): dead | cancelled
                 │
               claim
                 ▼
               active ──complete──> completed
                 │
     fail or lease expired ──attempts left──> delayed (backoff)
                 │
                 └──no attempts left / unrecoverable──> dead

 cancel(): blocked | delayed | waiting | active ──> cancelled
 retry():  dead | cancelled | expired ──> waiting (blocked while a dependency is unfinished)
 worker sweep: active (its registered worker stale, or past its drain deadline)
               ──attempts left──> waiting (at once) | ──none left──> dead
  sweep:    waiting | delayed ──(deadline passed before it started)──> expired
```

Every transition is applied by a store update whose `WHERE` clause repeats the state (and,
for lease calls, the lease token) it starts from. A transition whose starting point changed
in the meantime (another worker, a reaper, a cancel, a retry, possibly in another process)
changes nothing and is reported: `LeaseLostError` for lease calls, `ConflictError` for cancel
and retry.

## Events and the event log

Every change to a job or a queue records its events in the `events` table (the event log, or
outbox), **in the same transaction as the change**: either both commit or neither does. This is
what lets events leave the process that made the change. Webhooks are delivered from the log (see
"Webhook delivery"), and so are the live event stream and the job metrics (see "Event stream" and
"Metrics").

**One decision, two outputs.** What a change records is decided by one pure function,
`eventsFor(transition)` in `src/storage/shared.ts`. Each store method describes what it did as a
transition (the job, its previous state, the dependents it settled, the flow verdicts it
recorded) at the end of its transaction, writes `eventsFor`'s events through one helper, and
returns them in its result (`events`). `Conveyor`, `Broker`, `Maintenance` and `Scheduler` then
publish exactly those on the `EventBus` (`Conveyor.publish`), after the call returned, that is
after commit. So the bus and the log carry the same events in the same order
(`event-log.test.ts` goes through every path on each backend and compares them). A call that
changed nothing (refused, rolled back, lease lost) records and publishes nothing.

The helper refuses to run outside the change's transaction: in SQLite, unless `tx()` is running
its function; in PostgreSQL, unless the call is inside a `Db.transaction`'s function that has
not returned yet (an async-context flag set by `wrapDb`), and not on the pool. A forced failure
of the event insert (a trigger, in the contract tests) rolls the change back with it, on every
backend (`outbox-contract.ts`).

| Change | Events, in order |
| --- | --- |
| enqueue, flow, schedule run | `job.enqueued` for each inserted job (not for one whose unique key was taken); `schedule.fired` after a schedule's job; then jobs settled at insert (`job.unblocked`, `job.cancelled`) |
| claim | `job.claimed` |
| complete | `job.completed`, then its dependents, then flow verdicts |
| fail, attempts left | `job.failed`, `job.retrying` |
| fail, no attempts left | `job.failed`, `job.dead`, then its dependents (cancelled, transitively), then verdicts |
| lease expired (reaper) | `job.reaped`, `job.failed`, then `job.retrying` or `job.dead` with its consequences |
| cancel | `job.cancelled`, then its dependents, then verdicts; `cancelFlow`: each unfinished job, dependents outside the flow, verdicts |
| retry | `job.enqueued`, then dependents brought back (`job.enqueued` from `cancelled`) |
| release | `job.released` (new) |
| tags added or removed (`addJobTags`, `removeJobTags`) | `job.tags_changed` (new), only if a tag was added or removed |
| bulk cancel or retry (`applyBulk`) | each job's events as its single cancel or retry records them, job after job; a bulk delete records none, as retention doesn't |
| delayed job due (promoter) | `job.promoted` (new), one per job |
| deadline passed (expiry sweep) | `job.expired`, one per job, earliest deadline first; then their dependents; then verdicts |
| reconcile sweep | the jobs it settled, then verdicts |
| queue settings | `queue.paused` / `queue.resumed`, only when `paused` was given and changed (decided from the locked row); then `queue.opened` / `queue.closed` when `hours` was given and the change opens or closes the queue at that moment (with its `reason`, `hours` or `blackout`; see [queue-hours.md](queue-hours.md)); then `queue.breaker_opened` (reason `forced`) or `queue.breaker_closed` (reason `reset`) for an operator's action that opened or closed the circuit breaker |
| group limit set or changed | `group.limit_set` (the limit now, and the one before: null if none) |
| group limit removed | `group.limit_removed` (the limit it had); nothing if the group had none |
| an outcome that opens or closes a circuit breaker | after the job's own events: `queue.breaker_opened` (reason `threshold` or `probe_failed`) or `queue.breaker_closed` (reason `probes_succeeded`) |

A dependent's event carries the job that caused it (`cause`). `job.progress` is **not** recorded:
progress changes too often to write each one, so it stays an in-process event of the process that
received it. Heartbeats, retention deletes and job history entries record nothing.

**Cost on the write path.** Recording events must not cost a round trip of its own. In
PostgreSQL the events go in the transaction's last statement together with what it still had to
write: the changed job's history row and the NOTIFY wake-ups (one statement of data-modifying
CTEs: `recordEvents(tx, transition, { history, wake })`). Enqueueing inserts the jobs and their
history in one statement; a completion reads the queue's concurrency limit (for the wake-up) in
its UPDATE's `RETURNING`, and takes the flows to decide from the rows in hand (a job's flow never
changes) instead of reading them again; `Broker.complete` no longer reads the job before the
conditional update. Per job (enqueue, claim, completion): 18 statements, against 22 before the
event log and 25 when it first wrote its events separately. That statement is built from plain
`VALUES` lists for the usual handful of rows (unnest() arrays only past 50): it runs in nearly
every transaction, and PostgreSQL plans and runs the `VALUES` form in about a quarter of the time.
Each event is still written twice on PostgreSQL (inserted, then updated by the sequencer with its
position): measured as WAL, sequencing is about half of what the event log adds per job. Avoiding
the second write would need positions kept outside the event row (a narrow table of their own) or
readers that go by transaction ids, both larger changes than this one. In SQLite, where statements cost
little and pages written per commit dominate, an event's position is its row id (see below), so
an event is one row in one table with no secondary index: about 1.3 pages more per commit, where
the first version wrote 3.4 more (measured as WAL bytes per job).

A row holds the event's type, the job, queue and flow it is about, an ordering key
(`job:<id>`, `queue:<name>`, `flow:<id>`, `schedule:<id>`), its time, a public `uid` (random, not
indexed: nothing looks events up by it, and every index is one more page each commit writes), its
`traceparent` (the job's) and its data as JSON: the job as it is after the
change, without its payload and lease token (and without its result, except in `job.completed`),
plus what the event adds (error, delay, time blocked, worker, cause). `job_id` has no foreign key:
an event outlives its job until it has been handled.

**Positions.** Readers go through the log by `position`, which is the order events committed
and is never reused. In SQLite the single writer assigns it on insert, inside the write lock, so
insert order is commit order; it is the row id (`id = position`, a CHECK), one past the highest
given: the highest row left, or the high-water mark in `event_sequence`, which a trigger
(`events_high_water`) saves whenever the newest event is deleted, so deleting rows never gives a
position back. Nothing on the write path writes `event_sequence` there; export writes the real
last position into it for PostgreSQL. In PostgreSQL `event_sequence` is the counter of positions
given. In PostgreSQL that doesn't hold: an identity value is drawn when a row is inserted
and transactions commit in any order, so a reader that went by id could pass an id whose
transaction commits later, and never see it. So PostgreSQL rows are inserted without a position,
and `sequenceEvents` gives positions after commit: one round at a time (a transaction-scoped
advisory lock; a round that finds it held does nothing), each round numbering the committed rows
that have none, in id order, and committing before the next can start. Positions therefore become
visible in order, and a reader that has seen position p has seen every event before it. A job's
events stay in its order: each is written while its transaction holds the job's row, so the
earlier one was committed, and visible, before the later one was even written. A rolled-back
transaction leaves no row, so nothing waits for it; a long-running transaction elsewhere doesn't
hold the sequencer back either.

**The sequencer.** On PostgreSQL, `serve` and every `conveyor worker` run an `EventSequencer`
(`src/events/sequencer.ts`): a loop that runs a round when nudged, and at least every
`CONVEYOR_EVENT_POLL_MS` (250 ms), and goes on at once while rounds come back full (500 events
each). Nudges come from the process's own commits (every event published on its bus) and from
processes that don't run a sequencer (the CLI's one-shot commands, an application embedding
Conveyor) through LISTEN/NOTIFY: in such a process the statement that writes a transaction's events
also sends `NOTIFY` (payload `*events`, which can't be a queue name) on the schema's channel,
delivered on commit, and each process's one listener connection (the one that wakes idle workers)
hands it to the sequencer. A process that runs a sequencer doesn't send it: its own sequencer
already knows, and PostgreSQL wakes every listening connection for every notifying commit, which
cost throughput when every worker did it. A nudged round that finds nothing (another process's
round held the lock) is retried once, 50 ms later. Rounds start at most every 50 ms however often it is nudged (a full round is
followed at once by the next), so its load on the database is bounded by time rather than by the
commit rate, and an event waits at most about that long for its position. Any number of
sequencers can run; at most one round runs at a time. On SQLite the sequencer does nothing.
`stop()` waits for the round in progress and closes the listener.

**Consumers.** A reader that must see every event once keeps its cursor (the position of the last
event it processed) in `event_consumers`. `registerConsumer(name, "start" | "end")` creates it
(before the oldest event left, or after the last position given). `consumeEvents(name, limit,
handle)` reads the next events after the cursor in position order, passes them to `handle`
(synchronous, no side effects), stores what it returns (webhook deliveries, metric increments) and moves the
cursor, all in one transaction: a range is processed once however many processes consume under
the name. On PostgreSQL the cursor row is locked `FOR UPDATE SKIP LOCKED` (a second process finds
it `busy` and tries again later); on SQLite `BEGIN IMMEDIATE` makes it wait its turn. A reader that
only needs to look, like a stream, uses `listEvents({ after, limit })` from an explicit position.

**Retention and the size guard.** The maintenance loop (every 60 s, in `serve` and workers)
deletes events that are both processed (at or below every consumer's cursor) and older than
`CONVEYOR_EVENT_RETENTION_MS` (7 days). With no consumer registered, nothing waits for an event, and
only the window applies. An event a consumer hasn't processed is never deleted, however old, and
neither is one still waiting for its position. The row cap (`CONVEYOR_EVENT_MAX_ROWS`, a million)
deletes processed events oldest first even inside the window once the log is over it; if the
unprocessed events alone are over it, they are kept, a warning is logged and
`conveyor_event_log_over_cap` shows how many. Positions are never reused (PostgreSQL's counter
isn't touched; SQLite's high-water trigger saves the newest position before it is deleted). Each delete reads the lowest cursor in its own statement; a cursor can only move up
meanwhile, so what it read is never too high.

**Backlog.** With only workers running, events are written and nothing consumes them: they pile
up. Every pass warns when a consumer's oldest unprocessed event is older than
`CONVEYOR_EVENT_BACKLOG_WARN_MS` (10 minutes), and when events have waited that long for a position
(no sequencer running). `/metrics` shows `conveyor_event_log_rows`,
`conveyor_event_log_unsequenced`, `conveyor_event_log_last_position`, `conveyor_event_log_over_cap`,
and per consumer `conveyor_event_consumer_backlog` and `conveyor_event_consumer_backlog_seconds`,
read from the database at scrape time.

## Claims

`Store.claimNext()` picks and leases a job in one step. In `SqliteStore` it runs
in a `BEGIN IMMEDIATE` transaction, which holds SQLite's write lock, so claims
from every connection and process sharing the file take turns. Inside the
transaction it skips paused queues, queues closed by their hours at the claim's
time (see [queue-hours.md](queue-hours.md)), and queues at their `concurrency` limit,
takes the best waiting, due job (priority, then `run_at`, then id), marks it
active and records the `claimed` event. A job is therefore leased to one worker
at a time, and a queue's concurrency limit holds across processes.

Before taking the lock, `claimNext` runs the same selection without a
transaction and returns at once if nothing is claimable, so idle workers don't
queue up for the lock. That first look is only a hint; the decision is made
again inside the transaction.

Rate limits are enforced by the claim itself, across every process: a
queue's token bucket is a row of `rate_limit_buckets`, read and written in the
claim's transaction, and only the queue that supplies the job pays a token. A
queue out of tokens is left out, so it doesn't hold up the other queues of the
claim. The claim also takes a queue's job groups in turns, applies per-group
limits and priority aging; the rules, the settings and what they cost are in
[fairness.md](fairness.md).

Concurrency groups (a job's `concurrencyKey`, a limit per tenant, queue and key) are decided in
the same claim: a job whose group is full is never leased, and the claim passes over such jobs to
the best one after them, so a full group never blocks its queue. See
[concurrency-groups.md](concurrency-groups.md) for how, on each backend, and what it costs.
Blocked jobs and the dependents of a finishing job are settled in the same transaction (see
[Dependencies](#dependencies)).

## Workers and label routing

Until schema version 13 the server didn't know which workers existed: any worker could take any
job, and a dead worker's jobs waited for their leases to run out. The worker registry adds three
things, all opt-in for the worker: a record of each worker, label routing, and drain.

**The record.** A worker registers (`POST /v1/workers`, `Conveyor.registerWorker`, or the built-in
`Worker` given a `name` or `labels`) under an id of its choosing, in its tenant: the `workers` table
is keyed by `(tenant_id, id)`, so the same id in two tenants is two workers. The row holds its
labels (sorted, without duplicates), queues, state, when it registered, last heartbeat, last state
change, a drain deadline, and what it says about itself (name, version, host, concurrency).
Registering again under the same id replaces all that and makes it active, whatever it was. A
worker that never registers has no row, and claims exactly as before: any job that requires no
labels.

**States.**

```
            register (any state)            drain                  no running job, and a heartbeat
  (none) ─────────────────────────► active ─────────► draining ───── since the drain; or the deadline ──► left
                                      ▲  ◄─────────────┘  │
                                      │      resume        │
                                      │                    │ no heartbeat for workerTimeoutMs
                                      │                    ▼  (from active or draining)
                                      └──── register ──── stale
```

Only an active worker claims. A heartbeat is accepted from an active or draining worker and
returns its state, which is how a worker hears it was drained. A stale or left worker's heartbeat
changes nothing (409: register again), and an unknown worker's is a 404.

**Stale detection without a read-then-write race.** No step reads a worker's state and then writes
on what it read. The heartbeat is one conditional `UPDATE` (`SET last_heartbeat_at =
max(last_heartbeat_at, now) WHERE state IN ('active', 'draining')`, so it never moves back). The
worker sweep, run by the maintenance loop of every `serve` and `worker` process (each
`CONVEYOR_REAPER_INTERVAL_MS`), marks stale with an `UPDATE` whose `WHERE` is the staleness
condition itself (`state IN ('active', 'draining') AND last_heartbeat_at < now - timeout`). On
SQLite it runs inside `BEGIN IMMEDIATE`, which holds the only write lock, so nothing commits
between its statements. On PostgreSQL the whole sweep is one statement: the overdue rows are
locked as they are picked (`FOR UPDATE SKIP LOCKED`), and the `UPDATE` states the condition again,
so a heartbeat that committed first keeps its worker, and one that comes after finds it stale and
changes nothing. Both cannot succeed. Several sweeps at once skip each other's rows.

**A stale worker's jobs** are taken back at once, in the sweep's transaction, without waiting for
their leases: each is waiting again from now (the attempt its claim counted stays used) or dead
with none left, its lease token is cleared (the old worker's late complete or fail is refused with
409), and it gets a history entry, a `job.released` event with reason `worker_stale` (or `job.dead`),
and an audit entry `job.stale_release` by the system. Dead jobs settle their dependents and flows
as any dead job does. The running jobs are found through `idx_jobs_worker` (running jobs by
worker), never by reading old workers.

**Drain.** An operator drains a worker (`POST /v1/workers/:id/drain`, `conveyor worker-drain`): it
is `draining`, with a deadline (`timeoutMs`, or `CONVEYOR_DRAIN_TIMEOUT_MS`). It claims nothing
more and its running jobs go on. The sweep makes it `left` once it has no running job and has sent
a heartbeat since the drain began (so a live worker has heard about it before it is counted gone),
or once the deadline passes: jobs still running then are handed over like a stale worker's, with
reason `drain_deadline` and audit `job.drain_handover`. The built-in `Worker` stops claiming when
its heartbeat says `draining`, finishes what it runs, and stops (`worker.done`, and `conveyor
worker` exits). `resume` puts a draining worker back to active. On PostgreSQL a claim holds its
worker's row `FOR SHARE` until it commits, so a drain (which updates that row) either comes before
the claim and the claim sees `draining`, or waits for the claim to commit; a draining worker the
sweep finds with no running job really has none.

**Label routing, in the claim itself.** A job may require labels (`requiredLabels`: 1-32 labels,
each 1-63 lower case letters, digits and `_ . : = -`; stored sorted and de-duplicated, as a JSON
array in `jobs.required_labels`, NULL when it requires none). The claim's statement checks them
against the worker's registry row in the claim's tenant, with nothing read beforehand:

- SQLite: `required_labels IS NULL OR NOT EXISTS (a required label not among the worker's)`, with
  `json_each` on both lists, plus `NOT EXISTS (the worker's row in a state other than active)`.
  Claims take the write lock, so no registry change slips in between.
- PostgreSQL: a CTE reads the worker's row (`FOR SHARE`), and the pick keeps
  `required_labels IS NULL OR required_labels::jsonb <@ (the worker's labels)`.

So a job requiring labels goes only to a registered, active worker that has all of them (a worker
may have more), and a job requiring none goes to any worker, registered or not. A job requiring
none passes on its NULL without looking at the worker's labels: it is stored, read, claimed and
logged as before (no `requiredLabels` key in its JSON), and costs the same (see "Bounded work" in
[operations.md](operations.md): the same statements, and on PostgreSQL the same rows read as
before labels existed). How many labels a job may require is the tenant quota `maxLabelsPerJob`
(default `CONVEYOR_MAX_LABELS_PER_JOB`, at most 32); how many workers may be active or draining,
`maxWorkers` (default `CONVEYOR_MAX_WORKERS`, unlimited). Registration counts the tenant's live
workers in its own transaction (PostgreSQL: under a lock on the tenant's row), so concurrent
registrations can't both take the last slot.

**Unroutable jobs.** A waiting job whose labels no active worker of its tenant has waits, by
design, until one registers. `GET /v1/unroutable-jobs` and `conveyor unroutable` list them, and
`conveyor_unroutable_jobs` counts them. Each call looks at the newest 1000 waiting jobs that require
labels (through `idx_jobs_labelled`), so a page can be short and still have a cursor.

**Events.** `worker.registered`, `worker.draining`, `worker.resumed`, `worker.stale` and
`worker.left` are recorded in the event log with the change that caused them (same transaction),
like job events, and reach webhooks and the event stream (`?worker=<id>` keeps one worker's).
Registrations, drains and resumes are audited with who did them.

**Retention.** Stale and left workers stay in the table (their jobs keep `workerId`) until the
janitor removes those older than `CONVEYOR_WORKER_RETENTION_MS` (7 days; 0: forever) that run
nothing. Active and draining workers are never removed. Everything that reads workers goes
through an index of the rows it can need, so old rows don't slow it down: `idx_workers_heartbeat`
(active and draining, by heartbeat: the sweep), `idx_workers_active` (the unroutable view),
`idx_workers_gone` (stale and left, by state and age: retention and counts), `idx_workers_state`
(the list by state). A list filtered by label reads at most 1000 workers a call.

**Known limitations.**

- Labels are what a worker says it has: any token with the `workers` scope can register any
  labels in its tenant, and nothing checks them against the machine. A worker that never
  registers can't take labelled jobs.
- A waiting job that requires labels nobody has sits ahead of the others in its queue: a claim
  passes over it, reading it (SQLite reads its index entry; PostgreSQL's claim already reads every
  waiting job of the queues it claims from, labels or not, to sort them: `queue = ANY(...)` can't
  walk the claim index in order, which predates labels).
- Workers are not exported by `conveyor export`: they are processes of the old database (see
  [postgres.md](postgres.md)).

## Dependencies

A job can depend on other jobs (`dependsOn`, or as part of a flow). The edges are stored in
`job_dependencies` and never change once written. Whether a job can run is worked out from its
dependencies' current states each time, so there is no counter that a missed or repeated update
could leave wrong.

### The blocked state

A job with dependencies is inserted `blocked`. `blocked` is not terminal and not claimable
(`claimNext` only takes `waiting` jobs). The *child check* decides what a blocked job does next.
The decision is `decideChild` in `src/storage/shared.ts`, so every backend decides alike; a
store runs it inside the transaction that changed the job's dependencies (`settleChild` in
`sqlite-store.ts`):

1. If a dependency was deleted, or a `fail` dependency ended `dead` or `cancelled`, the job is
   cancelled without running. `terminatedBy` names that dependency, and the job's own
   dependents are checked in turn.
2. Otherwise, if any dependency is unfinished, it stays blocked.
3. Otherwise it is released: `waiting`, or `delayed` if it was given a later run time (a
   `run_at` after the moment it became blocked, still ahead). Its `run_at` becomes the release
   time (or stays later), so time spent blocked doesn't count as queue lag or wait time. The
   release time is the clock of the process that releases it, which can be a little behind the
   clock that stamped the job (`decideRelease` in `src/storage/shared.ts`); a job that was due
   when it was created is released as `waiting` all the same.

So a job is blocked exactly when one of its dependencies is unfinished and none has failed in a
way its policy treats as fatal. A dependency that is retrying (in backoff) is unfinished, not
failed. Propagation only ever cancels: it never makes a dependent `dead`.

| `onFailure` | The dependent, when the dependency ends dead or cancelled | What it sees of it |
| --- | --- | --- |
| `fail` (default) | cancelled without running | – |
| `ignore` | released (the dependency counts as settled) | nothing |
| `continue` | released (the dependency counts as settled) | its state and error |

Enqueueing with a `fail` dependency that is already dead or cancelled is refused (409); with
`ignore` or `continue` the dependency counts as settled at once. A dependency that doesn't exist
is a validation error.

### Why unblocking can't be missed

The danger is a lost wakeup: a dependent left `blocked` with nothing left that will release it.
There are two ways to get one:

- two dependencies finish at the same moment in different processes, and each decides the
  other is still unfinished;
- a new dependent is inserted while its dependency completes: the insert reads the dependency
  as unfinished, and the completion looks for dependents before the new one exists.

Both are check-then-act races, and both are closed the same way: the check happens in the same
transaction as the change. Completing a job, marking it dead, cancelling it, cancelling a flow
and inserting jobs each run in one `BEGIN IMMEDIATE` transaction that writes the change, writes
its history entry and then runs the child check on the affected dependents against the current
states. SQLite has a single writer, and `BEGIN IMMEDIATE` takes the write lock before the first
read, so whichever transaction commits second sees the other's change. (A deferred `BEGIN`
that reads and then writes fails with `SQLITE_BUSY` instead when another connection committed
in between.) The transaction body is synchronous: the connection is shared by everything in the
process, and an `await` inside would let another caller's statements into it.

`test/integration/dependency-races.test.ts` runs these races for real: two threads with their
own connections to one file, released together by a spin barrier, hundreds of times. Planting
either race (checking before writing, or reading the dependency before the insert's
transaction) makes those tests fail within a few rounds.

Another `Store` backend needs the same guarantee. Under snapshot isolation, the first race is
write skew: it needs serializable transactions or row locks on the dependents.

As a safety net, `Maintenance` runs a reconcile sweep (every 5s by default) that runs the child
check on any blocked job whose dependencies no longer keep it blocked. It should find nothing,
and logs a warning if it does.

### Flows

`enqueueFlow` submits a graph of new jobs at once. `planFlow` checks the graph's structure and
sorts it topologically (Kahn's algorithm, keeping the given order where dependencies allow). It
rejects cycles and names their keys in run order. Jobs are created in that order, so their ids,
which sort by creation time, do too. `Store.insertFlow` then does the rest in one transaction:
it checks again that the order is topological (so the database never holds a cycle, whoever
calls it), checks the existing jobs the flow depends on, inserts the jobs, their edges and
history, and runs the child check on each job. Any failure rolls the whole flow back.

A flow's jobs carry `flow_id` and `flow_key` (unique together), and its status is derived from
their states. `cancelFlow` cancels every unfinished job of the flow directly (so none is cancelled
or released by another's cancellation), then settles their dependents outside the flow.

### Flow verdicts and webhooks

A flow gets one verdict: `flow.failed` as soon as one of its jobs is dead or cancelled,
`flow.completed` once every job has completed. The verdict has to be decided once, even when the
flow's last two jobs finish at the same moment in different processes. So the once-only check
lives where the lost-wakeup check does: in the transition's own transaction. After a change
that finishes a flow job, the same transaction looks at the flow's jobs and, if that decides a
verdict, inserts a row in `flow_events`. The flow id is the primary key, and the insert is
`ON CONFLICT DO NOTHING`, so a second verdict is impossible. Only the transaction whose insert
wrote a row reports the verdict. Of two transactions finishing the last jobs at once, the one
that commits second is the only one that sees the flow decided.

A verdict is also an event in the event log (written by the same transaction), and is delivered
to webhooks from there like any other event (see "Webhook delivery"), whichever process decided
it. (Before the event log, `flow_events` was the verdicts' own outbox, claimed through
`dispatched_at`; migration 12 moved the verdicts no dispatcher had delivered into the log and marked
them dispatched. `dispatched_at` is no longer set for new verdicts.) The race tests cover
recording and delivering under concurrency for every combination of the last two jobs completing
or dying.

### Reading dependency results

A running job sees its dependencies through one function, `dependencyResult`, and one rule,
`isVisibleToDependent`: an `ignore` dependency that ended dead or cancelled is left out, and
everything else is listed, with its result if it completed and its last error if it didn't.
In-process handlers get the list from `ctx.dependencies()` (loaded once per attempt) and single
results from `ctx.dependency(key)`, which throws a `DependencyError` for a dependency that didn't
complete. HTTP workers get summaries in the lease and pages of results from
`GET /v1/jobs/:id/dependencies`. Paging is done in SQL (`Store.listDependencyJobs(..., {
visibleOnly })`), and a store contract test checks that the SQL filter matches
`isVisibleToDependent` for every policy and state.

### Retries

`retry()` of a dead or cancelled job brings back, as `blocked`, the dependents its failure
cancelled (those whose `terminatedBy` is it), transitively. Each is then checked again, so one
with another failed `fail` dependency is cancelled again. Retrying a dependent directly while its
`fail` dependency is still dead or cancelled is refused.

A job is never retried without a dependency it was created with. Edges outlive their
dependency: `parent_id` has no foreign key, and an edge is deleted only with its dependent. So a
retry can see that a dependency is gone, and refuses with a 409 naming it. The alternatives were
recording the dependency ids on the job, which would be a second copy of the edges, or having
retention keep the dependencies of dead and cancelled jobs. Dead jobs are kept by default (forever,
unless their queue sets a limit), so that would pin whole job rows (payloads and results) indefinitely, where a leftover edge is a few
dozen bytes. The child check treats a missing dependency as fatal for the same reason.

### Retention

Per queue since schema version 18: a queue can set its own max age and max count for completed,
cancelled and dead jobs (expired ones use the cancelled limits), falling back to `CONVEYOR_RETENTION_MS` (dead jobs are kept unless the queue
says otherwise). How a pass is bounded and safe from several processes is in docs/retention.md. By
default, the janitor deletes completed, cancelled and expired jobs older than the retention period, except those
an unfinished job depends on: that job may still read their results. Once every dependent has
finished, normal retention applies, measured from when the job itself finished, so a job that was
kept past its time goes at the next cleanup. A flow verdict is deleted once its flow has no jobs
left (and it is older than the retention period). Deleting it earlier would let a later
transition record a second verdict.

### Known limitations

- There is no "retry the whole flow". Retrying a failed job brings back what its failure
  cancelled. Jobs cancelled by `cancelFlow` were cancelled directly and are retried one by one.
- A failed `ignore` or `continue` dependency that is retried after its dependent was released
  is shown to the dependent in its current state (e.g. `waiting`), not the one it was released
  on.
- A flow's verdict is final. After `flow.failed`, retrying jobs until the flow completes doesn't
  send `flow.completed`.
- Results have no size limit yet (`maxResultBytes` is a follow-up). A job with many large
  dependency results loads them all in `ctx.dependencies()`; over HTTP they are paged.
- Concurrency groups: while a group is full, every claim of its queue examines each of the group's
  waiting jobs ahead of the first claimable one (with a group lookup for each keyed one), and on
  SQLite reads their rows: measured at about 4 buffers per held job on PostgreSQL (200 held jobs:
  855 buffers against 39; see [concurrency-groups.md](concurrency-groups.md#cost)). Idle workers
  polling queues that hold only jobs of full groups pay it on every poll (on SQLite under the write
  lock). They are woken when a slot of a group comes back or a limit is raised or removed: in the
  same process always, from another process on PostgreSQL only (SQLite: by polling).

## Batches

A batch is jobs submitted as one unit (`createBatch`, `addToBatch`, `closeBatch`). Its jobs are
ordinary jobs with `batch_id` set; everything about them (claims, retries, dependencies) works as
for any job. What is new is the `batches` row: name, metadata, state, one count column per job
state, its callback, and when it was created, closed, finished and cancelled.

**States.** `open` (jobs can be added) → `running` (closed; some job unfinished) → `completed`,
`failed` or `cancelled` (closed, nothing unfinished; see "What the outcome means" below). A batch
created with its jobs starts `running`; an empty one closed finishes at once. A retry (of one job,
or of the batch) takes a finished batch back to `running`; it finishes again later.

**Where the counts live, and why they can't drift.** The counts are on the batch's row, so
reading a batch is one row, whatever its size. They are moved in the same transaction as every
change of one of its jobs, from one place: every store method that changes jobs already describes
the change as a `Transition` for `recordEvents` (the event log). `recordEvents` first applies
`batchMovesFor(transition)` (shared.ts, pure): for each batch touched, how many jobs left and
entered each state. So a transition that records its events moves its batches, a new transition
can't forget to, and one that is rolled back (its events failed, say) moves nothing. Each count
has `CHECK (>= 0)`: a bookkeeping mistake fails the transaction instead of storing a wrong number.
Retention deletes finished jobs but not their counts, so the counts always add up to every job
ever added.

**Many workers finishing jobs at once.** The counts are moved with a relative `UPDATE ... SET
jobs_completed = jobs_completed + 1` on the batch row. SQLite has one writer, so nothing
interleaves. On PostgreSQL the update takes the row's lock until commit: transactions moving the
same batch queue on it, and under READ COMMITTED each one, after waiting, applies its change to
the row the previous one committed, so no move is lost. The batch row is the last thing a
transition locks (the moves are applied in `recordEvents`, just before the events), and several
batches are locked in id order, so batch locks can't take part in a deadlock. The price is that
transitions of one batch's jobs serialize on that row for the end of their transaction (the
update, the events insert and the commit).

**Finishing exactly once.** A closed batch (`running`) finishes when its last unfinished job
finishes, with the outcome below; an empty one finishes when it is closed. The decision (`nextBatchState`) is made on the counts
the transaction's own update just returned, while it holds the row, and written with
`... WHERE state = 'running'`. Of transactions finishing a batch's last jobs at once, only the
last to take the lock sees no unfinished job left; a close racing the last job is serialized on
the same row. An open batch never finishes (`addToBatch` checks it is open under the same lock,
after inserting its jobs, so an add and a close at once are ordered too). Retrying a job of a
finished batch makes it `running` again; it finishes again when that job has.

**The finish's event and callback.** The transaction that finishes a batch (the job transition
whose moves leave nothing unfinished, or the close) writes, right after its own events, exactly
one event for that finish, `batch.completed`, `batch.failed` or `batch.cancelled`, with the
batch's id, name, outcome and final counts. If the batch has a callback, the same transaction
inserts the callback job (waiting; its payload the callback's data with `batchId` and `outcome`;
not one of the batch's jobs, and no quota refuses it) and its `job.enqueued`, and the event names
it (`callbackJobId`). All of it comes from the one decision made on the locked row, so a finish
has one event and one callback job, and a rolled-back transaction has neither. A batch reopened
by a retry records nothing; when it finishes again, that is a new finish with its own event and
callback job. Batch events are keyed `batch:<id>` in the log (a webhook gets a batch's finishes
in order) and have no queue: a webhook or stream filtered by queue doesn't get them.
`test/integration/batch-races.test.ts` races the last finishers, a close and reopening across
connections on a PostgreSQL server.

**Whole-batch cancel and retry.** `cancelBatch` is one transaction: it marks the batch cancelled
(`cancelled_at`; an open batch is closed), cancels every unfinished job directly, in one statement
(a running one loses its lease, as with `cancelJob`: its worker finds out at its next heartbeat;
if a job's write fails, the cancel is rolled back and the jobs are tried one by one, in a
transaction that is always rolled back, to name it: nothing is changed), writes
their history in one statement, settles the dependents outside the batch of those that have any
(one look for the whole batch), and writes the audit entry. The jobs' moves then finish the batch
through the usual path, so its one event is the `batch.cancelled` of that finish (with its
callback job). On PostgreSQL it locks the batch's unfinished jobs first, then the batch (the order
of every transition), so a job finishing at the same moment either commits first and is left as it
finished, or waits and finds its lease gone. `retryBatch` is one transaction too: each dead or
cancelled job, in id order, goes through the same step as `retryJob` (back to waiting, or blocked
on an unfinished dependency; dependents it cancelled come back with it), then the audit entry and
one `batch.retried` event; a finished batch runs again (its cancel forgotten) and finishes again
later with a new event. Either refuses, changing nothing, a batch with more jobs to change than
`batchOperationMaxJobs`, and a job that refuses (a ConflictError naming it); a cancel refuses a
finished batch, a retry one with nothing to retry.

**What the outcome means.** A finished batch is `cancelled` if it was cancelled as a whole since it
last started running, whatever its jobs did: a job that died before the cancel is counted as dead
in the event's counts, but the batch is `cancelled`, not `failed`, because the cancel is what
ended it. Without a batch cancel, it is `failed` if a job died, `cancelled` if a job was cancelled
on its own (and none died), and `completed` otherwise.

**Retention.** The retention sweep (`deleteFinishedBefore`) leaves every job of an unfinished
batch alone, checked when the jobs are picked and again by the delete, which sees a batch a retry
reopened meanwhile. A finished batch's removable jobs go like any other; its row stays while any
job points to it (the foreign key requires it too), and goes in the same pass, after its last jobs
(its own transaction), once it finished before the cutoff: each active tenant with such batches, a
fair share each, through the tenant's own view (every statement bound to the tenant, which the SQL
audit checks), picked with `SKIP LOCKED` on PostgreSQL. No job can join a finished batch, so none
can come to point at a batch while it goes. Nothing else goes with it, and nothing is recorded
(the `conveyor_batches` gauge reads the table at each scrape). A
removed job stays counted, in the state it was removed in: a batch whose cancelled jobs were
removed can be retried only for what is left, and finishes, after that, as `cancelled` at best.

**Bounded work.** Reading a batch is one row, whatever its size, and the calls that touch a whole
batch send a number of statements that doesn't grow with it. `test/integration/batch-bounded.test.ts`
counts the statements the store sends (each statement SQLite runs; each query PostgreSQL is sent)
for a batch of 50 and of 5000 jobs:

| One call | SQLite, 50 jobs | SQLite, 5000 jobs | PostgreSQL (PGlite), 50 | PostgreSQL (PGlite), 5000 |
| --- | ---: | ---: | ---: | ---: |
| complete the last job (the finish, its event and callback job included) | 13 | 13 | 7 | 7 |
| cancel the batch (every unfinished job) | 15 | 15 | 12 | 12 |
| read the batch and a page of 50 of its jobs | 2 | 2 | 2 | 2 |

(The work inside the statements does grow with the batch, of course: a cancel of 5000 jobs
updates 5000 rows. Before cancel was made set-based, it sent 263 and 25013 statements on SQLite,
110 and 10010 on PostgreSQL. A whole-batch retry still retries job by job, as `retryJob` does, so
it sends statements in proportion to the jobs it retries; `batchOperationMaxJobs` bounds it.)

**Export and import.** `conveyor export` (from SQLite) / `import` (into PostgreSQL) carry the batch
rows (counts, state, callback, times), every job's `batch_id`, and the tenants' batch quotas. Before
the import commits (and with `--verify-only`) it checks
each batch's counts against its jobs in the file (unfinished and dead jobs exactly; a finished
batch may count more completed and cancelled jobs than the file has, as retention removed them)
and each tenant's open batches against its batch quotas, with the importing deployment's defaults:
a file over them is refused (`ImportRefused`: the command prints the reason and exits 1), and
nothing is imported, rather than leaving a tenant over its limits.

**Locks of a whole-batch retry.** Every transition locks a batch last; `retryBatch` locks it first
on PostgreSQL. It picks the jobs to retry from the batch, and picked without the batch's lock, a
cancel committing meanwhile left the jobs it cancelled out of the retry (a state no order of the
two gives; `batch-quota-races.test.ts` found it). The price: a retry can deadlock with a job of the
same batch that completes while it is a dependency of a dead one; PostgreSQL breaks the deadlock
and the retry runs again.

## Expiry (job deadlines)

A job can have a deadline to **start** by. It is stored as `jobs.expires_at` (ms since the epoch;
NULL: none) and, for a relative one, `jobs.expire_after_ms` (the duration it is counted from). No
attempt starts at or after it; an attempt already running is never interrupted (that is
`timeoutMs`).

**States.** `expired` is terminal, like `completed`, `dead` and `cancelled`: the job frees its
unique key, counts toward no quota, and is a failure for its dependents (`fail`: cancelled,
`terminatedBy` naming it; `ignore`: released, and left out of what they see; `continue`: released,
seeing it as `expired`). In a flow the verdict is `flow.failed` with reason `cancelled` and the
expired job as `jobId` (`flow_events.reason` keeps its two values).

**When a relative deadline counts from.** Every transition that makes a job runnable sets
`expires_at` in the same statement, so a job is never waiting or delayed without its deadline:

| The job becomes runnable | `expires_at` is |
| --- | --- |
| inserted waiting | its creation + duration (a run time in the past doesn't count) |
| inserted delayed | its run time + duration |
| its last dependency settles | that moment (or its run time, if later) + duration |
| a retry after a failed attempt (`fail`, the reaper) | the retry's run time + duration |
| a released lease, a manual retry | that moment + duration |
| blocked (inserted, revived by a retry) | NULL: no deadline yet, so a blocked job whose dependencies never finish never expires |

An absolute `expiresAt` never moves. A queue's `defaultExpireAfterMs` is copied onto each job
enqueued without its own (`expireAfterMs: 0` turns it off), so changing it never changes queued jobs.

**The claim refuses it.** Both the statement that picks the next job and the one that makes it
active check `expires_at IS NULL OR expires_at > now`: an overdue job is never claimed, whether or
not the sweep has run.

**The sweep.** `Store.expireOverdue` (run by `Maintenance` every second, 500 a pass, a fair share
per tenant) finds overdue waiting and delayed jobs through `idx_jobs_expiring` (`tenant_id,
expires_at, id` where the job could still be claimed and has a deadline), marks them expired, writes
a history row and one `job.expired` event each, and settles their dependents, in one transaction.
PostgreSQL picks them `FOR UPDATE SKIP LOCKED`, then updates them by id: a job a claim holds is
left to the claim. The sweep across tenants reads the tenant list from the registry and checks
each tenant is active in the statements themselves; it writes no audit entries.

**Retry.** A dead, cancelled or expired job can be retried: back to waiting (or blocked), attempts
reset, dependents cancelled because of it revived. A relative deadline counts again; an absolute
one that has passed is refused unless the retry gives a new `expireAfterMs` or `expiresAt`. A
retry is refused, changing nothing, while a newer job holds its unique key or when the tenant's
`maxUnfinishedJobs` is full.

**Retention.** The janitor deletes expired jobs after `CONVEYOR_RETENTION_MS` like completed and
cancelled ones (`idx_jobs_finished` covers the three), not while a dependent is unfinished; the
deletion records no event, and the job's `job.expired` stays in the event log until the log's own
retention.

**Tenants, audit, metrics.** Every deadline statement is its tenant's (the SQL audit classifies
them `tenant`; none is exempt). A queue's default deadline is one of the settings in a `queue.update`
entry's `changes` (old and new value), and retrying with a new deadline writes a `job.deadline`
entry with `details` of the old and new deadline, each in the change's transaction. `conveyor_jobs_expired_total{queue}` is folded from
`job.expired`; `conveyor_jobs_overdue{queue}` is read at scrape time through `idx_jobs_expiring`.

**Races** (`test/integration/expiry-races.test.ts`, on a real server, each order forced): a claim
racing the sweep at the deadline ends claimed or expired, never both; a retry racing the janitor
and a second retry ends with exactly one retry or the deletion; two sweeps give each job one
`job.expired` and one history row; a retry and an enqueue racing for the last unfinished-job slot
leave exactly one of them done.

### Bounded work

Counted, never timed, by `test/integration/expiry-bounds.test.ts` at two sizes each (statements on
both backends, the tenant-status check of each call included; table rows and index entries read on
PostgreSQL, from PGlite's statistics, with every table analyzed as on a running server):

| Operation | Sizes | SQLite statements | PostgreSQL statements | PostgreSQL rows read | PostgreSQL index entries read |
| --- | --- | --- | --- | --- | --- |
| sweep, limit 100 | 1,000 / 10,000 overdue | 504 / 504 | 106 / 106 | 404 / 404 | 600 / 600 |
| usage view + overdue gauge | 5,000 / 50,000 expired | 10 / 10 | 9 / 9 | 1,003 / 1,003 | 0 / 0 |
| janitor, batch 100 | 1,000 / 10,000 old expired | 3 / 3 | 3 / 3 | 202 / 202 | 200 / 200 |
| claim behind overdue jobs not swept yet | 1,000 / 10,000 overdue ahead | 9 / 9 | 6 / 6 | 1,008 / 10,008 | 7 / 7 |

Two of these took work to bound. The sweep used to update its picked rows through a join the
planner could turn into a scan of every job; it now updates them by id, and history rows look their
job up by key. The usage view counts expired jobs and jobs with a deadline up to 1,000 each
(`deadlineCountsCapped: true` past that): an exact count would read every one.

**The claim is not bounded** by the overdue jobs ahead of it: it reads each waiting job it passes
in (priority, run time) order, and filters out the overdue ones, until it finds one it may take.
It can't skip them through an index: the claim's order and the deadline are different orders. It
could be fixed by having the claim expire the overdue jobs it passes (then each would be read once),
but that changes what a claim does (it would write `job.expired` events, and could come back empty
with claimable work behind a large backlog), so it wasn't done here. What bounds it in practice is
the sweep: overdue jobs stay ahead only until it reaches them (500 a second per process running
maintenance, by default). A burst of many overdue jobs at a queue's head costs each claim up to
that many rows for the seconds the sweep needs; `expireIntervalMs` and `batchSize` shorten that.

## Webhook delivery

`WebhookDispatcher` (`src/webhooks/dispatcher.ts`) runs in `serve` only: only it needs network
access to the receivers. It loops over two passes, every `CONVEYOR_EVENT_POLL_MS` (and at once again
while a pass finds work). Nothing of it runs in the transactions that change jobs.

**Fan-out.** Every webhook is an event consumer: its cursor (`webhook:<id>` in `event_consumers`)
is created with it, in the same transaction, after the last position given, so a webhook is sent
only events after its creation (on PostgreSQL, `create` first numbers the events already
committed). A pass reads each webhook's next events and, in the transaction that moves its cursor
(`Store.consumeEvents`), writes a pending delivery for each event the webhook subscribes to (its
event types, its queues and tags; for a flow verdict, any one of the flow's jobs that is in the
queues and has the tags; tags are matched against the ones the event recorded, see
[tags.md](tags.md#events-webhooks-and-the-event-stream)): a crash can neither
skip nor duplicate an event, and of several dispatchers only one holds a cursor at a time. The
delivery keeps the event's uid, position (`seq`) and ordering key. A disabled webhook's cursor
moves on without deliveries; deleting a webhook deletes its cursor (and deliveries), so retention
no longer keeps events for it. A webhook without a cursor (made before the event log) gets one at
the oldest event left.

**Delivery.** A pass leases due deliveries (`Store.claimDeliveries`): pending, due, not leased or
with an expired lease, of an enabled webhook, and not behind a pending delivery of the same
webhook with the same ordering key and an earlier position (a job's events go in order; a failed
one holds the later ones until it succeeds or is dead). The lease carries a token and lasts
`2 × CONVEYOR_WEBHOOK_TIMEOUT_MS + 1 s`, longer than an attempt can take; the attempt is counted at
the claim, so one cut short by a crash counts. The outcome is recorded only while the lease is
still held (`Store.finishDelivery`, conditional on the token): a dispatcher that stalled past its
lease, and whose delivery another one took over, records nothing. PostgreSQL picks the rows `FOR
UPDATE SKIP LOCKED` in the claiming statement; SQLite claims in one write transaction. A failed
attempt is retried after `CONVEYOR_WEBHOOK_RETRY_BASE_MS × 2^(attempt-1)` (with jitter, at most
`CONVEYOR_WEBHOOK_RETRY_MAX_MS`); after `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` the delivery is `dead`,
shown as `failed` by the API. A pending delivery out of attempts whose lease expired (its sender
died on the last one) is made dead at the next claim, without another send. Redelivery inserts a
fresh delivery of the same event (new id and attempts, no ordering key).

**At least once.** A delivery is sent again if its sender dies (or stalls past its lease) after
sending and before recording: the second send has the same delivery id and event id
(`conveyor-event-id`, and `id` in the body), so receivers can drop repeats. Two dispatchers never
hold one delivery's lease at the same time. `webhooks-e2e.test.ts` runs it end to end (serve,
`conveyor worker`, a receiver) on both backends: one signed delivery per event, retries, and a
serve killed mid-send whose delivery another serve takes over.

Webhook URLs are checked against private and internal addresses when a webhook is created and
again at every delivery, on the address connected to (`src/webhooks/address.ts`, `transport.ts`;
see security.md, "Where deliveries may go"). Only admins can create webhooks.

## Event stream

`GET /v1/events` (`src/api/event-stream.ts`) sends the event log as Server-Sent Events. Each
`serve` process has one reader of the log (the tail), which hands new events to the streams that
are live; a stream that starts behind (resuming with `Last-Event-Id` or `?after`) reads the log
itself, a page at a time at its client's pace, and joins the live ones once its cursor has reached
the tail's. Every stream keeps a cursor (the last position it looked at, matching its filters or
not) and skips what is at or below it, so nothing is sent twice at the hand-over; positions become
visible only in order, so nothing is skipped. A jump past the cursor can only be retention's doing:
the stream sends one `reset` event and carries on. Reads are single queries on the pool: a waiting
stream holds no transaction or connection. The tail polls every `CONVEYOR_EVENT_POLL_MS` and is
nudged by the process's own commits and its sequencer's rounds. Filters are `eventMatches`
(`src/events/filter.ts`), the function webhooks use. Streams are capped per process, closed when
their client lets too much pile up, and ended by `ApiServer.close()` (clients reconnect).

## Metrics

Job counters and histograms (`src/metrics/fold.ts`) are folded from the event log by an event
consumer named `metrics` (`MetricsFolder`): `foldEvents` turns a batch of events into increments
(a counter +1; a histogram observation: +1 in its bucket, +value in `sum`, +1 in `count`), and the
store adds them to `metric_samples` (`value = value + excluded.value`) in the transaction that
moves the consumer's cursor (`consumeEvents` with `metrics`). So each event is counted exactly
once, by whichever process folds it; a crash before commit folds the batch again from the same
cursor. Every `serve` folds in the background (every second) and before each scrape, then
renders the table, so every serve shows the same values. Buckets are stored uncumulated and made
cumulative when rendered, so increments from any process simply add up.

Webhook delivery latency isn't an event: the dispatcher passes its observation to
`finishDelivery`, which adds it in the transaction that records the success, and only if it is
still the delivery's lease holder (a stalled sender records nothing). Bulk actions aren't events
either: `applyBulk` adds its call's samples (`bulkSamples`: the call by outcome, jobs changed and
skipped, the apply time) in its own transaction, so a batch is counted once, when it commits; a
call that fails is counted as `failed` in a transaction of its own after the rollback.

Label cardinality: the store reads the distinct queues already in `metric_samples` in the same
transaction and gives a new queue its own label only while there are fewer than
`CONVEYOR_METRICS_MAX_QUEUES`; the rest go to `queue="other"` (`capQueues`). On SQLite this is
exact (one writer). On PostgreSQL two transactions adding different new queues at once can both
see room, so the cap can be passed by a few labels; it is a bound on growth, not an exact limit.
Every other label takes its values from a fixed list (event types; bulk actions, their outcomes
and skip reasons): never a tag, a filter or an id.

Gauges (queue depth, queue hours, deliveries, the event log, concurrency groups with a limit) are read from
the database at scrape time; the group gauges are bounded by `CONVEYOR_METRICS_MAX_GROUPS` and a
per-group waiting cap (concurrency-groups.md, "Metrics"). A few
metrics are the serve process's own: webhook attempts it made and its event streams.

## Trace context

A job keeps the W3C `traceparent` it was enqueued with (`jobs.traceparent`, normalised to version
00; an invalid one is dropped, `src/util/traceparent.ts`). Flow jobs get the flow's unless they
have their own. A retry is the same row, so it keeps it. `eventsFor` copies it onto each of the
job's events (`events.traceparent`; `schedule.fired` too); queue and flow-verdict events have none.
Fan-out copies the event's onto its delivery, and each attempt sends a `traceparent` header with the
same trace id and flags and a new random span id, so a tracing backend shows every attempt as its
own span of the producer's trace. The worker adds it to the log context of every line of the run.
Conveyor records no spans itself.

## Leases

A worker that claims a job receives a lease token and an expiry
(`leaseMs`, 30s by default). While the handler runs, the worker sends a
heartbeat every `heartbeatMs` to extend the lease. Every call that changes the
job (heartbeat, progress, complete, fail, release) must present the token, and
the store's update only applies while the job is active and still holds that
token. If the lease was lost in the meantime (reaped, cancelled, claimed by
another worker), nothing changes and the call fails with `LeaseLostError`
(HTTP 409).

If a worker crashes, its lease expires and the reaper ends it. An expired lease
counts as a failed attempt: the job is retried after its normal backoff (so a
job that keeps crashing its worker doesn't hammer the next one), and once it has
used all its attempts it goes to dead with an error like "lease expired 3 times;
worker may be crashing". Like any failure this emits `job.failed`, then
`job.retrying` or `job.dead`, as well as `job.reaped`. Delivery is therefore
**at-least-once**: handlers should be idempotent.

Every `conveyor worker` process runs a reaper, and so does `serve`. A reaper only
ends a lease that is still exactly as it read it (same token, same expiry), so a
heartbeat or completion that lands after the read wins, and a lease another
reaper already ended is left alone.

## Handlers and their signal

A worker runs a handler with an `AbortSignal`. JavaScript can't stop a running function from
outside, so what happens when the signal fires depends on the handler honouring it:

| Signal fires because | Reason | What the worker does | If the handler ignores the signal |
| --- | --- | --- | --- |
| The job ran longer than `timeoutMs` | `JobTimeoutError` | Keeps the job's lease (heartbeats go on) and waits for the handler to stop, then records the failure: retry after backoff, or dead. | The job stays active and holds its worker slot until the handler returns, however long that takes. Its result is discarded. The retry never overlaps it. |
| The lease was lost: the job was cancelled, or reaped | `LeaseLostError` | Stops waiting at once; the lease is already gone (a reaped job may already run elsewhere). The result is discarded. | It keeps running alongside whatever happens to the job next, and the loop takes new work. |
| `stop()` reached `shutdownTimeoutMs` | `WorkerShutdownError` | Releases the job (no attempt used). A job that had already timed out is failed instead. | It keeps running after `stop()` resolves, while its job is back in the queue. Exit the process after `stop()`; `conveyor worker` does. |

`stop()` hands back everything within `shutdownTimeoutMs`: jobs claimed while stopping are
released unrun, running jobs finish or are released, so no job waits out a lease expiry after a
clean shutdown. Every call to `stop()` returns the same promise.

### CPU-heavy handlers

A handler that runs synchronous CPU-heavy code blocks the event loop, and with it the worker's
heartbeats. Once the lease expires, a reaper (in any process) counts the attempt as failed and
the job is retried, possibly in another process while the first run is still going. After
`maxAttempts` such expiries the job is dead ("lease expired N times; worker may be crashing").
This is the at-least-once guarantee at work, not something the worker can prevent: it can't
heartbeat while it is blocked.

Run such work in a worker thread with `threaded(modulePath, exportName)`. The event loop stays
free, heartbeats keep the lease, and the thread is terminated when the signal aborts (timeout,
lost lease or shutdown). Raising `leaseMs` only helps if you know an upper bound for the
blocking time.

## Scheduling

Each schedule stores its `next_run_at`. The scheduler polls for due schedules,
enqueues a job (tagged with `schedule_id`) and advances `next_run_at` using the
cron expression and the schedule's IANA timezone.

Firing a slot is one atomic store step (`fireSchedule`). It checks that the schedule is still
enabled and still on that slot (a compare-and-set on `next_run_at`), applies the overlap
policy, inserts the job and moves to the next slot. So each slot fires once even with several
`serve` processes. A tick writes only `next_run_at`, `last_run_at`, `last_job_id` and
`updated_at`, and an edit writes only the fields it changes, so neither undoes the other.

### Cron expressions

Five fields: `minute hour day-of-month month day-of-week`, with lists (`1,15`),
ranges (`1-5`), steps (`*/15`, `10-50/20`), month and weekday names (`JAN`,
`MON-FRI`; `7` is also Sunday) and the macros `@yearly`/`@annually`, `@monthly`,
`@weekly`, `@daily`/`@midnight` and `@hourly`.

Day matching follows Vixie cron. A day field that starts with `*` is
unrestricted, even with a step such as `*/2`. If both day fields are
restricted, a day matching either is enough (`0 0 13 * FRI` runs on the 13th
and on every Friday). Otherwise a day must match both (`0 0 */2 * MON` runs
on odd-numbered days that are Mondays).

### Daylight-saving time

Times are wall-clock times in the schedule's timezone (`UTC` by default). When
the clocks change, what happens depends on the kind of expression:

| Expression | Example | Clocks go forward (a time is skipped) | Clocks go back (a time happens twice) |
| --- | --- | --- | --- |
| **Interval**: the minute or hour field starts with `*` | `*/15 * * * *`, `0 * * * *` | Skipped times do not run | The repeated times run again |
| **Fixed-time**: neither field starts with `*` | `30 2 * * *`, `0 9 * * MON-FRI` | Runs once, at the moment the clocks jump | Runs once, at the first occurrence |

Interval jobs therefore keep their real-time rhythm (an hourly job still runs
every 60 minutes across the change), and fixed-time jobs run exactly once on
the day of the change. For example, in `America/New_York` on 8 March 2026 the
clocks jump from 02:00 to 03:00: `30 2 * * *` runs at 03:00, and `0 * * * *`
runs at 01:00 and then 03:00. On 1 November 2026 01:00-01:59 happens twice:
`30 1 * * *` runs only at the first 01:30, while `0 * * * *` runs at both
01:00s.

## Storage

`Store` is async so other backends can implement it. The bundled
`SqliteStore` uses `node:sqlite` in WAL mode, so several processes (for example
one `serve` and several `worker` processes) can share one database file.

Every process migrates on start (unless `CONVEYOR_AUTO_MIGRATE=false`, which makes a process whose
schema is behind refuse to start; `conveyor migrate` then upgrades it, and `--status` and
`--dry-run` show what it would do), with the runner both backends share
(`src/storage/migrate.ts`). Its decisions are one pure function, `planMigration`: what to apply
next, and what to refuse (a newer database, a migration edited after it was applied, a history
that doesn't match the version). Each backend reads its state and carries out a plan in a
transaction that holds its migration lock and re-reads the state, so processes starting together
take turns and all succeed: SQLite in `BEGIN IMMEDIATE` (the version is still `user_version`),
PostgreSQL under a transaction-scoped advisory lock for its schema. Applied migrations are recorded
in `schema_migrations` with the SHA-256 of their SQL. A SQLite database migrated by an earlier
release, which has only `user_version`, gets its history recorded (without applied times) the first
time a release with the runner opens it.

Both backends are at the same `SCHEMA_VERSION` (42). SQLite has its full history (migrations
1-42); PostgreSQL starts at a baseline that creates the version-9 schema in one step, and from then
on every migration is added to both (10: token expiry and rotation; 11: tenants; 12: the event log;
13-29: fair claiming, retention, batches, the worker registry, job deadlines, see [upgrading.md](upgrading.md);
30-31: concurrency groups, see [concurrency-groups.md](concurrency-groups.md);
32: job tags; 33: their indexes; 34: schedule tags; 35: webhook tag filters; 36: archive tags; see
[tags.md](tags.md); 37: job logs, 38: their per-level counts, 39: their retention and 40: per-tenant
caps and metrics, see [job-logs.md](job-logs.md); 41: circuit breakers, see
[circuit-breaker.md](circuit-breaker.md); 42: queue hours, see [queue-hours.md](queue-hours.md); `schema-parity.test.ts` compares the two schemas).

### Tenants

(The security view of all this, what it protects against and what it doesn't, is in
[security.md](security.md); the upgrade from schema version 9 in [upgrading.md](upgrading.md).)

Every job, dependency edge, queue setting, schedule, webhook, flow verdict and API token belongs to
one tenant (`tenant_id`, schema version 11; rows from before are the `default` tenant's). The API
works in each request's token's tenant, and the CLI in `--tenant` (default `default`); see "The
API and the CLI" below.

The store is split in two (`src/storage/store.ts`):

- `TenantStore`, from `store.forTenant(id)`: everything that reads or writes a tenant's rows. Every
  statement binds `tenant_id`, so an id that belongs to another tenant (a job, a flow, a schedule, a
  webhook, a token) behaves exactly like one that doesn't exist: not found, nothing changed, and
  the same error (a dependency on another tenant's job is "not found", not "forbidden"). The id is
  a branded `TenantId`, so a plain string can't be passed for one. Rows handed to it carry no
  tenant (it sets its own) or must carry its own.
- `SystemStore` (the store itself): migrations, `forTenant`, the lookup of a token by its hash
  (the hash is the credential; the caller then checks the token's tenant), and the sweeps that
  maintenance, the scheduler and the webhook dispatcher run across tenants (expired leases,
  promotion, retention, the reconcile sweep, due schedules, pending verdicts and deliveries). Every
  row a sweep returns carries its `tenantId`, and the write that follows goes through that tenant's
  view (`Conveyor.forTenant(row.tenantId)`), so a sweep can't act on a row as the wrong tenant.

`job_events` and `webhook_deliveries` have no `tenant_id`. Each row belongs to its job or webhook
(a foreign key, `ON DELETE CASCADE`); ids are global and a row's tenant never changes (a trigger
refuses it), so the parent's tenant is the row's, and it can't go stale the way a copied column
could. They are written with `INSERT ... SELECT` from the parent's row under the tenant condition
(no parent in this tenant: nothing is written, and the call fails), read by joining the parent on
`tenant_id`, and updated only where the parent is the tenant's. This also keeps the migration from
rewriting `job_events`, the largest table.

A dependency edge can't cross tenants: besides the store's check, a trigger on both backends
refuses an edge whose child or parent (if it still exists) belongs to another tenant than the
edge's.

No write can land without a tenant. PostgreSQL's `tenant_id` columns are `NOT NULL` with no default
and a `CHECK (tenant_id <> '')` (`<table>_tenant_id_not_empty`); the migration adds them with
`DEFAULT 'default'`, which fills existing rows without rewriting the table, then drops the default. SQLite can't add a `NOT NULL` column without a default, nor drop
one, and can't rebuild `jobs` or `webhooks` inside the migration (dropping them would fire the
`ON DELETE CASCADE` of their history and deliveries: `PRAGMA foreign_keys` can't be turned off in a
transaction), so there the column has the default `''` and a trigger refuses an insert that leaves
it so. Both backends have a trigger per table that refuses any change of a row's tenant. `queues`
and `schedules` are rebuilt in SQLite (nothing references them) for their new keys. There are no
foreign keys on `tenant_id` (SQLite can't add them to existing tables), so both schemas stay alike.

Keys and indexes lead with the tenant: `queues` is keyed by `(tenant_id, name)`, schedule names are
unique per tenant, an unfinished job's unique key is `(tenant_id, queue, unique_key)`, and the claim,
listing and queue indexes start with `tenant_id`, and so do the two that promotion and retention
use to take each tenant's share (`idx_jobs_delayed`, `idx_jobs_finished`); the other sweeps'
indexes stay across tenants. On
PostgreSQL, advisory lock keys are `hashtext(schema, tenant, ...)` with the parts joined by `chr(1)`
(which no schema name, tenant id, queue name or flow id can contain), and a wake-up's payload is
`<tenant>:<queue>` (tenant ids have no `:`): a worker wakes only for its own tenant's queues.

Cursors are the last job id seen, as before; a cursor from another tenant's list is only a position
in id order, and every query it is used in binds the tenant.

**Tenants that aren't there.** Tenants are rows in `tenants` (`id`, `name`, `status`: `active` or
`suspended`), managed through the `SystemStore` (`insertTenant`, `getTenant`, `listTenants`,
`setTenantStatus`). `forTenant(id)` stays synchronous and cheap, but the view it returns is gated
(`src/storage/tenant-gate.ts`): every call first checks that the tenant exists and is active, and
fails with `TenantUnavailableError` (`not_found` or `suspended`) if not. The check is cached per
tenant for `tenantCheckMs` (default 2 s; only an `active` answer is cached, and concurrent checks
share one lookup), so a busy tenant costs one `SELECT` per interval, not one per call. A status
change through the same store is seen at once (`setTenantStatus` drops the cached answer); one made
by another process is seen within `tenantCheckMs`. `Conveyor.forTenant(id)` is `async` and checks up
front, so a caller learns at once that the tenant is missing. The sweeps skip suspended tenants'
rows (they join `tenants` on `status = 'active'`): a suspended tenant's leases aren't reaped, its
schedules don't fire, its retention doesn't run and its webhooks aren't sent until it is active
again; nothing of it is deleted or changed.

**Fair sweeps.** Promotion of delayed jobs and retention are bounded per run (`limit`), and a single
tenant with a large backlog used to take the whole batch, run after run, while another tenant's due
jobs waited. Both now take, per run, at most `tenantShare(limit, n) = max(1, ceil(limit / n))` rows
from each of the `n` active tenants that have any due, oldest first within the tenant (SQLite: a
loop over the tenants in one transaction; PostgreSQL: one statement, a `LATERAL` subquery per tenant,
`FOR UPDATE SKIP LOCKED`). A run can so exceed `limit` by at most `n - 1` rows, and a tenant's due
jobs are promoted within `ceil(backlog / share)` runs whatever the others have. The reaper, the
reconcile sweep, due schedules, verdicts and deliveries are still taken oldest first across tenants
(their batches are small and rarely full).

**Above the store.** `Conveyor` belongs to one tenant (`conveyor.tenant`, `default` if not given);
`forTenant(id)` returns the one `Conveyor` for that tenant, sharing the system store, clock, events
and config. A `Worker` belongs to its broker's tenant (`worker.tenantId`, also in its status and
log lines): it claims only that tenant's jobs, and wakes only for that tenant's queues (in process
through the events; across processes through the `<tenant>:<queue>` payload). Rate-limit buckets,
group turns and per-group buckets are keyed by tenant, queue (and group), so two tenants' queues
and groups of the same name share nothing. Every event names its tenant (jobs, flows, schedules and webhooks carry
`tenantId`; `queue.paused`/`queue.resumed`, `queue.opened`/`queue.closed` and `schedule.fired` have it as an argument;
`eventTenant(event, args)` reads it), and `events.forTenant(id)` is a view that delivers only that
tenant's events (the in-process listeners and the metrics' gauges use it; the webhook dispatcher
and the metrics counters read the event log instead, see "Tenancy of the event log"), and a
webhook only ever gets events of its own tenant (a webhook with
`queues: []`, "every queue", means every queue of its own tenant).

**The API and the CLI.** A request's tenant is its token's, and nothing else's: no header,
parameter or body field is read for it. `Authenticator.authenticate` makes one lookup per request,
`SystemStore.findCredential(hash)`: one statement that finds a tenant's token together with its
tenant's status (a `LEFT JOIN` on `tenants`), or a system token (`system_tokens`, a table of its
own: system tokens belong to no tenant). Unknown, revoked or expired tokens, and a token whose
tenant no longer exists, are `401`. A suspended tenant is `TenantUnavailableError`, which the
server maps to `403` (`tenant_unavailable`), as it does when a suspension lands while a request is
under way (the store's gate). Routes declare a tenant scope or `"system"`: a system token is
`403` on every tenant route, and a tenant token (even `admin`) is `403` on a system route. The
server then gives the handler the token's tenant's services (`TenantServices`: its `Conveyor`, a
`Broker`, a `Scheduler`, and `WebhookDispatcher.forTenant`), made
once per tenant. The handlers use nothing else, so another tenant's id is missing the way an id
that doesn't exist is: the same status and body, from the same code path (the store answers "not
found" for both). System tokens are created only by the CLI (`tokens create --system`); no route
creates one. `POST /v1/tenants/:id/tokens` mints a tenant's token.

List cursors (`src/api/cursor.ts`) are `c1.<position>.<hmac>`: the position is the store's own
cursor (a job id), and the HMAC covers the tenant, the list (route and path id) and its filters.
A cursor from another tenant, list or filter set, an edited one, or a bare job id fails the check
(`400`); `limit` isn't covered. The key is `CONVEYOR_CURSOR_SECRET`, or a random key per process.

The CLI works in `--tenant` (default `default`) for every command that reads or changes a
tenant's rows, and checks the tenant first (missing or suspended: an error, nothing done).
`tenants create|list|suspend|resume|quota|usage` manage tenants, and `audit` reads a tenant's audit log; `tokens create --tenant <id>` makes a
tenant's token and `tokens create --system` a system token. The CLI's output, JSON included, is
unchanged (rows still don't show `tenantId`).

`/metrics` is per tenant: the serving process's own tenant (`default`) is rendered from the
registry the server was given, any other tenant from a registry built on first use
(`conveyorMetrics(conveyor, { global: false })`). Every folded sample carries its tenant
(`metric_samples.tenant_id`), so a tenant's scrape counts its own jobs only; the queue-label cap is
applied per tenant. The log-wide gauges (event log size, backlogs, sequencer) and the process
counters exist once and are shown to the server's own tenant only.

**Tenancy of the event log.** Each event row has the tenant it is about (`events.tenant_id`, never
empty, immutable by trigger), set from the event itself in the transaction that records it, so a
change, its events and its audit entry commit together. Positions stay one global order (SQLite:
the row id; PostgreSQL: the sequencer, which numbers committed rows under an advisory lock, tenants
mixed), and every read of the log for a tenant filters on the tenant, so a tenant sees gaps. A
consumer belongs to a tenant (`event_consumers` is keyed by `(tenant_id, name)`) and is handed that
tenant's events only; a webhook's consumer is created in the webhook's transaction. The metrics
folder is a system consumer (`tenant_id = ''`) that reads every tenant's events. The webhook
dispatcher and the sweeps over the log cover active tenants only (a suspended tenant's webhooks
wait, with their cursors, until it is resumed). An SSE stream carries its token's tenant, and skips
(while advancing its cursor over) every event of another tenant. Transfer (`export`/`import`) carries
the event log, its counter, the consumers and the metric samples, tenant by tenant.

**Quotas.** A tenant's limits are columns of its `tenants` row (`max_unfinished_jobs`,
`max_schedules`, `max_webhooks`, `max_tokens`, `max_enqueue_per_minute`; NULL is unlimited), changed
only through the `SystemStore` (`updateTenant`), that is by system tokens and the CLI. Every write a
quota limits checks it in its own transaction, after the write, counting its own rows; over the
limit, it throws `QuotaExceededError` (`quota_exceeded`, 429 with the quota's name and limit) and the
whole transaction rolls back. What keeps two writers from both taking the last slot:

- SQLite: the write transaction starts with `BEGIN IMMEDIATE`, which holds the database's write
  lock from the start. No other write lands between the count and the commit.
- PostgreSQL: the transaction's first statement reads the tenant's quotas. If one that limits
  this write is set, a second statement locks the tenant's row (`SELECT ... FOR UPDATE`) until the
  transaction ends. Two such writes of one tenant take turns, and the second's count (a new
  statement) sees the first's committed rows. The lock is taken first, before any other row or
  advisory lock, so it can't deadlock against them. A tenant without a quota takes no lock. A
  tenant with job quotas has its enqueues serialized on its own row (other tenants aren't
  affected). A quota change (an `UPDATE` of the row) waits for the writes in flight.

Counts are bounded: `SELECT count(*) FROM (SELECT 1 ... LIMIT limit + 1)`, through indexes that
start with the tenant. Unfinished jobs use a partial index on `(tenant_id)` for the unfinished
states (SQLite is told `INDEXED BY`, since without statistics it may prefer the claim index). Jobs
created in the last minute use `(tenant_id, created_at)`. Webhooks and tokens use `(tenant_id)`, and
schedules their `(tenant_id, name)` key. `usage()` makes the same counts without the bound.
Unfinished jobs are counted whatever made them: enqueue (single, bulk, flow), a schedule firing,
a retry (and the dependents it revives). A schedule at its tenant's job quota skips that run
(`fireSchedule` returns `"quota"`) and moves on to its next slot. Claims, completions and the other
lease calls make no quota checks.

**Audit log.** `audit_log` (tenant, actor kind and token id, action, target id, time, request id,
and `details`: the values a change of settings changed, as JSON, so far only for group limits, with
their key and their limit before and after; schema version 14) is written by the store in the same transaction as the change it records: the `TenantStore` and
`SystemStore` methods that make audited changes take an optional `AuditInput`. The entry is only
written if something changed (revoking an unknown token writes none), and it rolls back with the
change (a write refused by a quota leaves none). Callers name the actor: the API a tenant's or the
system's token (`actorOf`), the CLI `cli`, and code calling the library without one `library`.
Secrets, signatures and payloads never reach it; it has no column for them (`details` holds limits
and keys only). The API's and the CLI's audit listings don't show `details` yet. A trigger refuses
every `UPDATE` on both backends, a CHECK refuses an empty tenant, and a trigger refuses the
`DELETE` of an entry at or after the retention cutoff: `audit_retention` holds one row whose cutoff
the sweep moves forward (a trigger keeps it from moving back, or the row from being deleted) in the
transaction that deletes the older entries. Maintenance deletes entries
older than `auditRetentionMs` in batches of 500, at most 20 batches a run, each its own statement.
`GET /v1/audit` reads a tenant's own entries through its `TenantStore`, and a system token's
through the `SystemStore` (every tenant's, or one's), with cursors bound to the caller and the
filter.

**Export and import.** `conveyor export` and `import` carry every table, tenants (status and
quotas), system tokens and the audit log included. The import refuses a file with a row whose
`tenant_id` isn't among the file's tenants (nothing in the schema ties the two together), and sets
the identity sequences of `job_events` and `audit_log` past the highest id it imported. The
audit log's retention cutoff (`audit_retention`) isn't exported: a restored database starts with
the migration's cutoff (0, which refuses every delete) until its first retention sweep.
`transfer-tenants.test.ts` round-trips a database with several tenants into PGlite and a server.

**Checked by.** `test/integration/tenant-contract.ts` runs on SQLite, PGlite and a PostgreSQL
server: every `TenantStore` method (a guard fails when one is added without a case) is called by
tenant B with A's ids and must behave exactly as with ids that don't exist, leaving A unchanged;
plus same names in two tenants, claims, pauses and limits, cross-tenant dependencies, schedules,
flow verdicts and deliveries, missing and suspended tenants, and the fair sweeps.
`postgres-races.test.ts` races two tenants on a server (claims on one queue name, a pause in one
tenant against claims in the other, one unique key in both). `scripts/sql-audit.ts` lists every SQL
statement in both stores with its tables and tenant condition (`docs/sql-audit.md`), and
`test/unit/sql-audit.test.ts` fails on a statement without one (and without an explicit reason),
on a stale exemption, and on an outdated report. `api-tenants.test.ts` covers the API: tokens
bound to their tenant, system tokens, `/v1/tenants`, another tenant's ids on every id route against
missing ids, cursors, and a suspended tenant's `403` on every route.

### PostgreSQL

`PostgresStore` (`src/storage/postgres/`) keeps every table in its own schema (`conveyor` by
default) and qualifies every name, so nothing depends on `search_path`. Times are `bigint`
milliseconds, read back as numbers (a value outside JavaScript's safe integers is an error, not a
rounded number). It passes the same store contract as `SqliteStore`.

PostgreSQL runs transactions at the same time, under READ COMMITTED: each statement sees what was
committed when it started. So where SQLite relies on its single writer, `PostgresStore` takes a
lock, and every decision that reads and then writes happens under it:

| Guarantee | SQLite | PostgreSQL |
| --- | --- | --- |
| A job is leased to one worker at a time | The claim's read and update run in one `BEGIN IMMEDIATE` transaction; no other writer can run in between. | The claim picks the job with `FOR NO KEY UPDATE SKIP LOCKED` (a job another claim is taking is skipped, not waited for) and activates it with an `UPDATE` that repeats `state = 'waiting'`, which PostgreSQL re-checks against the latest row. |
| Queue concurrency limits | Counting a queue's active jobs and activating one happen under the write lock. | Claims take a per-queue (per tenant) advisory lock: exclusive for a queue with a limit, so counting its active jobs and activating one can't interleave with another claim; shared for a queue without one. |
| Concurrency group limits | The group's count and the activation happen under the write lock. | A queue with a group limit is claimed under its exclusive advisory lock (like a queue with a concurrency limit), so the group's count and the activation happen with no other claim of the queue in flight. Setting or removing a limit takes the same lock exclusively, so once `setGroupLimit` returns every later claim sees it. |
| Pause is strict (once `pauseQueue` returns, no claim from that queue commits) | Pausing waits for the write lock, so a claim that read the queue as running has already committed. | Changing a queue's settings takes the queue's advisory lock exclusively, so it waits for every claim holding it (even shared); a later claim reads the queue paused. |
| Changes to a queue's settings don't undo each other | `updateQueue` reads, merges, checks and writes (only the given columns) in one `BEGIN IMMEDIATE` transaction. | `updateQueue` takes the queue's advisory lock exclusively, reads the row `FOR UPDATE` in a new statement (so it sees the update before it), merges, checks, and writes only the given columns. |
| A change's events commit with it | The event rows are written inside the change's `BEGIN IMMEDIATE` transaction. | The event rows are written through the change's transaction client, before its function returns. |
| Readers never skip an event | Positions are assigned on insert under the write lock, so in commit order. | Positions are assigned after commit by `sequenceEvents`, one round at a time under an advisory lock (see "Events and the event log"). A round killed before its commit gives nothing: its numbers were never committed, and the counter with them. |
| A range of the log is consumed once | `consumeEvents` reads the cursor, the events, writes and moves the cursor under the write lock. | The cursor row is locked `FOR UPDATE SKIP LOCKED`, and the events are read after it in a new statement. |
| Retention never deletes an unprocessed event | Under the write lock. | Each `DELETE` reads the lowest cursor in its own statement; cursors only move up. |
| Stale leases change nothing | Every lease call's `UPDATE` carries `state = 'active' AND lease_token = $token`, under the write lock. | The same `UPDATE`; after waiting for a concurrent change PostgreSQL re-checks the condition on the new row (the reaper's also repeats the expiry it read), so of a holder and a reaper exactly one changes the job. |
| One unfinished job per unique key | The partial unique index, and the holder check in the same transaction as the insert or retry. | The same index, plus a transaction-scoped advisory lock per `(queue, key)` taken by everything that makes a keyed job unfinished (insert, retry, revived dependent) before it touches the index; inserts take theirs sorted, up front. Without it an `INSERT ... ON CONFLICT` and a retry's `UPDATE` could wait on each other's uncommitted index entry (a deadlock). A unique violation on retry still runs the transaction again, and the check then refuses. |
| A dependent is settled once (no lost wakeup) | A transition and the settling of its dependents are one write transaction, so the second parent to finish sees the first finished. | A transition updates its own job, then locks each blocked dependent `FOR UPDATE` and reads its parents in a new statement: of two parents finishing at once, the second to lock the dependent sees both finished. Inserting or retrying a dependent locks its existing parents `FOR SHARE` first (a retry before it locks the job itself: parents first, like every other transaction), so a parent finishing at the same time is either seen finished or waits and then sees the new edge. |
| A flow gets one verdict | Reading the flow's states and recording the verdict share the write lock; primary key on `flow_events`. | An advisory lock per flow before reading the flow's states, and the same primary key. |
| A schedule slot fires once; overlap "skip" is atomic | The slot is compared and moved in the same write transaction. | The schedule row is locked `FOR UPDATE` with the slot in the `WHERE`: a second scheduler waits, then finds the slot moved on (stale). The overlap check, the insert and the move happen under that lock. |
| The promoter and retention don't undo other changes | They select and update under the write lock. | They pick rows in a locking CTE (once; an `IN (subquery ... LIMIT)` can be rescanned per row) and repeat their conditions in the `UPDATE`/`DELETE`; retention re-checks for unfinished dependents in a second statement. |
| Migrations run once when processes start together | `BEGIN IMMEDIATE`, then the version is read again. | A transaction-scoped advisory lock per schema, then the history is read again. |
| Idle workers hear about new work | Polling (`pollMs` to `maxPollMs`), plus in-process wake-ups. | `NOTIFY` in the same transaction as the change (delivered only on commit) on a channel per schema, `LISTEN` on one dedicated connection that reconnects and then wakes everything once, because notifications sent while it was down are lost. Polling stays as the fallback. |
| Job log caps hold exactly; appends to a job take turns; a lease that ended writes no line ([job-logs.md](job-logs.md)) | The append's `INSERT`s run one per line in one `BEGIN IMMEDIATE` transaction, against counters the triggers keep. | The job's row `FOR NO KEY UPDATE` with the lease in the `WHERE` (so every way of ending the lease waits for an append in flight, or the append finds it ended), then the tenant's usage row; one `INSERT` then decides every line against the counters. |
| A crashed client can't hold locks forever | A writer's lock ends with its process. | Locks end with the transaction; a session that stays idle inside one for `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` (60 s by default) is ended by the server, which rolls it back. No store transaction waits on anything but the database while open (`transaction-audit.test.ts` checks this); `conveyor import`, which reads its file inside its one transaction, turns the timeout off for it. |

Lock order: parents before children, and several rows of a kind in id order (a dependent is
created after its dependencies, and ids increase with creation time), so concurrent transitions
don't deadlock. Unique-key locks are the exception: an insert takes them first, a retry after the
job's row. A retry racing an insert of a job that has the same key *and* depends on the retried
job can therefore deadlock; PostgreSQL detects that after `deadlock_timeout` (1 s), and, as for
any deadlock or serialization failure, the transaction is rolled back and run again (up to 5
times). `test/integration/postgres-races.test.ts` runs each of these races between separate
connections on a real server, and its tests fail when the lock they are about is removed, with
one exception: removing only the unique-key lock leaves them green, because the unique index and
the retry's re-run still keep one holder (the lock is there to avoid the deadlock and its 1 s
wait; the race suite logs how many transactions were re-run). PGlite (used by `npm test` without a server)
has a single connection, so it can't show any of these races.

Unique keys are enforced by the database: a partial unique index allows one
unfinished job per `(queue, unique_key)`. `insertJobs` checks keys in the same
transaction as the insert and returns the existing job for a key that is taken.

## Concurrency and delivery guarantees

Conveyor runs as several processes on one SQLite file: `serve`, any number of `conveyor worker`
processes, and HTTP workers talking to `serve`. Each process also runs many async tasks on
a single connection. All of them may act on the same job at the same moment.

One rule keeps that safe: **the decision and the write are one atomic step.** Either the
operation is a store method that runs synchronously inside `BEGIN IMMEDIATE` (see
`SqliteStore.tx`), or it is a single `UPDATE` whose `WHERE` clause repeats the
precondition, with the changed-row count checked. Two details make this work:

- The transaction must not span an `await`, because every async task in the process shares
  the connection.
- `IMMEDIATE` takes the write lock first, so reads inside the transaction are current. A
  deferred transaction that reads and then writes fails with `SQLITE_BUSY_SNAPSHOT` when
  another process commits in between, and `busy_timeout` doesn't retry that.

Nothing reads state in one call and then writes by id in another.

### What is guaranteed

| Guarantee | How it is enforced | Tests |
| --- | --- | --- |
| A job is leased to one worker at a time, however many loops, HTTP workers and processes claim | `claimNext` picks and activates the job in one `BEGIN IMMEDIATE` transaction; the `UPDATE` also requires `state = 'waiting'` | `claim-race.test.ts` (processes), store contract `claimNext`, `worker.test.ts` "runs each job once when its loops claim at the same moment" |
| A queue's concurrency limit holds across processes, and paused queues are skipped | The limit and the pause are checked inside that transaction; the lock-free pre-check is only a hint | `claim-race.test.ts`, `sqlite-store.test.ts` "claimNext against a claim committed by another process", `broker.test.ts` |
| A concurrency group never has more active jobs than its limit, and a full group doesn't block its queue | The claim's `UPDATE` activates a job only if its group has room, inside that transaction (the single writer covers every process) | store contract "concurrency groups: keys and limits > claims" (every backend), `postgres-group-races.test.ts` |
| Only the current lease holder can change a running job (heartbeat, progress, complete, fail, release) | Each `UPDATE` requires `state = 'active' AND lease_token = ?`; no row changed means `LeaseLostError` | `broker-stale-worker.test.ts`, store contract "without the lease" |
| An expired lease is ended at most once, and only if it is unchanged since the reaper read it: a heartbeat or completion in between wins, and any number of reapers can run | `expireLease` requires the same token and `lease_expires_at`; only a reaper whose update applied logs and emits | `lifecycle-races.test.ts` "a reaper whose expired lease changed", `claim-race.test.ts` "reapers in several processes" |
| An expired lease is a failed attempt: retried after backoff, dead after `maxAttempts` | The reaper decides from the attempts it read; the decision is valid because the lease (and so the attempt count) is unchanged when its update applies | `maintenance.test.ts` |
| A change to a queue's settings never undoes a concurrent one (was KB-28); `queue.paused`/`queue.resumed` are recorded once per change | `updateQueue` reads, merges, checks and writes only the given columns in one transaction (see the PostgreSQL table for its locks); the events are decided from the row it read under the lock | `lifecycle-races.test.ts` "queue settings", store contract `updateQueue`, `postgres-races.test.ts` "a pause racing a concurrency change" |
| A change and its events commit together, or neither does | Every store method writes its events (`eventsFor`) inside its own transaction, through a helper that refuses to run anywhere else | `outbox-contract.ts` (a forced failure of the event insert rolls the change back), `event-log.test.ts` |
| Cancel never overwrites a completed or dead job, and a cancelled job is never claimed | `cancelJob`'s `UPDATE` requires `delayed`, `waiting` or `active`; `claimNext` requires `waiting` | `lifecycle-races.test.ts` "cancel", store contract |
| Of concurrent retries of one job, exactly one requeues it; the others get a 409 | `retryJob`'s `UPDATE` requires `dead` or `cancelled` | `lifecycle-races.test.ts` "retry" |
| At most one unfinished job per queue and unique key, across processes; a duplicate enqueue gets the existing job back, and retry can't revive a job whose key a newer job holds | Partial unique index (migrations 8 and 9); `insertJobs` and `retryJob` check the key in the same transaction as their write | `cross-process.test.ts`, `lifecycle-races.test.ts` "unique keys", store contract, `migrations.test.ts` |
| A schedule slot fires once, however many schedulers run; overlap "skip" and the enqueue see the same state; ticks and edits don't undo each other | `fireSchedule` does the slot compare-and-set on `next_run_at`, the overlap check, the insert and the move to the next slot in one transaction; ticks and edits write only the columns they change | `cross-process.test.ts`, `lifecycle-races.test.ts` "scheduler", store contract `fireSchedule` |
| Processes that open and migrate a new file at the same moment all succeed | Each migration runs in `BEGIN IMMEDIATE` after re-reading `user_version`; switching a new file to WAL is retried while it is locked | `cross-process.test.ts` "migrations across processes" |
| The retry of a timed-out job never overlaps the timed-out handler | The worker keeps the lease (heartbeating) until the handler has stopped, and only then records the failure | `worker.test.ts` "timeouts" |
| A clean shutdown hands every job back within `shutdownTimeoutMs` | Unstarted claims are released; running jobs finish or are released (failed, if already timed out); every `stop()` call returns the same promise | `worker.test.ts` "shutdown" |

`npm run stress` checks these end to end, under SIGKILLs of worker processes: one lease holder
at a time, lease calls only by the holder (no job completes twice), reaping, expired leases as
failed attempts, unique keys and the timeout rule (see `stress/README.md`). It does not use
queue concurrency limits, cancel or retry; the tests in the table cover those. `npm run bench`
measures claim throughput (see `bench/README.md`).

### What is only at-least-once

A job's handler can run more than once, and a handler must be idempotent. This happens when:

- **The worker process dies mid-run.** Its lease expires, the reaper records a failed attempt
  and the job runs again; the first run may have done part of its work.
- **A run finishes but its completion isn't recorded.** For example, the process dies between
  the handler returning and `complete()`.
- **A run fails or times out.** It is retried. For timeouts the retry starts only after the
  handler has stopped, so the runs don't overlap.
- **The handler blocks the event loop longer than `leaseMs`** (CPU-heavy synchronous code).
  Heartbeats stop, the lease expires, and the retry can run at the same time as the blocked
  run, in another process. Use `threaded()` (see "CPU-heavy handlers").
- **The lease is lost while the handler runs** (the job was cancelled, or reaped after blocked
  heartbeats) **and the handler ignores its signal.** It keeps running next to whatever happens
  to the job next.
- **`stop()` gives up on a handler that ignores its signal, and the process doesn't exit.** The
  handler keeps running while its job is back in the queue.

The result of a run whose lease was lost, or that timed out, is discarded even if the run
finishes.

### Not enforced across processes

- **Wake-ups from other processes need PostgreSQL.** `job.enqueued`, `queue.resumed`, `queue.breaker_closed`, and what
  frees a held job of a concurrency group (a job with a key leaving `active`, a limit raised or
  removed), are in-process events. With SQLite, a worker notices work that appears through another process (for
  example `conveyor enqueue`, or the API of a separate `serve`) only by polling, within `pollMs` to
  `maxPollMs` (5s by default). With PostgreSQL, every change that can make a job claimable sends a
  NOTIFY on the schema's channel (payload: `<tenant>:<queue>`) in its own transaction, so it is delivered
  only on commit; each process LISTENs on one connection outside the pool, and a worker wakes all
  its idle loops for one of its queues. A notification is only a hint (workers still poll, and
  after the listening connection comes back they look once, since notifications sent meanwhile
  were lost).
- **Lost leases are signalled, not enforced.** Conveyor can't stop a handler that ignores
  `LeaseLostError`; it only makes sure such a handler can no longer change the job.
- **One clock.** Lease expiry, run times and schedule slots compare times taken by different
  processes. With SQLite they are on one machine (WAL mode needs every process there, not on a
  network filesystem), so they share a clock. With PostgreSQL, processes can run on several hosts:
  their clocks must be synchronized (NTP). A host whose clock runs ahead by more than the time a
  lease has left can have its reaper end a live lease, and the job then runs twice.
