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
                           Broker  (claim / heartbeat / complete / fail)
                         /         \
              in-process Worker    HTTP worker endpoints (/v1/leases ...)

           Maintenance: reaper, delayed-job promoter, janitor, reconcile sweep
```

## Components

| Path | Responsibility |
| --- | --- |
| `src/core/conveyor.ts` | Producer API: enqueue, cancel, retry, queue settings and stats |
| `src/core/events.ts` | Typed in-process event bus, and the events the event log records (`DomainEvent`) |
| `src/core/flow.ts` | Flow validation and ordering (`planFlow`), flow status |
| `src/core/dependencies.ts` | What a running job sees of its dependencies (`dependencyResult`, `isVisibleToDependent`, `DependencyError`) |
| `src/storage/` | `Store` interface, SQLite implementation, migrations, and the logic every backend shares (`shared.ts`: the child check, flow verdicts, flow-order validation, error texts, row mapping) |
| `src/broker/broker.ts` | Lease protocol used by every kind of worker |
| `src/broker/maintenance.ts` | Reaper (expired leases), promoter (delayed → waiting), janitor (deletes old completed and cancelled jobs; dead jobs are kept), reconcile sweep (blocked jobs whose dependencies settled) |
| `src/worker/` | In-process worker, handler registry, worker-thread runner |
| `src/scheduler/` | Cron parser and the scheduler that turns schedules into jobs |
| `src/ratelimit/` | Token bucket and per-queue limiter (in memory, per process) |
| `src/webhooks/` | Delivery of job events and flow verdicts to HTTP endpoints, signing |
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
 retry():  dead | cancelled ──> waiting (blocked while a dependency is unfinished)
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
| delayed job due (promoter) | `job.promoted` (new), one per job |
| reconcile sweep | the jobs it settled, then verdicts |
| queue settings | `queue.paused` / `queue.resumed`, only when `paused` was given and changed (decided from the locked row) |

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
transaction it skips paused queues and queues at their `concurrency` limit,
takes the best waiting, due job (priority, then `run_at`, then id), marks it
active and records the `claimed` event. A job is therefore leased to one worker
at a time, and a queue's concurrency limit holds across processes.

Before taking the lock, `claimNext` runs the same selection without a
transaction and returns at once if nothing is claimable, so idle workers don't
queue up for the lock. That first look is only a hint; the decision is made
again inside the transaction.

Rate limits are enforced per process, before the claim: `Broker.claim()`
takes a token from each requested queue's in-memory bucket, leaves out queues
that have none (so they don't block the other queues), and gives back the
tokens of queues that did not supply the job. With several processes, each
has its own buckets.
Blocked jobs and the dependents of a finishing job are settled in the same transaction (see
[Dependencies](#dependencies)).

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
`dispatched_at`; migration 10 moved the verdicts no dispatcher had delivered into the log and marked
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
retention keep the dependencies of dead and cancelled jobs. Dead jobs are kept forever, so that
would pin whole job rows (payloads and results) indefinitely, where a leftover edge is a few
dozen bytes. The child check treats a missing dependency as fatal for the same reason.

### Retention

The janitor deletes completed and cancelled jobs older than the retention period, except those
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

## Webhook delivery

`WebhookDispatcher` (`src/webhooks/dispatcher.ts`) runs in `serve` only: only it needs network
access to the receivers. It loops over two passes, every `CONVEYOR_EVENT_POLL_MS` (and at once again
while a pass finds work). Nothing of it runs in the transactions that change jobs.

**Fan-out.** Every webhook is an event consumer: its cursor (`webhook:<id>` in `event_consumers`)
is created with it, in the same transaction, after the last position given, so a webhook is sent
only events after its creation (on PostgreSQL, `create` first numbers the events already
committed). A pass reads each webhook's next events and, in the transaction that moves its cursor
(`Store.consumeEvents`), writes a pending delivery for each event the webhook subscribes to (its
event types, its queues; for a flow verdict, any of the flow's jobs' queues): a crash can neither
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

There is no SSRF check on webhook URLs (private or internal addresses): only admins can create
webhooks.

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
still the delivery's lease holder (a stalled sender records nothing).

Label cardinality: the store reads the distinct queues already in `metric_samples` in the same
transaction and gives a new queue its own label only while there are fewer than
`CONVEYOR_METRICS_MAX_QUEUES`; the rest go to `queue="other"` (`capQueues`). On SQLite this is
exact (one writer). On PostgreSQL two transactions adding different new queues at once can both
see room, so the cap can be passed by a few labels; it is a bound on growth, not an exact limit.

Gauges (queue depth, deliveries, the event log) are read from the database at scrape time. A few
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

Both backends are at the same `SCHEMA_VERSION` (10). SQLite has its full history (migrations
1-10); PostgreSQL starts at a baseline that creates the version-9 schema in one step, and from then
on every migration is added to both (10: the event log; `schema-parity.test.ts` compares the two
schemas).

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
| Queue concurrency limits | Counting a queue's active jobs and activating one happen under the write lock. | Claims take a per-queue advisory lock: exclusive for a queue with a limit, so counting its active jobs and activating one can't interleave with another claim; shared for a queue without one. |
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
| Idle workers hear about new work | Polling (`minPollMs` to `maxPollMs`), plus in-process wake-ups. | `NOTIFY` in the same transaction as the change (delivered only on commit) on a channel per schema, `LISTEN` on one dedicated connection that reconnects and then wakes everything once, because notifications sent while it was down are lost. Polling stays as the fallback. |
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

- **Rate limits are per process.** Each process has its own in-memory token buckets, so N
  processes can together claim up to N times `rateLimitMax` per interval. A limited queue does
  not block the other queues in the same claim.
- **Wake-ups from other processes need PostgreSQL.** `job.enqueued` and `queue.resumed` are
  in-process events. With SQLite, a worker notices work that appears through another process (for
  example `conveyor enqueue`, or the API of a separate `serve`) only by polling, within `pollMs` to
  `maxPollMs` (5s by default). With PostgreSQL, every change that can make a job claimable sends a
  NOTIFY on the schema's channel (payload: the queue) in its own transaction, so it is delivered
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
