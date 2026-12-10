# Operations

How to run Conveyor in production: which process does what, the event log and its retention, the
warnings it gives and what to do about them, webhook delivery, the event stream, metrics, trace
context, workers (the registry, draining, unroutable jobs), and every setting. [architecture.md](architecture.md) explains how these work inside;
[postgres.md](postgres.md) covers PostgreSQL setup.

## Processes

| | `conveyor serve` | `conveyor worker` | CLI commands (`enqueue`, `cancel`, `pause`, ...) |
| --- | --- | --- | --- |
| HTTP API, including `GET /v1/events` and `/metrics` | yes | – | – |
| Runs jobs | – (HTTP workers lease through its API) | yes | – |
| Scheduler (cron schedules) | yes | – | – |
| Maintenance: reaper, worker sweep (stale workers, finished drains), promoter, expiry sweep, janitor (also old workers), reconcile sweep, event log retention and warnings | yes | yes | – |
| Event sequencer (PostgreSQL: gives committed events their positions) | yes | yes | – |
| Webhook delivery (fan-out and sending) | **yes** | – | – |
| Metrics folding (the job counters and histograms) | **yes** | – | – |
| Records events for the changes it makes | yes | yes | yes |

Every process records the events of the changes it makes, in the same transaction as the change.
Only `serve` reads them back out: it delivers webhooks and folds metrics. So:

- **Run at least one `serve`.** With only workers (and the CLI), jobs run, but no webhook is sent
  and the job metrics don't move; the events wait in the log until a `serve` runs, and then
  everything is delivered and counted (see [Backlog](#backlog-warnings)). Only `serve` needs
  network access to webhook receivers.
- **Several `serve` processes are fine.** Each webhook's fan-out and the metrics folding are event
  consumers with one cursor each in the database: of several serves, one processes a given range
  of events. Deliveries are leased with a fencing token, so two serves never send the same
  delivery at once, and a serve that stalls past its lease can't record a stale result.
- **Any number of workers**, on any host (PostgreSQL) or on the same host (SQLite: the file must
  be on a local disk, not a network filesystem).
- **Embedding**: `createRuntime()` runs what `serve` runs. An application that runs its own
  `Worker` on PostgreSQL should also run an `EventSequencer` (as `conveyor worker` does), or rely
  on a `serve` to sequence its events.

On PostgreSQL, events get their positions after commit, from the sequencer that `serve` and every
worker run (one round at a time across processes, nudged by NOTIFY from processes without one,
such as the CLI, and polling every `CONVEYOR_EVENT_POLL_MS`). On SQLite they get them on insert,
and there is no sequencer.

## The event log

Every change to a job, a queue, a flow or a concurrency group's limit records its events in the `events` table: `job.enqueued`,
`job.claimed`, `job.completed`, `job.failed`, `job.retrying`, `job.dead`, `job.cancelled`,
`job.expired`, `job.reaped`, `job.unblocked`, `job.released`, `job.promoted`, `job.tags_changed`, `queue.paused`, `queue.resumed`, `queue.opened`, `queue.closed`, `queue.breaker_opened`, `queue.breaker_closed`,
`schedule.fired`, `flow.completed`, `flow.failed`, a batch's `batch.completed`,
`batch.failed` or `batch.cancelled` each time it finishes, `batch.retried`, and a group's
`group.limit_set` and `group.limit_removed` (not
`job.progress`, which stays in-process), and `tenant.log_caps` when a tenant's own job log caps change
(not sent to webhooks).
(`queue.opened` / `queue.closed` are recorded when a change of a queue's hours opens or closes it, not
when the clock does: see queue-hours.md.)
A simple job makes three (enqueued, claimed, completed); each retry adds a few. An event row is
the job's state as JSON (no payload; the result on `job.completed`; its tags, if it has any),
typically under a kilobyte.

Each event has a **position**: the order events committed in, increasing, never reused (not even
after the newest events were deleted), the same in every process. Readers keep their place in the
log by position:

| Consumer | Created | Processes the log into |
| --- | --- | --- |
| `webhook:<id>` | with the webhook (it receives events after its creation) | pending deliveries |
| `metrics` | by the first `serve` that folds metrics (from the oldest event left) | the folded metrics (`metric_samples`) |

Event streams (`GET /v1/events`) read the log too, but keep their position in the client
(`Last-Event-Id`), not in the database: they don't hold events back.

**Retention.** Maintenance (in `serve` and every worker) prunes the log every minute:

- events older than `CONVEYOR_EVENT_RETENTION_MS` (7 days) that **every** consumer has processed
  are deleted;
- above `CONVEYOR_EVENT_MAX_ROWS` (a million) rows, processed events are deleted oldest first even
  inside the retention window;
- an event a consumer hasn't processed is **never** deleted, whatever its age or the row cap.

So the log stays small while every consumer keeps up, and grows while one doesn't. An event stream
client that was away longer than the retention gets a `reset` event and carries on from the oldest
event left.

## Backlog warnings

Maintenance checks the log on each pass and warns (log level `warn`, component `maintenance`):

| Warning | Means | What to do |
| --- | --- | --- |
| `an event consumer is behind: its events are kept until it processes them (is serve running?)` | A consumer's oldest unprocessed event is older than `CONVEYOR_EVENT_BACKLOG_WARN_MS` (10 minutes). The log names the consumer, its backlog and its age. | Start a `serve` (or check that it is healthy: its log, `/health`). For `webhook:<id>`: is the webhook's fan-out failing (serve logs)? For a webhook you no longer need, delete it (`DELETE /v1/webhooks/:id`): its cursor goes with it. |
| `events are waiting for their positions: no sequencer is keeping up (serve and conveyor worker run one)` | PostgreSQL: committed events have had no position for that long. | Run a `serve` or a `conveyor worker` (each runs a sequencer); check their logs for database errors. |
| `the event log is over its row cap: the rest are unprocessed events, which are kept until processed` | More than `CONVEYOR_EVENT_MAX_ROWS` rows, and the rest can't be deleted because a consumer hasn't processed them. | As for a consumer that is behind. Raise the cap only if the disk can take it. |

Gauges show the same (read from the database at scrape time): `conveyor_event_log_rows`,
`conveyor_event_log_unsequenced`, `conveyor_event_log_last_position`,
`conveyor_event_log_over_cap`, and per consumer `conveyor_event_consumer_backlog` (events) and
`conveyor_event_consumer_backlog_seconds` (age of the oldest unprocessed one). Alert on
`conveyor_event_consumer_backlog_seconds > 600`.

A backlog is expected while only workers run: nothing is lost, and the first `serve` to start
catches up (webhooks are then delivered late, in order, and the metrics count everything). If a
deployment has stopped running `serve` for good, the `metrics` consumer keeps every event from
then on: remove it with `DELETE FROM event_consumers WHERE name = 'metrics'` (in the Conveyor
schema, on PostgreSQL). A `serve` started later registers it again from the oldest event left, and
the folded metrics don't count what was deleted in between.

## Webhook delivery

A webhook subscribes to event types (`job.enqueued`, `job.completed`, `job.failed`,
`job.retrying`, `job.dead`, `job.cancelled`, `job.expired`, `flow.completed`, `flow.failed`, `batch.completed`,
`batch.failed`, `batch.cancelled`, `batch.retried`, `group.limit_set`, `group.limit_removed`, or `*`), and
optionally to queues and to tags (`tags`, `tagMatch`: the jobs with all, or any, of up to 5 tags,
as the event recorded them). `serve` fans each new event out to the webhooks that want it (a pending
delivery each, written in the transaction that moves the webhook's cursor) and sends what is due.

| Status (API) | Meaning |
| --- | --- |
| `pending` | Not sent yet, or waiting for its next attempt (`nextAttemptAt`). |
| `succeeded` | The receiver answered 2xx. |
| `failed` | Out of attempts (stored as `dead`): not sent again unless redelivered. |

- **Attempts.** A non-2xx answer, a network error or no answer within `CONVEYOR_WEBHOOK_TIMEOUT_MS`
  is a failed attempt. It is retried after `CONVEYOR_WEBHOOK_RETRY_BASE_MS`, doubling each time
  with jitter, up to `CONVEYOR_WEBHOOK_RETRY_MAX_MS`, for `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` attempts
  in all. An attempt cut short by a crash counts.
- **Order.** One job's events reach a webhook in the order they happened: a later event waits while
  an earlier one of the same job is pending (it goes once the earlier one succeeded or failed).
  Different jobs' events don't wait for each other.
- **At least once.** A serve that dies after sending and before recording the answer is followed by
  a second send of the same delivery (by another serve once the lease, `2 × timeout + 1 s`, runs
  out). Receivers should drop repeats by the `conveyor-event-id` header (also `id` in the body),
  which is the same for every send and redelivery of an event. Each request is signed
  (`conveyor-signature`, see the README).
- **Inspecting.** `GET /v1/webhooks/:id/deliveries` lists a webhook's deliveries with their status,
  attempts, last status code and error, next attempt, the event id and its position.
  `conveyor_webhook_deliveries{status}` counts them; `conveyor_webhook_delivery_seconds` is the
  latency from event to success.
- **Redelivery.** `POST /v1/webhooks/:id/deliveries/:deliveryId/redeliver` (admin) sends a delivery
  again as a new delivery, with its own attempts, the same body and event id. Use it for `failed`
  deliveries once the receiver is fixed.
- **Disabled webhooks** (`enabled: false`) get no deliveries for the events in between (their cursor
  moves on). A deleted webhook's deliveries and cursor are deleted with it.
- Webhook URLs may not point at private or internal addresses (checked at creation and at every
  delivery; `CONVEYOR_WEBHOOK_ALLOW_PRIVATE=true` for development). Only admins can create
  webhooks.

## Event stream

`GET /v1/events` (token with `jobs:read`) streams the log as Server-Sent Events: `id` is the
position, `event` the type, `data` the event as JSON. Clients resume with `Last-Event-Id` (or
`?after=<position>`) without gaps or repeats; filters `types`, `queue`, `tags` and `tagMatch` work
like a webhook's (tags: the ones each event recorded, so a replay matches what the live stream did).
Any `serve` can serve any client. Per `serve` process:

- at most `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) streams; more get 503;
- at most `CONVEYOR_STREAM_MAX_PER_TENANT` (50) of them for one tenant; more get 429;
- a suspended tenant's streams end (within the tenant check's interval, 2 s), and it can't open
  more;
- a stream whose client lets more than `CONVEYOR_STREAM_MAX_BUFFER_BYTES` (1 MiB) pile up is closed
  (the client reconnects with its last id); `conveyor_event_streams_closed_slow_total` counts them;
- a heartbeat comment every `CONVEYOR_STREAM_HEARTBEAT_MS` (15 s), so idle connections survive
  proxies; it carries the position looked at, so a client with narrow filters doesn't rescan.

Behind a reverse proxy, turn response buffering off for this path (Conveyor sends
`x-accel-buffering: no` for nginx) and allow long-lived responses (longer read timeout than the
heartbeat). Stopping a `serve` ends its streams; clients reconnect elsewhere.
`conveyor_event_streams` and `conveyor_event_stream_bytes_total` are per serve.

## Metrics

`GET /metrics` (no token) in Prometheus text format.

**Job metrics are global totals.** The counters and histograms below are folded from the event log
into the database, each event once, and every `serve` renders the same values from there, including
what workers and the CLI did in other processes. **Don't `sum()` them across serve instances**: with
two serves that counts every job twice. Scrape one, or aggregate with `max()` (or `max by (queue)`).
They are in the database, so they survive restarts and don't reset when a serve does.

| Metric | Type | Labels |
| --- | --- | --- |
| `conveyor_jobs_enqueued_total` (a retry counts again), `conveyor_jobs_completed_total`, `conveyor_jobs_failed_total` (attempts), `conveyor_jobs_dead_total`, `conveyor_jobs_reaped_total`, `conveyor_jobs_cancelled_by_dependency_total`, `conveyor_jobs_expired_total` (from `job.expired`) | counter | `queue` |
| `conveyor_flows_finished_total` | counter | `event` |
| `conveyor_batches_finished_total` | counter | `outcome` |
| `conveyor_batch_duration_seconds`: from a batch's creation to its finish | histogram | none |
| `conveyor_worker_jobs_released_total`: running jobs the worker sweep took from stale or drained workers (waiting again, or dead) | counter | `queue`, `reason` (`worker_stale`, `drain_deadline`) |
| `conveyor_job_wait_seconds`: from due (enqueue or run time) to start | histogram | `queue` |
| `conveyor_job_duration_seconds`: from start to completion | histogram | `queue` |
| `conveyor_job_blocked_seconds`: waiting on dependencies | histogram | `queue` |
| `conveyor_webhook_delivery_seconds`: from the event to a successful delivery | histogram | `queue` (the event's; none for flow verdicts) |
| `conveyor_bulk_calls_total`: bulk action batches (not previews) | counter | `action`, `outcome` (`done`, `more`, `quota`, `failed`) |
| `conveyor_bulk_jobs_changed_total`, `conveyor_bulk_dependents_changed_total`: jobs bulk actions changed, and dependents changed with them | counter | `action` |
| `conveyor_bulk_jobs_skipped_total`: jobs bulk actions matched and left alone | counter | `action`, `reason` |
| `conveyor_bulk_apply_seconds`: a bulk call's apply step, lock waits included | histogram | `action` |
| `conveyor_breaker_opened_total`: a queue's circuit breaker opened | counter | `queue`, `reason` (`threshold`, `probe_failed`, `forced`) |
| `conveyor_breaker_probes_total`: outcomes of its probes (jobs claimed while half-open) | counter | `queue`, `outcome` (`succeeded`, `failed`) |

Histograms have fixed buckets, so `histogram_quantile(0.95, rate(conveyor_job_wait_seconds_bucket[5m]))`
works (wrapped in `max without (instance)` if several serves are scraped). Each scrape folds what
is new first, so values are current; a serve also folds every second in the background.

At most `CONVEYOR_METRICS_MAX_QUEUES` (100) queues get their own `queue` label; the metrics of
queues first seen after that are counted under `queue="other"`. On PostgreSQL the limit can be
passed by a few labels when new queues appear at the same moment.

**Bulk action metrics** aren't folded from events: each call adds them in its own transaction, so
a batch is counted once, when it commits. A call that fails is rolled back and then counted as
`outcome="failed"` (best effort: if that write fails too, it isn't counted). They have no `queue`
label, and no label takes a value from a tag, a filter or anything else a caller sends. That keeps
the series bounded: at most 12 call series, 3 + 3 changed, 15 skipped and 3 histograms per tenant
(see docs/tags.md, "Metrics of bulk actions"). To see what a particular call did (its filter,
tags included), read its audit entry (`jobs.bulk_*`, with `details`).
**Job logs** (per tenant, no labels: six series for each tenant's scrape, whatever it runs; read
from the tenant's one counters row, never the lines): `conveyor_job_log_lines`,
`conveyor_job_log_bytes`, `conveyor_job_log_tenant_cap_bytes` (gauges),
`conveyor_job_log_dropped_lines_total`, `conveyor_job_log_pruned_lines_total`,
`conveyor_job_log_capped_jobs_total` (counters, over the tenant's whole life). Alert on
`conveyor_job_log_bytes / conveyor_job_log_tenant_cap_bytes > 0.9` (the tenant is about to drop
lines), and on a rising `rate(conveyor_job_log_dropped_lines_total[5m])`.

**Gauges** are read from the database at scrape time, so they are also the same in every serve:
`conveyor_queue_jobs{queue,state}`, `conveyor_queue_hours_open{queue}` (1 open, 0 closed by its hours;
only queues with hours), `conveyor_breaker_state{queue}` (only queues with a circuit
breaker: 0 closed, 1 half-open, 2 open, 3 forced open, as the API and the CLI show it),
`conveyor_jobs_overdue{queue}`, `conveyor_webhook_deliveries{status}`, `conveyor_event_log_*`,
`conveyor_event_consumer_backlog*`, `conveyor_workers{state}` (stale and left counted up to 10000
each) and `conveyor_unroutable_jobs` (among the 1000 newest waiting jobs that require labels, read
through their index). Old worker rows don't slow these down: what they read goes through partial
indexes of the active workers and of the stale and left ones (by state and age), each read
bounded by a limit. A worker's id, name
and labels are never label values (they are unbounded).

**Fairness** (docs/fairness.md): `conveyor_jobs_claimed_aged_total` is folded from the event log
like the job counters. `conveyor_claims_throttled_total` and
`conveyor_claims_group_skipped_total{reason}` are counted in memory by every process that claims
and written to the database every 10 s, so they cover workers too and can lag by up to 10 s.

**Concurrency group gauges** (also at scrape time, per tenant): `conveyor_group_jobs{queue,key,state}`
(`active`, and `waiting` counted up to 1,000: a value of 1,000 means at least that many),
`conveyor_group_limit{queue,key}` (the limit), and `conveyor_group_metrics_truncated` (1 when
the tenant has more group limits than got series). Only groups with a limit are shown, at most
`CONVEYOR_METRICS_MAX_GROUPS` (50) of them: every full group first (running at or above its limit),
then the others in queue and key order, so a full group is never the one left out unless more than
that many are full. Three series per group: 50 groups are 150 series per tenant (200 in this
release, which also emits the limit under its earlier metric name for one release: see
[upgrading.md](upgrading.md)). The scrape reads
the tenant's running jobs with a key, the chosen groups' limits by key, and each chosen group's
waiting jobs up to the cap through the group indexes, so at most 50 × 1,000 waiting entries
whatever the backlog; it never scans the queues (measured in docs/concurrency-groups.md, "Metrics").
A group is full when `conveyor_group_jobs{state="active"} >= ignoring(state) conveyor_group_limit`;
alert when that holds for long while its `conveyor_group_jobs{state="waiting"}` grows. `key` is the job's key
as given, visible to whoever can scrape the tenant's metrics: don't put secrets in keys.
Alert on a breaker holding a queue with `conveyor_breaker_state >= 2`.

**Per-process metrics** describe the serve being scraped (these you can sum):
`conveyor_webhook_attempts_total{outcome}`, `conveyor_event_streams`,
`conveyor_event_stream_bytes_total`, `conveyor_event_streams_closed_slow_total`.

## Trace context

Give a job a W3C `traceparent` when it is enqueued: the `traceparent` header of `POST /v1/jobs`,
`/v1/jobs/bulk` and `/v1/flows` (every job of the flow), `conveyor enqueue --traceparent`, or
`traceparent` in `enqueue()` / `enqueueFlow()`. An invalid value is ignored (the job has none), not
refused. Then:

- the job keeps it, across retries (`traceparent` in the job's JSON);
- its worker's log lines for the run carry it (`traceparent` field), so logs join the trace;
- every event of the job has it (`traceparent` in the event stream's data);
- each webhook attempt for those events sends a `traceparent` header with the same trace id and a
  new span id.

Conveyor doesn't record spans itself. Queue and flow-verdict events have no trace.

## Batches

A batch's state and per-state counts are one row (`GET /v1/batches/:id`, `conveyor batch-show`):
reading it never scans its jobs. What to watch and set:

- **Quotas.** `maxOpenBatches` (batches open or running) and `maxJobsPerBatch` (jobs ever added to
  one batch) per tenant, checked when a batch is created or a job joins one (429 `quota_exceeded`,
  nothing stored). A tenant that sets none gets the deployment's defaults,
  `CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` (1000) and `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH` (100000); `0`
  there is unlimited. `conveyor tenants quota <id> --max-open-batches n|default`. Usage:
  `conveyor tenants usage <id>`, `GET /v1/usage` (`openBatches`, `largestOpenBatch`, and `limits`:
  what applies). A batch's callback job is never refused by a quota.
- **Limits per call.** `CONVEYOR_BATCH_MAX_JOBS` (10000): jobs one create or add may bring;
  `CONVEYOR_BATCH_OPERATION_MAX_JOBS` (10000): jobs one whole-batch cancel or retry may change (a
  batch with more is refused, unchanged: cancel it in parts by cancelling jobs, or raise it).
- **Metrics.** `conveyor_batches{state}` (gauge, read at scrape time),
  `conveyor_batches_finished_total{outcome}` and `conveyor_batch_duration_seconds` (folded from the
  finish events). No batch id or name is ever a label.
- **Retention.** `CONVEYOR_RETENTION_MS` applies to a batch's jobs once it has finished (never while
  it is open or running, however old they are), and to the finished batch itself once none of its
  jobs is left (a dead job keeps it). The counts outlive the jobs. Nothing is recorded.
- **Audit.** Batch create, close, cancel and retry are audited (`batch.create`, `batch.close`,
  `batch.cancel`, `batch.retry`); a job joining a batch isn't.

## Workers

Workers that register (the built-in worker started with `--name` or `--label`; HTTP workers with
`POST /v1/workers`) are in the registry: `conveyor workers`, `GET /v1/workers`. Workers that don't
register run as before, taking only jobs that require no labels. How it works inside:
[architecture.md](architecture.md#workers-and-label-routing).

**Settings** (in [Settings](#settings)): `CONVEYOR_WORKER_TIMEOUT_MS` (30 s: no heartbeat for this
long and a worker is stale, and its running jobs are taken back at once), `CONVEYOR_DRAIN_TIMEOUT_MS`
(5 minutes: a drain's default deadline), `CONVEYOR_WORKER_RETENTION_MS` (7 days: how long stale and
left workers stay listed), and the quota defaults `CONVEYOR_MAX_WORKERS` and
`CONVEYOR_MAX_LABELS_PER_JOB`. Keep the worker timeout well above the heartbeat interval
(`CONVEYOR_HEARTBEAT_MS` for the built-in worker; an HTTP worker's own): a worker that misses one
heartbeat under load should not lose its jobs. The sweep runs with the reaper, every
`CONVEYOR_REAPER_INTERVAL_MS`, in every `serve` and `worker`, so a dead worker's jobs are back within
about timeout + interval.

**Quotas** (per tenant; `conveyor tenants quota <id> --max-workers n --max-labels-per-job n`, or
`default`): `maxWorkers` limits the workers active or draining at once (a worker registering again
under its id never takes a second slot; stale and left ones hold none), `maxLabelsPerJob` the labels
one job may require (0-32). Over either, the call gets 429 `quota_exceeded`. `conveyor tenants usage
<id>` shows the workers counted and the retention.

**Draining a worker** (deploys, scaling down): `conveyor worker-drain <id> [--timeout ms]` (or
`POST /v1/workers/:id/drain`). The worker takes no new job and finishes those it runs; the built-in
worker then exits by itself. `conveyor worker-show <id>` shows it and its running jobs; it is `left`
once it has none (and has heard about the drain), or at the deadline, when what it still runs is
handed over to other workers (each job uses an attempt). `conveyor worker-resume <id>` cancels a
drain. A stale or left worker can't be drained or resumed: it must register again (a restarted
worker does).

**Unroutable jobs.** A waiting job that requires labels no active worker of its tenant has waits
until one registers: nothing fails it. Watch `conveyor_unroutable_jobs`, and list them with
`conveyor unroutable` (or `GET /v1/unroutable-jobs`). What to do: start (or resume) a worker with
those labels; or, if the labels were a mistake, cancel the jobs and enqueue them again with the
right ones (labels can't be edited). `conveyor workers --label <l>` shows who has a label.

**Metrics**: `conveyor_workers{state}` (registered workers by state; stale and left counted up to
10000 each), `conveyor_unroutable_jobs` (among the 1000 newest waiting jobs that require labels)
and `conveyor_worker_jobs_released_total{queue,reason}` (jobs taken from stale workers,
`worker_stale`, or handed over at a drain deadline, `drain_deadline`). A growing
`conveyor_workers{state="stale"}` with jobs released means workers die or stall; check their
heartbeats against `CONVEYOR_WORKER_TIMEOUT_MS`.

**Retention.** The janitor (every `serve` and `worker`, with the finished-job cleanup) removes stale
and left workers that went so longer than `CONVEYOR_WORKER_RETENTION_MS` ago and run nothing. Their
jobs keep their `workerId`, and the audit and event logs keep their history. `0` keeps them
forever: the reads below stay bounded anyway, but the table grows.

### Bounded work

The registry's calls and the claim do the same work however many rows are around them.
`test/integration/bounded-work.test.ts` measures each call at two sizes by counts, not time: the
statements sent, and on PostgreSQL (PGlite) the rows read (sequential scan rows plus index entries,
from the statistics collector); on SQLite, where rows read can't be measured, every statement's
query plan is also compared and must not scan `jobs` or `workers` in full. Results (the smaller
size / the larger):

| Call | Sizes | SQLite: statements | PostgreSQL: statements, rows read |
| --- | --- | --- | --- |
| claim a labelled job (the worker has the labels) | 1000 / 10000 waiting labelled jobs | 10 / 10 | 7, 1011 / 7, 10011 ¹ |
| claim a job requiring no labels, beside as many labelled ones | 1000 / 10000 of each | 10 / 10 | 7, 3008 / 7, 30008 ¹ |
| heartbeat | 1000 / 10000 workers | 1 / 1 | 1, 1 / 1, 1 |
| register a worker | 1000 / 10000 workers | 6 / 6 | 5, 1 / 5, 1 |
| drain a worker | 5000 / 50000 old workers | 5 / 5 | 4, 2 / 4, 2 |
| resume a worker | 5000 / 50000 old workers | 5 / 5 | 4, 4 / 4, 4 |
| worker sweep with nothing to do | 5000 / 50000 old workers | 6 / 6 | 3, 1 / 3, 1 |
| count unroutable jobs | 5000 / 50000 old workers | 1 / 1 | 1, 21 / 1, 21 |
| a page of active workers | 5000 / 50000 old workers | 1 / 1 | 1, 2 / 1, 2 |
| a page of draining workers | 5000 / 50000 old workers | 1 / 1 | 1, 3 / 1, 3 |
| a page of stale workers | 5000 / 50000 old workers | 1 / 1 | 1, 51 / 1, 51 |
| a page of stale workers, after many that have left | 5000 / 50000 left workers | 1 / 1 | 1, 51 / 1, 51 |
| a page of workers with a label no old one has | 5000 / 50000 old workers | 2 / 2 | 2, 2000 / 2, 2000 |

¹ PostgreSQL's claim picks its job by sorting the waiting jobs of the queues it claims from
(`queue = ANY(...)` can't walk the claim index in order), so it reads them all. That is how it
worked before labels. Measured with the same setup on the code before the registry and on this
release, the tenant's status check included: a claim of one of 1000 / 10000 jobs requiring nothing
reads 1009 / 10009 rows on both, and 3009 / 30009 beside as many jobs in another queue, on both
(8 statements each). Labels add the worker's row, read once. The test checks exactly that: the same statements as the same claim of
jobs requiring no labels, and at most one more row read, at both sizes. Registering with a
`maxWorkers` limit also counts the tenant's live workers, up to the limit.

## Job deadlines (expiry)

A job enqueued with `expireAfterMs` (counted from when it becomes runnable) or `expiresAt` (a time)
must start by then, or it is never run: see [Expiry](architecture.md#expiry-job-deadlines) for the
rules. What an operator sees and sets:

- **Queue defaults.** `PUT /v1/queues/:name {"defaultExpireAfterMs": 3600000}` or `conveyor
  queue-set <q> --default-expire-after 1h` gives jobs enqueued without a deadline of their own
  one; `0` clears it. The default is copied onto each job when it is enqueued: changing it never
  changes queued jobs. Queue bodies show `defaultExpireAfterMs` only while it is set.
- **The sweep.** Every process that runs maintenance (`serve` and each worker) marks overdue
  waiting and delayed jobs `expired` every second, up to 500 a pass, a fair share per tenant, and
  publishes a `job.expired` for each. Claims refuse overdue jobs whether or not it has run. A
  suspended tenant's jobs are left alone until it is active again.
- **The janitor.** Expired jobs are deleted after `CONVEYOR_RETENTION_MS` (counted from when they
  expired), like completed and cancelled ones (a queue's own cancelled-job limits apply to them too), and not while a job that depends on them is
  unfinished. No setting of their own.
- **Usage.** `GET /v1/usage` (and `conveyor tenants usage`) adds `expiredJobs` and
  `jobsWithDeadline` (waiting and delayed jobs that can still expire) when there are some, each
  counted up to 1,000 (`deadlineCountsCapped: true` past that). Expired jobs count toward no quota;
  retrying one counts it again and is refused when `maxUnfinishedJobs` is full.
- **Audit.** A queue's default set or cleared is part of its `queue.update` entry's `changes`; a
  retry with a new deadline is a `job.deadline` entry whose `details` have the old and new
  values; the sweep writes none.
- **Metrics.** `conveyor_jobs_expired_total{queue}` (folded from the event log, like the other
  counters) and `conveyor_jobs_overdue{queue}` (overdue jobs the sweep hasn't reached yet, read at
  scrape time). A rising `conveyor_jobs_overdue` means the sweep isn't keeping up, and each claim on
  that queue reads past those jobs until it does (see [Bounded work](architecture.md#bounded-work)).
- **Export and import** carry deadlines, expired jobs, queue defaults and audit details as stored;
  a job whose deadline passed before the import is imported as it was and expires on the first
  sweep. Deadline data Conveyor can't have written is refused, importing nothing.

## Moving SQLite to PostgreSQL

`conveyor export` / `conveyor import` (see [postgres.md](postgres.md)) carry the event log with its
positions, every consumer's cursor (webhooks' and `metrics`), webhook deliveries (with their
status, attempts and trace) and the folded metrics. The new database goes on from there: no event
is delivered or counted twice, and new positions follow the last one given. Batches travel too
(rows, counts, callbacks, their jobs' `batch_id`, the tenants' batch quotas); the import refuses a
file whose batch counts don't match its jobs, or that would put a tenant over its batch quotas (its
own, or the importing deployment's `CONVEYOR_DEFAULT_MAX_*` defaults), importing nothing. Stop every process on
the SQLite database before exporting (postgres.md explains why for running jobs); start `serve`
on PostgreSQL afterwards and it picks up where the SQLite serve left off. Jobs keep their required
labels and tenants their worker quotas; workers don't move, and register again with the new
database when they start there (until then, labelled waiting jobs are unroutable). The import
refuses labels that break the rules or a tenant's `maxLabelsPerJob`, and a target with workers
registered ([postgres.md](postgres.md#moving-from-sqlite)).

## Settings

Environment variables (`.env.example` lists them). Numeric values are whole numbers; invalid ones stop the process at start with an error naming the
variable.

| Variable | Default | Used by | What |
| --- | --- | --- | --- |
| `CONVEYOR_DB` | `./conveyor.db` | all | SQLite file |
| `CONVEYOR_DATABASE_URL` | unset | all | `postgres://...`: use PostgreSQL |
| `CONVEYOR_DATABASE_SCHEMA` | `conveyor` | all | PostgreSQL schema for Conveyor's tables |
| `CONVEYOR_DATABASE_POOL_SIZE` | `10` | all | PostgreSQL connections per process |
| `CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS` | `10000` | all | waiting for a connection |
| `CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS` | `30000` | all | longest statement; `0`: no limit |
| `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` | `60000` | all | server ends a session stuck in a transaction |
| `CONVEYOR_DATABASE_LISTEN` | `true` | all | LISTEN/NOTIFY wake-ups; `false` behind a transaction pooler |
| `CONVEYOR_AUTO_MIGRATE` | `true` | all | migrate on start; `false`: refuse a database that is behind |
| `CONVEYOR_HOST` / `CONVEYOR_PORT` | `127.0.0.1` / `7420` | serve | HTTP listen address |
| `CONVEYOR_LOG_LEVEL` | `info` | all | `debug`, `info`, `warn`, `error`, `silent` |
| `CONVEYOR_LEASE_MS` | `30000` | serve, worker | lease of a claimed job |
| `CONVEYOR_HEARTBEAT_MS` | `10000` | worker | lease renewal interval |
| `CONVEYOR_WORKER_TIMEOUT_MS` | `30000` | serve, worker | a registered worker with no heartbeat for this long is stale: the maintenance sweep (every `CONVEYOR_REAPER_INTERVAL_MS`) takes its running jobs back at once, each using an attempt; it must register again. Longer than `CONVEYOR_HEARTBEAT_MS` |
| `CONVEYOR_MAX_WORKERS` | `0` | serve, worker, CLI | the default of the tenant quota `maxWorkers` (active or draining workers); 0: unlimited |
| `CONVEYOR_MAX_LABELS_PER_JOB` | `32` | serve, worker, CLI | the default of the tenant quota `maxLabelsPerJob` (0-32) |
| `CONVEYOR_WORKER_RETENTION_MS` | 7 days | serve, worker | stale and left workers running nothing are removed this long after they went so (by the janitor, like finished jobs; their jobs stay, with their `workerId`); `0`: kept forever. Active and draining workers are never removed |
| `CONVEYOR_DRAIN_TIMEOUT_MS` | `300000` | serve, worker | a drained worker's deadline, unless the drain names one: its jobs still running then are handed over by the worker sweep (each using an attempt) and it has left |
| `CONVEYOR_REAPER_INTERVAL_MS` | `5000` | serve, worker | how often expired leases are reaped |
| `CONVEYOR_SCHEDULER_INTERVAL_MS` | `1000` | serve | cron schedule check |
| `CONVEYOR_RETENTION_MS` | 7 days | serve, worker | finished jobs (completed, cancelled and expired) kept this long, unless a queue sets its own (dead jobs kept by default; jobs of an unfinished batch too, and finished batches with no job left go with the window); `0`: retention off. See docs/retention.md |
| `CONVEYOR_RETENTION_BATCH` | 1000 | serve, worker | jobs one cleanup pass deletes or archives at most (one transaction) |
| `CONVEYOR_RETENTION_INTERVAL_MS` | 60000 | serve, worker | how often each process runs a cleanup pass |
| `CONVEYOR_BATCH_MAX_JOBS` | `10000` | all | jobs one batch create or add may bring |
| `CONVEYOR_BATCH_OPERATION_MAX_JOBS` | `10000` | all | jobs one whole-batch cancel or retry may change |
| `CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` | `1000` | all | a tenant's `maxOpenBatches` unless it sets its own; `0`: unlimited |
| `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH` | `100000` | all | a tenant's `maxJobsPerBatch` unless it sets its own; `0`: unlimited |
| `CONVEYOR_MAX_PAYLOAD_BYTES` | `262144` | all | largest job payload |
| `CONVEYOR_EVENT_RETENTION_MS` | 7 days | serve, worker | processed events kept this long; `0`: keep (the row cap still applies) |
| `CONVEYOR_EVENT_MAX_ROWS` | `1000000` | serve, worker | row cap on processed events; `0`: none |
| `CONVEYOR_EVENT_POLL_MS` | `250` | serve, worker | sequencer (PostgreSQL), webhook passes and event stream tail polling |
| `CONVEYOR_EVENT_BACKLOG_WARN_MS` | 10 minutes | serve, worker | warn about a consumer this far behind; `0`: never |
| `CONVEYOR_WEBHOOK_TIMEOUT_MS` | `5000` | serve | one delivery attempt |
| `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` | `5` | serve | attempts before a delivery is `failed` |
| `CONVEYOR_WEBHOOK_RETRY_BASE_MS` / `_RETRY_MAX_MS` | `2000` / `300000` | serve | retry backoff, doubling with jitter |
| `CONVEYOR_STREAM_MAX_CONNECTIONS` | `100` | serve | event streams per serve |
| `CONVEYOR_STREAM_MAX_PER_TENANT` | `50` | serve | event streams of one tenant per serve; more get 429 |
| `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` | `60` | serve, CLI | bulk previews and batches per tenant per minute, per process; more get 429 with `Retry-After`; `0`: no limit |
| `CONVEYOR_STREAM_MAX_BUFFER_BYTES` | `1048576` | serve | unsent bytes before a slow stream is closed |
| `CONVEYOR_STREAM_HEARTBEAT_MS` | `15000` | serve | event stream heartbeat |
| `CONVEYOR_METRICS_MAX_QUEUES` | `100` | serve | queues with their own metrics label; the rest are `other` |
| `CONVEYOR_METRICS_MAX_GROUPS` | `50` | serve | concurrency groups with `conveyor_group_*` series per tenant (0-1000; `0`: none), full ones first |
| `CONVEYOR_JOB_LOG_RETENTION_MS` | `0` | serve, worker | lines of finished jobs kept this long after they finished, then pruned (the jobs stay); `0`: as long as the job ([job-logs.md](job-logs.md)) |
| `CONVEYOR_JOB_LOG_MAX_LINE_BYTES` | `8192` | serve, worker | largest job log line (256 to 1 MiB); a handler's longer message is cut to fit ([job-logs.md](job-logs.md)) |
| `CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES` / `_JOB_BYTES` / `_TENANT_BYTES` | 1 MiB / 4 MiB / 1 GiB | serve, worker | job log lines of one attempt, one job, one tenant; past a cap, lines are dropped and counted. Each cap at least the one before it. A tenant's own caps, where set, take their place. serve applies them to HTTP workers' lines |
| `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES` | `1048576` | serve, CLI | bytes of lines in one page of a job's log (at least one line); at least `1024` |
| `CONVEYOR_JOB_LOG_READS_PER_SECOND` | `50` | serve | job log reads (page and summary) a tenant may make of one serve process a second; past it `429` with `Retry-After` |
| `CONVEYOR_JOB_LOG_APPENDS_PER_SECOND` | `200` | serve | job log appends (`POST /v1/jobs/:id/logs`) a tenant may make to one serve process a second; past it `429`, and an HTTP worker tries again after `Retry-After` |
