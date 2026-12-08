# Operations

How to run Conveyor in production: which process does what, the event log and its retention, the
warnings it gives and what to do about them, webhook delivery, the event stream, metrics, trace
context, and every setting. [architecture.md](architecture.md) explains how these work inside;
[postgres.md](postgres.md) covers PostgreSQL setup.

## Processes

| | `conveyor serve` | `conveyor worker` | CLI commands (`enqueue`, `cancel`, `pause`, ...) |
| --- | --- | --- | --- |
| HTTP API, including `GET /v1/events` and `/metrics` | yes | – | – |
| Runs jobs | – (HTTP workers lease through its API) | yes | – |
| Scheduler (cron schedules) | yes | – | – |
| Maintenance: reaper, promoter, janitor, reconcile sweep, event log retention and warnings | yes | yes | – |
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

Every change to a job, a queue or a flow records its events in the `events` table: `job.enqueued`,
`job.claimed`, `job.completed`, `job.failed`, `job.retrying`, `job.dead`, `job.cancelled`,
`job.reaped`, `job.unblocked`, `job.released`, `job.promoted`, `queue.paused`, `queue.resumed`,
`schedule.fired`, `flow.completed`, `flow.failed`, a batch's `batch.completed`,
`batch.failed` or `batch.cancelled` each time it finishes, and `batch.retried` (not
`job.progress`, which stays in-process).
A simple job makes three (enqueued, claimed, completed); each retry adds a few. An event row is
the job's state as JSON (no payload; the result on `job.completed`), typically under a kilobyte.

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
`job.retrying`, `job.dead`, `job.cancelled`, `flow.completed`, `flow.failed`, `batch.completed`,
`batch.failed`, `batch.cancelled`, `batch.retried`, or `*`) and
optionally to queues. `serve` fans each new event out to the webhooks that want it (a pending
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
- There is no check of webhook URLs against private or internal addresses; only admins can create
  webhooks.

## Event stream

`GET /v1/events` (token with `jobs:read`) streams the log as Server-Sent Events: `id` is the
position, `event` the type, `data` the event as JSON. Clients resume with `Last-Event-Id` (or
`?after=<position>`) without gaps or repeats; filters `types` and `queue` work like a webhook's.
Any `serve` can serve any client. Per `serve` process:

- at most `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) streams; more get 503;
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
| `conveyor_jobs_enqueued_total` (a retry counts again), `conveyor_jobs_completed_total`, `conveyor_jobs_failed_total` (attempts), `conveyor_jobs_dead_total`, `conveyor_jobs_reaped_total`, `conveyor_jobs_cancelled_by_dependency_total` | counter | `queue` |
| `conveyor_flows_finished_total` | counter | `event` |
| `conveyor_batches_finished_total` | counter | `outcome` |
| `conveyor_batch_duration_seconds`: from a batch's creation to its finish | histogram | none |
| `conveyor_job_wait_seconds`: from due (enqueue or run time) to start | histogram | `queue` |
| `conveyor_job_duration_seconds`: from start to completion | histogram | `queue` |
| `conveyor_job_blocked_seconds`: waiting on dependencies | histogram | `queue` |
| `conveyor_webhook_delivery_seconds`: from the event to a successful delivery | histogram | `queue` (the event's; none for flow verdicts) |

Histograms have fixed buckets, so `histogram_quantile(0.95, rate(conveyor_job_wait_seconds_bucket[5m]))`
works (wrapped in `max without (instance)` if several serves are scraped). Each scrape folds what
is new first, so values are current; a serve also folds every second in the background.

At most `CONVEYOR_METRICS_MAX_QUEUES` (100) queues get their own `queue` label; the metrics of
queues first seen after that are counted under `queue="other"`. On PostgreSQL the limit can be
passed by a few labels when new queues appear at the same moment.

**Gauges** are read from the database at scrape time, so they are also the same in every serve:
`conveyor_queue_jobs{queue,state}`, `conveyor_webhook_deliveries{status}`, `conveyor_event_log_*`,
`conveyor_event_consumer_backlog*`.

**Fairness** (docs/fairness.md): `conveyor_jobs_claimed_aged_total` is folded from the event log
like the job counters. `conveyor_claims_throttled_total` and
`conveyor_claims_group_skipped_total{reason}` are counted in memory by every process that claims
and written to the database every 10 s, so they cover workers too and can lag by up to 10 s.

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

## Moving SQLite to PostgreSQL

`conveyor export` / `conveyor import` (see [postgres.md](postgres.md)) carry the event log with its
positions, every consumer's cursor (webhooks' and `metrics`), webhook deliveries (with their
status, attempts and trace) and the folded metrics. The new database goes on from there: no event
is delivered or counted twice, and new positions follow the last one given. Batches travel too
(rows, counts, callbacks, their jobs' `batch_id`, the tenants' batch quotas); the import refuses a
file whose batch counts don't match its jobs, or that would put a tenant over its batch quotas (its
own, or the importing deployment's `CONVEYOR_DEFAULT_MAX_*` defaults), importing nothing. Stop every process on
the SQLite database before exporting (postgres.md explains why for running jobs); start `serve`
on PostgreSQL afterwards and it picks up where the SQLite serve left off.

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
| `CONVEYOR_REAPER_INTERVAL_MS` | `5000` | serve, worker | how often expired leases are reaped |
| `CONVEYOR_SCHEDULER_INTERVAL_MS` | `1000` | serve | cron schedule check |
| `CONVEYOR_RETENTION_MS` | 7 days | serve, worker | finished jobs kept this long, unless a queue sets its own (dead jobs kept by default; jobs of an unfinished batch too, and finished batches with no job left go with the window); `0`: retention off. See docs/retention.md |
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
| `CONVEYOR_STREAM_MAX_BUFFER_BYTES` | `1048576` | serve | unsent bytes before a slow stream is closed |
| `CONVEYOR_STREAM_HEARTBEAT_MS` | `15000` | serve | event stream heartbeat |
| `CONVEYOR_METRICS_MAX_QUEUES` | `100` | serve | queues with their own metrics label; the rest are `other` |
