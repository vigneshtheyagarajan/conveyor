# Conveyor

A self-hosted background job queue and worker service for Node.js, written in
TypeScript and backed by SQLite.

- **Queues and priorities**: higher priority runs first, FIFO within a priority.
- **Delayed jobs** and **retries** with fixed, linear or exponential backoff (with jitter).
- **Dead jobs**: jobs that run out of attempts are kept for inspection and can be retried.
- **Leases and heartbeats**: crashed workers' jobs are picked up again automatically.
- **Worker registry and label routing** (opt-in): workers register with labels (e.g. `gpu`,
  `region=eu`), and a job that requires labels runs only on an active registered worker that has
  them all; jobs without labels run anywhere, as before. A worker that stops heartbeating is marked
  stale and its running jobs go back at once; an operator can drain a worker (it finishes its jobs,
  or hands them over at a deadline, and leaves). Waiting jobs no worker can run are listed as
  unroutable. Per-tenant quotas `maxWorkers` and `maxLabelsPerJob`.
- **Recurring jobs**: cron expressions with IANA timezones and an overlap policy.
- **Unique jobs**: `uniqueKey` stops the same job being queued twice.
- **Job deadlines**: a job can be given a deadline to start by (`expireAfterMs`, counted from when it becomes runnable, or `expiresAt`; queues can have a default); a job that hasn't started by then is never run and is marked `expired` (see [Enqueue options](#enqueue-options)).
- **Job dependencies and flows**: a job can wait for other jobs, and a whole graph of jobs can be submitted at once; failures and cancellations propagate by policy.
- **Batches**: many jobs submitted as one unit, with per-state counts, one `batch.completed` / `batch.failed` / `batch.cancelled` event per finish, an optional callback job, whole-batch cancel and retry, and per-tenant quotas (see [Batches](#batches)).
- **Queue controls**: pause and resume, concurrency limits and token-bucket rate limits that hold across all processes, job groups (a customer, a source) that take turns, each with its own concurrency and rate limit, and priority aging. Operators: **[docs/fairness.md](docs/fairness.md)** has the settings, the claim order, the metrics and what to check; and queue hours: weekly active hours in an IANA time zone plus one-off blackouts ([docs/queue-hours.md](docs/queue-hours.md)).
- **Concurrency groups**: `concurrencyKey` puts a job in a group of its queue (one customer, one outside API); a group's limit caps how many of its jobs run at once, across processes, and a full group never blocks the rest of its queue.
- **Webhooks**: job, flow, batch, worker and concurrency group lifecycle events, signed with HMAC-SHA256, with delivery history.
- **HTTP API** with scoped API tokens, including a worker protocol so workers can be written in any language.
- **Prometheus metrics**, structured JSON logs, and a `conveyor` command-line tool.
- No runtime dependencies. It uses Node's built-in `node:sqlite`.

> Requires Node.js 22.13 or newer.

## Quick start

```bash
npm install
npm run build

# create the database
node dist/cli/index.js migrate

# start the API, scheduler, reaper and webhook dispatcher
node dist/cli/index.js serve

# in another terminal: start a worker with the example handlers
npx tsx src/cli/index.ts worker --handlers examples/handlers.ts --queues default,email --concurrency 4

# enqueue a job
curl -s localhost:7420/v1/jobs -H 'content-type: application/json' \
  -d '{"queue":"email","name":"send-email","payload":{"to":"a@example.com","subject":"hi"}}'
```

Running it in production (what `serve` and workers each do, the event log's retention and backlog
warnings, webhook delivery states, metrics across processes, every setting):
**[docs/operations.md](docs/operations.md)**.

How long finished jobs are kept, per queue; the archive and restoring from it; replaying and
purging dead jobs; their audit entries, metrics and sizing:
**[docs/retention.md](docs/retention.md)**.

## Embedding

```ts
import { Broker, Conveyor, HandlerRegistry, Maintenance, SqliteStore, Worker } from "conveyor-queue";

const conveyor = new Conveyor({ store: new SqliteStore("./conveyor.db") });
await conveyor.init();

const handlers = new HandlerRegistry().register<{ to: string }>("send-email", async ({ job, progress }) => {
  await sendEmail(job.payload.to);
  await progress(1);
  return { sent: true };
});

const worker = new Worker(new Broker(conveyor), { queues: ["email"], handlers, concurrency: 4 });
new Maintenance(conveyor).start();
worker.start();

await conveyor.enqueue({ queue: "email", name: "send-email", payload: { to: "a@example.com" }, maxAttempts: 5 });
```

Handlers receive an `AbortSignal` that fires on timeout, when the job's lease is lost (it was
cancelled, or reaped), or when `stop()` runs out of patience; honour it. Throw
`UnrecoverableError` to fail a job without retrying it. See
[Handlers and their signal](docs/architecture.md#handlers-and-their-signal) for what happens to
a handler that ignores it.

Handlers can write a log that is stored with the job and the attempt, to read when a job fails:
`ctx.log("message", { fields })` (info), or `ctx.log.debug` / `info` / `warn` / `error`. Fields are
a small flat object (at most 16; strings, numbers, booleans, null). `log` returns at once: lines
are written in the background, in batches, and the last ones before the job's result or failure
is recorded. It never throws and prints nothing (`ctx.logger` is the worker's own output, as before).
Called after the handler returned or its lease was lost, it does nothing. Lines past the size caps
(`CONVEYOR_JOB_LOG_MAX_*_BYTES`) are dropped and counted; a long message is cut to the line cap.
Functions run with `threaded()` get only their payload, and have no log. See
[docs/job-logs.md](docs/job-logs.md).

A worker can also take its jobs from a Conveyor server over HTTP, with the same handlers and the
same `ctx.log`: `new Worker(new HttpLeaseSource({ url: "http://127.0.0.1:7420", token }), { queues,
handlers })`. The token needs the `workers` scope (and `jobs:read` for handlers that read their
dependencies); log lines go to `POST /v1/jobs/:id/logs` (see [Job logs](#job-logs)).

CPU-heavy synchronous work must run in a worker thread, with
`threaded("./path/to/module.js", "exportName")`. A handler that blocks the event loop also
blocks the worker's heartbeats: once its lease expires, the job counts as failed and runs
again, possibly elsewhere while the first run is still going (at-least-once). A threaded
handler keeps the event loop free, and its thread is terminated when the signal aborts.

Jobs can depend on other jobs; see [Dependencies and flows](#dependencies-and-flows).

## Concepts

| Term | Meaning |
| --- | --- |
| Queue | A named stream of jobs. Created on first use; settings via `PUT /v1/queues/:name` (whole numbers: `concurrency`, `rateLimitMax` and `rateLimitIntervalMs` are 0 or more, `defaultMaxAttempts` 1 or more, `defaultExpireAfterMs` 0 (none) or more: the start deadline of jobs enqueued without one, copied onto each job; `hours`, a document of weekly ranges and blackouts, or `null`: see [docs/queue-hours.md](docs/queue-hours.md)). Its `concurrency` limit and its rate limit (`rateLimitMax` per `rateLimitIntervalMs`, a token bucket kept in the database) hold across all processes sharing the database. A throttled or full queue doesn't hold up the other queues of a claim. |
| Group | An optional `group` of a job within its queue (a customer, a source). A queue's ready jobs are taken in turns across its groups, the group served longest ago first (jobs without a group are one more group); priority and order apply inside a group. Per-group limits, optional queue settings applied to each group on its own: `groupConcurrency` (jobs of one group running at once) and `groupRateLimitMax` per `groupRateLimitIntervalMs` (a token bucket per group). A group at a limit is passed over for the next one in turn; jobs without a group are held to the queue's limits only. Settings without a value are left out of responses. Priority aging, also a queue setting: with `agingMs` (CLI `queue-set --aging 10m`, `0` or `none` turns it off), a job ready for that long counts as the highest priority in its group, oldest first, so a steady stream of higher-priority jobs can't hold it back forever. `GET /v1/queues/:name/groups` lists a queue's groups, each with `waiting`, `running`, `atConcurrencyLimit`, `atRateLimit` and `lastServedAt` (`?limit=` up to 500 and `?cursor=`, like the other lists). See [docs/fairness.md](docs/fairness.md). |
| Job | `{queue, name, payload}` plus options. `name` selects the handler. |
| Lease | Time-limited claim on a job by one worker, extended by heartbeats. |
| Dependency | A job that must finish before another can run. The waiting job is `blocked`. |
| Registered worker | A worker that told the server about itself (`POST /v1/workers`, or `conveyor worker --name/--label`): active, draining, stale (missed heartbeats: its jobs were taken back) or left. Only an active one claims; only one with all of a job's `requiredLabels` claims that job. Unregistered workers claim jobs that require no labels. See [Workers and label routing](docs/architecture.md#workers-and-label-routing). |
| Circuit breaker | Optional, per queue: when its jobs' failure rate over a window is too high, the queue stops handing out jobs for a cool-down (they wait, keeping their attempts), then lets a few probe jobs through, and closes once they succeed. Set with `PUT /v1/queues/:name/breaker` or `conveyor breaker-set`. See [docs/circuit-breaker.md](docs/circuit-breaker.md). |
| Reaper | Ends leases that expired (crashed or stalled worker). This counts as a failed attempt: the job is retried after its backoff, or goes to dead once it has no attempts left. Safe to run in any number of processes. |
| Schedule | A cron expression that enqueues a job each time it fires. |
| Concurrency group | A queue's jobs with the same `concurrencyKey`, per tenant. Its limit (`PUT /v1/queues/:name/group-limit?key=...`) caps how many of them run at once; a claim passes over a full group's jobs to the next one. See [docs/concurrency-groups.md](docs/concurrency-groups.md). |

Delivery is **at-least-once**. Write idempotent handlers. See [docs/architecture.md](docs/architecture.md).

### Enqueue options

| Option | Default | Description |
| --- | --- | --- |
| `priority` | `0` | -1000..1000, higher first |
| `delayMs` / `runAt` | now | Earliest run time. `delayMs` is at most 100 years; `runAt` must be between 1970-01-01 and 9999-12-31T23:59:59.999Z |
| `maxAttempts` | queue default (3) | Including the first attempt; a positive integer up to 2^53 - 1 |
| `backoff` | exponential 1s → 10m, jitter | `{type: "fixed"|"linear"|"exponential", ...}`; each delay setting is at most 100 years |
| `timeoutMs` | `0` (none) | Per-attempt limit, at most 2147483647 ms (about 24.8 days, the longest a timer can wait). The handler's signal aborts; the failure is recorded, and the retry can start, only once the handler has stopped |
| `expireAfterMs` / `expiresAt` | queue's `defaultExpireAfterMs` (0: none) | Deadline to **start** by. `expireAfterMs` counts from when the job becomes runnable: its enqueue, its run time if delayed, the moment its last dependency settles if blocked, or when its retry comes due (a blocked job has no deadline yet, so one whose dependencies never finish never expires). `expireAfterMs: 0` turns the queue's default off; `expiresAt` is an absolute time that never moves (one or the other). No attempt starts at or after the deadline: the claim refuses the job, and the expiry sweep marks it `expired` (terminal: it frees its unique key and counts toward no quota; a failure for its dependents; in a flow, the verdict is `flow.failed` with reason `cancelled`, naming the expired job). An attempt already running is never interrupted (that is `timeoutMs`). An expired job can be retried (`POST /v1/jobs/:id/retry`), like a dead one: a relative deadline counts again from when it becomes runnable; an absolute one that has passed is refused unless the retry gives a new `expireAfterMs` or `expiresAt`; the retry is also refused while a newer job holds its unique key, or when `maxUnfinishedJobs` is full. In the API, `expiresAt` is an ISO-8601 time (`POST /v1/jobs`, `/v1/jobs/bulk`, `/v1/flows` per job, `/v1/jobs/:id/retry`); in the CLI, `--expire-after 30m` or `--expires-at <time>` |
| `uniqueKey` | – | 1-256 characters, no NUL. Return the existing job while one with this key is unfinished (in the same queue; enforced by the database, across processes). A dead or cancelled job can't be retried while a newer job holds its key. A `blocked` job holds its key too |
| `concurrencyKey` | – (`null`: none) | 1-256 characters, no NUL. The job's concurrency group in its queue: while the group's limit of running jobs is reached, its other jobs wait and the queue's other jobs run. Kept across retries |
| `dependsOn` | – | Job ids (or `{jobId, onFailure}`) that must finish first; at most 1000. The job is `blocked` until they have |
| `group` | – (none) | At most 128 characters, no NUL; `""` means none. The job's group within its queue and tenant (see Group above). Shown on the job only when it has one |
| `tags` | – | Up to 10 tags (`customer:42`, `spring-sale`): 1-64 of `A-Z a-z 0-9 _ . : -`, starting with a letter or digit, case-sensitive, repeats kept once. Jobs can be listed by tag (`GET /v1/jobs?tags=`), and tags added or removed later (`addTags`, `removeTags`). Events and webhook bodies carry them, and webhooks and the event stream can filter by them. See [docs/tags.md](docs/tags.md) |

Times are whole milliseconds. `delayMs`, `runAt`, `timeoutMs`, the `backoff` settings and
`retryInMs` (in `fail()`) are rounded to the nearest millisecond (`Math.round`, so .5 rounds up)
before they are checked against their limits and stored; a negative value is refused even if it
would round to 0. The HTTP API only accepts integers for these. An error message recorded for a
failed job has every NUL character replaced with U+FFFD.

## Dependencies and flows

A job can wait for other jobs: give it `dependsOn`, or submit a whole graph of jobs at once as a
**flow**. A job with dependencies starts `blocked`. It can't be claimed until every dependency
has finished, and then moves to `waiting` (or `delayed`, if it was given a later run time).

### Failure policies

Each dependency has an `onFailure` policy that decides what happens to the dependent when that
dependency ends `dead` or `cancelled` instead of `completed`:

| `onFailure` | The dependent | What it sees of the failed dependency |
| --- | --- | --- |
| `fail` (default) | is cancelled without running (`terminatedBy` names the dependency), and so are its own `fail` dependents | – |
| `ignore` | runs | nothing: left out of `ctx.dependencies()` |
| `continue` | runs | listed in `ctx.dependencies()` with its state (`dead` or `cancelled`) and error |

A dependency that is only retrying (in backoff after a failed attempt) hasn't failed: the
dependent stays blocked. Cancelling a job applies its dependents' policies the same way.

### Example

`examples/flow.json` fetches an image, makes a thumbnail and a preview from it, and publishes
both. Publishing needs the thumbnail; the preview is optional:

```json
{
  "jobs": [
    { "key": "fetch", "queue": "default", "name": "fetch-image", "payload": { "url": "https://example.com/cat.jpg" } },
    { "key": "thumb", "queue": "default", "name": "resize", "payload": { "width": 128 }, "dependsOn": ["fetch"] },
    { "key": "preview", "queue": "default", "name": "resize", "payload": { "width": 1024 }, "dependsOn": ["fetch"] },
    { "key": "publish", "queue": "default", "name": "publish", "dependsOn": ["thumb", { "key": "preview", "onFailure": "continue" }] }
  ]
}
```

```bash
curl -s localhost:7420/v1/flows -H 'content-type: application/json' -d @examples/flow.json
conveyor flow-submit examples/flow.json      # the same from the CLI
```

```ts
const flow = await conveyor.enqueueFlow(JSON.parse(readFileSync("examples/flow.json", "utf8")));

handlers.register("publish", async ({ dependency, dependencies }) => {
  const thumb = await dependency<{ url: string }>("thumb"); // its result; throws if it didn't complete
  const preview = (await dependencies()).find((d) => d.key === "preview");
  // With "continue", a failed preview is listed with state "dead" (or "cancelled") and its error.
  return { thumb: thumb.url, preview: preview?.state === "completed" ? preview.result : null };
});
```

A single job can depend on existing jobs by id:
`enqueue({ queue, name, dependsOn: [id, { jobId, onFailure: "ignore" }] })`
(`POST /v1/jobs` and `/v1/jobs/bulk` take the same `dependsOn`; the CLI has
`enqueue --depends-on id,id --on-failure ignore`). With a `uniqueKey` that matches an unfinished job,
enqueue returns that job as it is, whatever `dependsOn` says, just as it ignores a different
payload.

### Flows

Jobs in a flow name each other by `key` and can also depend on existing jobs with
`{jobId, onFailure}`; the flow's `onFailure` is the default for dependencies that don't name
one. Each job takes the usual enqueue options except `uniqueKey`. A flow is stored all at once
or not at all. It is rejected with 400, with nothing stored, for a cycle (the error names its
keys, e.g. `A -> B -> C -> A`), an unknown key, a job that depends on itself, a repeated key or
dependency, more than 1000 jobs, a `uniqueKey`, or an existing job that doesn't exist. A `fail`
dependency on an existing job that is already dead or cancelled is a 409; with `ignore` or
`continue` it counts as settled straight away.

`GET /v1/flows/:id` (or `conveyor flow <id>`) returns the jobs in dependency order, the edges,
counts by state, a `status` (`running`, then `completed`, `failed` if any job is dead, or
`cancelled`) and the flow's `outcome` once it has one (see below). `POST /v1/flows/:id/cancel`
(`conveyor flow-cancel <id>`) cancels every unfinished job of the flow, running ones included.

### Reading results

In-process handlers use `ctx.dependency(key)` for one result (by its key in the flow, or the job
id of a dependency outside it) and `ctx.dependencies()` for the list, with each dependency's
`id`, `key`, `name`, `queue`, `state`, `onFailure`, `result` and `error`. Both load on first use
and are cached for the attempt. `dependency(key)` throws a `DependencyError` (an
`UnrecoverableError`, so it fails the job without retries if not caught) for a dependency that
didn't complete, whatever its policy, or a key that isn't one. A threaded handler gets the list
as a second argument with `threaded(path, exportName, { dependencies: true })`.

HTTP workers find the dependencies in the lease (`POST /v1/leases` returns `dependencies` as
`{id, key, name, state}`, without results) and read the results from
`GET /v1/jobs/:id/dependencies`, in pages ordered by id (`?limit=` up to 500, `?cursor=` from
`nextCursor`; the token needs `jobs:read`). Both apply the same `ignore`/`continue` rule as
`ctx.dependencies()`. The two views differ only in that `ctx.dependency(key)` also reaches a
failed `ignore` dependency (to throw for it), where over HTTP `?all=true` lists those too; and
over HTTP the list is paged. `examples/http-worker.mjs` shows the HTTP side.

### Flow webhooks

Webhooks can subscribe to a flow's verdict:

- `flow.failed` as soon as a job in the flow is dead or cancelled (directly, by its dependency,
  or by cancelling the flow); `reason` is `dead` or `cancelled` and `jobId` names the job.
- `flow.completed` once every job in the flow has completed.

A flow gets one verdict, whichever comes first, and it is delivered once, even when its last
jobs finish at the same moment in different processes: the verdict is recorded in the database
by the transition that decides it, and `serve` delivers it from there, like every webhook event
(see "Webhook delivery"). Retrying jobs after
`flow.failed` doesn't send a later `flow.completed`. A webhook limited to some queues gets a
flow's events if any of the flow's jobs is in one of them. The body's `data` has the flow's
`id`, `reason`, `jobId`, `at`, `status`, `counts` and `jobs` (`id`, `key`, `queue`, `name`,
`state`).

### Batches

A batch is jobs submitted as one unit. Create one with its jobs (`POST /v1/batches` with `jobs`:
closed at once), or open (no `jobs`, or `"open": true`) and add jobs with `POST /v1/jobs` and a
`batchId` (`conveyor enqueue ... --batch <id>`), then close it (`POST /v1/batches/:id/close`). A
closed batch finishes when its last job has: `batch.completed`, `batch.failed` (a job is dead) or
`batch.cancelled`, exactly once per finish, with an optional callback job
(`"callback": {"queue": ..., "name": ..., "data": {...}}`, its payload `data` plus `batchId` and
`outcome`). `GET /v1/batches/:id` shows its state and per-state counts (stored: one row, however
many jobs). `POST /v1/batches/:id/cancel` cancels every unfinished job at once (the batch ends
`cancelled`, even if a job had died); `POST /v1/batches/:id/retry` retries every dead or cancelled
job at once (the batch runs again, and finishes again with a new event). Batch jobs can't have a
`uniqueKey`. Limits: `CONVEYOR_BATCH_MAX_JOBS` jobs per create or add, `CONVEYOR_BATCH_OPERATION_MAX_JOBS`
jobs per cancel or retry (more: 400, nothing changed). A closed batch refuses new jobs with 409; a
batch that doesn't exist, or is another tenant's, is 404.

A batch's `state` is `open` (jobs can join), `running` (closed, some job unfinished), then
`completed`, `failed` or `cancelled`; a retry takes a finished batch back to `running`. Its counts
are kept on the batch, moved in the same transaction as every change of one of its jobs. Quotas
per tenant (`maxOpenBatches`, `maxJobsPerBatch`) are under [Tenants](#tenants). `conveyor export` /
`import` carry batches; the import refuses, importing nothing, a file whose batch counts don't
match its jobs or that would put a tenant over its batch quotas.

```sh
curl -s localhost:7420/v1/batches -H 'content-type: application/json' \
  -d '{"name": "import", "jobs": [{"queue": "rows", "name": "row", "payload": {"n": 1}}], "callback": {"queue": "reports", "name": "import-done"}}'
```

From the CLI (every command takes `--json`; `conveyor --help` lists them):

```sh
conveyor batch-create --name import --callback-queue reports --callback-name import-done   # batch 01k... (open)
conveyor enqueue rows row --payload '{"n": 1}' --batch 01k...                             # enqueued 01k... (waiting) in batch 01k...
conveyor batch-close 01k...        # closed batch 01k... (running)
conveyor batch-show 01k...         # batch 01k... "import" (running), 1 job, and its counts by state
conveyor batch-list --state running --limit 20
conveyor batch-cancel 01k...       # cancelled batch 01k...: 1 job cancelled
conveyor batch-retry 01k...        # retried batch 01k... (running)
```

A missing batch is `error: batch <id> not found`; adding to a closed one is
`error: batch <id> is closed (running): jobs can only be added while it is open` (exit code 1).

### Retries and retention

Retrying a failed dependency brings back, blocked, the dependents its failure cancelled. A job
is never retried without a dependency it was created with: if retention has deleted one, the
retry is refused with 409 naming the missing job (and `retry-dead` reports it as skipped).

Retention (`CONVEYOR_RETENTION_MS`) never deletes a finished job while a job that depends on it
is unfinished; once all its dependents have finished, normal retention applies.

A queue can have its own retention (`conveyor.updateQueueRetention(queue, { completedMaxAgeMs,
cancelledMaxAgeMs, deadMaxAgeMs, completedMaxCount, cancelledMaxCount, deadMaxCount })`). Unset
(`null`) falls back to `CONVEYOR_RETENTION_MS`, or for dead jobs to keeping them. `0` keeps them
regardless of age. The same rule about dependents applies. `CONVEYOR_RETENTION_MS=0` turns all
retention off, queues' own limits included. With `archive: true`, a queue's jobs are copied into an
archive in the same transaction that deletes them: list them with `conveyor.listArchivedJobs(queue)`
and put one back with `conveyor.restoreArchivedJob(id)`. Dead jobs can be replayed in bulk with
`conveyor.replayDeadJobs(queue, { errorContains, minAttempts, diedBefore, diedAfter, jobIds, dryRun,
max, ratePerSecond, cursor })`, and purged with `conveyor.purgeDeadJobs(queue, { ...filters, confirm })`
(without `confirm` it only counts; a confirmed purge deletes exactly those, in one transaction, or
nothing). The CLI has `retention`, `retention-set`, `retention-usage`, `archive`, `archive-restore`,
`archive-export`, `archive-import`, `archive-purge`, `replay` and `purge` (`conveyor <command> --help`
for each). The operator guide is [docs/retention.md](docs/retention.md). None of this is in the HTTP
API yet.

Expired jobs are finished jobs: the janitor deletes them after `CONVEYOR_RETENTION_MS`, counted from
when they expired, and a queue's own cancelled-job limits (`cancelledMaxAgeMs`, `cancelledMaxCount`)
apply to them too (there is no setting of their own). The same rules hold: not while a dependent
is unfinished, and a flow's verdict goes once the flow has no jobs left. Expired jobs are deleted,
never archived. Deleting one records no event; its `job.expired` stays in the event log until the
log's own retention, and its history (`GET /v1/jobs/:id/events`) goes with the job, as for any
deleted job. A retried expired job is open again and is not deleted.

Batches: retention never deletes a job of an unfinished (open or running) batch, however old.
Once a batch has finished, its completed, cancelled and expired jobs go like any other (dead ones are
kept); the batch's counts and outcome don't change, since they are stored on the batch, and its
jobs list shows what is left. A finished batch itself is deleted after the same retention period,
once no job points to it (so never while a dead job of it is kept), in the same bounded passes,
recording no event (the `conveyor_batches` gauge drops it at the next scrape). Retrying a batch
retries what is left; with nothing left, it is refused and says the jobs were removed by retention.
A batch's callback job is an ordinary job and follows the normal rules.

### Metrics

`conveyor_queue_jobs{state="blocked"}` counts blocked jobs per queue,
`conveyor_job_blocked_seconds` is how long jobs were blocked before being released,
`conveyor_jobs_cancelled_by_dependency_total` counts jobs cancelled because a dependency failed,
and `conveyor_flows_finished_total{event}` counts flow verdicts (see [Metrics and
tracing](#metrics-and-tracing)).

In the API, a flow's `outcome.dispatchedAt` is deprecated: webhooks deliver verdicts from the
event log now, so it is always `null` for new verdicts (it keeps its value for verdicts delivered
before the upgrade).

Known limitations are listed in [docs/architecture.md](docs/architecture.md#known-limitations).

## HTTP API

Security, in one place (threat model, tokens, tenant isolation, webhooks, limits, quotas, the
audit log, production settings and a deployment checklist): [docs/security.md](docs/security.md).

Authentication is always on: every endpoint except `/health` needs
`Authorization: Bearer <secret>`, whether or not any token exists yet. Create the first token
from the CLI (against the same database as `serve`; it works while `serve` runs):

```bash
node dist/cli/index.js token-create ops --scopes admin [--expires-in 90d]
```

(That is a token of the `default` tenant; see [Tenants](#tenants) for others, and for system tokens.)

Until a token exists, `serve` logs `no usable API token` and refuses every request. Revoking or
expiring every token never turns authentication off.

Scopes: `jobs:read`, `jobs:write`, `workers`, `metrics` (only `GET /metrics`, for a scraper),
`admin` (covers all scopes).

### Tenants

Every job, queue, schedule, webhook, flow and API token belongs to one tenant. Data from before
tenants existed, and everything made without naming one, is the `default` tenant's.

- **A request's tenant is its token's**, and nothing else: no header, query parameter or body
  field can change it. Each endpoint works within that tenant only. Another tenant's job,
  schedule, webhook, flow or token id gets exactly the response an id that doesn't exist gets
  (the same 404, or the same 400 for a dependency).
- **A suspended tenant's** tokens get `403` (`tenant_unavailable`) on every route. A token whose
  tenant no longer exists gets `401`. The token and its tenant's status are read in one lookup
  per request, so a suspension applies from the next request. Its open event streams end within
  the tenant check's interval (2 s).
- **System tokens** manage tenants (`/v1/tenants`) and mint their tokens, and nothing else:
  they get `403` on every other route, and tenant tokens (even `admin`) get `403` on
  `/v1/tenants`. They are created only from the CLI:

```bash
conveyor tokens create ops --system
curl -s localhost:7420/v1/tenants -H "authorization: Bearer $OPS" -H 'content-type: application/json' -d '{"id":"acme","name":"Acme"}'
curl -s localhost:7420/v1/tenants/acme/tokens -H "authorization: Bearer $OPS" -H 'content-type: application/json' -d '{"name":"acme-admin","scopes":["admin"]}'
curl -s -X PATCH localhost:7420/v1/tenants/acme -H "authorization: Bearer $OPS" -H 'content-type: application/json' -d '{"status":"suspended"}'
```

Tenant ids are 1-63 of `a-z`, `0-9`, `_` and `-`, starting with a letter or digit.

**Job log caps.** A tenant can have its own job log caps, set only by system tokens:
`PATCH /v1/tenants/:id` with `{"jobLogCaps": {"lineBytes", "attemptBytes", "jobBytes",
"tenantBytes"}}`, or `conveyor tenants log-caps <id> [--line-bytes n] [--attempt-bytes n]
[--job-bytes n] [--tenant-bytes n]`. A cap not set (`null`, or `default` on the CLI) is the
server's `CONVEYOR_JOB_LOG_MAX_*_BYTES` setting, so a tenant can have a smaller or a larger limit
than another. They are checked like the settings: the line cap is 256 to 1 MiB, the others at least
1, and each at least the one before it. Each change is audited (`tenant.log_caps`) and recorded as
a `tenant.log_caps` event (on the tenant's event stream, not sent to webhooks). The statement that
stores each line reads them (see [docs/job-logs.md](docs/job-logs.md)).

**Quotas.** Each tenant can have limits, set only by system tokens
(`PATCH /v1/tenants/:id` with `{"quotas": {...}}`) or the CLI (`conveyor tenants quota`). A quota
not set (or set to `null`) is unlimited, and so is every tenant, `default` included, until one is
set:

| Quota | Counts | Checked when |
| --- | --- | --- |
| `maxUnfinishedJobs` | jobs blocked, delayed, waiting or active | a job is enqueued (singly, in bulk, in a flow), fired by a schedule, or retried (singly or by a bulk retry, which stops at the quota) |
| `maxEnqueuePerMinute` | jobs created in the last 60 seconds | a job is enqueued or fired by a schedule |
| `maxSchedules` | schedules | a schedule is created |
| `maxWebhooks` | webhooks | a webhook is created |
| `maxTokens` | tokens not revoked and not expired | a token is created (a rotation replaces one and isn't counted) |
| `maxOpenBatches` | batches open or running | a batch is created (a batch that finishes at once, or is reopened by a retry, isn't refused) |
| `maxJobsPerBatch` | jobs ever added to one batch (not its callback job, which is never refused) | a batch is created with jobs, or a job joins one |
| `maxWorkers` | registered workers that are active or draining | a worker registers and would take a new slot (one already active or draining registering again is never refused) |
| `maxLabelsPerJob` | labels a job requires (0-32) | a job is enqueued (singly, in bulk, in a flow) |

The batch and worker quotas (`maxOpenBatches`, `maxJobsPerBatch`, `maxWorkers`, `maxLabelsPerJob`) have a deployment default,
used while a tenant sets none of its own (`null` there means "the default", not unlimited):
`CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` (1000), `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH` (100000),
`CONVEYOR_MAX_WORKERS` (0: unlimited) and `CONVEYOR_MAX_LABELS_PER_JOB` (32); `0` is unlimited for
the batch ones. A tenant's own value overrides it (`conveyor tenants quota <id> --max-open-batches n`,
`--max-workers n`, ..., or `default` to clear it).

A write that would go past a quota is refused with `429`, nothing of it stored:
`{"error": {"code": "quota_exceeded", "message": "...", "quota": "maxUnfinishedJobs", "limit": 100}}`.
The check is made in the same transaction as the write, after it, so two writes at once can't
both take the last slot. A schedule whose run would go past a job quota skips that run (and logs
it) and fires again at its next slot. `GET /v1/usage` returns the caller's tenant's quotas and its
counts against them (`unfinishedJobs`, `schedules`, `webhooks`, `tokens`, `enqueuesLastMinute`,
`openBatches`, `largestOpenBatch`, `workers`), with `limits`: the quotas that apply (the defaulted
quotas' defaults filled in), and the retention applied to its rows (`retention.workerRetentionMs`);
`GET /v1/tenants/:id/usage` the same for any tenant, for system tokens. With deadlines, it
also has `expiredJobs` and `jobsWithDeadline` (waiting and delayed jobs that can still expire),
each only when there are some and counted up to 1,000: past that it shows 1,000 and
`"deadlineCountsCapped": true`, so the view stays cheap however many there are. An expired job counts
toward no quota; retrying it makes it open again, so the retry is refused (changing nothing) when
`maxUnfinishedJobs` is full. A retry creates no job, so `maxEnqueuePerMinute` doesn't count it.

**Audit log.** Token create, rotate and revoke; tenant create, suspend, resume, quota and job log cap changes;
webhook create, secret rotation and delete; schedule create, update and delete; queue pause,
resume and settings changes; batch create, close, cancel and retry (a job joining a batch isn't
an entry of its own); a job retried with a new deadline (`job.deadline`, with `details` of the old
and new values; a queue's default deadline is part of a `queue.update`'s `changes`); a concurrency group's limit set or removed; tags added to or removed from a job; bulk actions (one entry per
call, with the filter and the counts in `details`); worker register, drain and resume (and, by the system, each running job
taken from a stale worker, `job.stale_release`, or handed over at a drain deadline,
`job.drain_handover`) are recorded with who made them (the token's id, never its secret,
or `cli`), the tenant, the action, the target's id, the time and the request's `x-request-id`. Each
entry is written in the same transaction as its change, so a change that fails or doesn't happen
leaves none. No secrets, signatures or payloads are logged. A group limit's entry has a `detail`:
its key and its limit before and after (`null`: none); other entries' `detail` is `null`. `GET /v1/audit` lists the log newest
first with the same opaque cursors: a tenant's admin token sees its own tenant's, a system token
every tenant's (or one's, with `?tenant=`). Entries are kept for `CONVEYOR_AUDIT_RETENTION_MS`
(90 days by default; `0` keeps them).
`/metrics` is per tenant: a token reads its own tenant's job, flow and webhook metrics (the log-wide gauges and process counters only the server's own tenant, `default`, sees). Event streams, webhooks and event consumers are per tenant too: they receive their tenant's events only, and the positions of a tenant's events have gaps where other tenants' events are.

**Cursors** (`nextCursor` of `GET /v1/jobs`, `/v1/jobs/:id/dependencies`,
`/v1/jobs/:id/dependents`, `/v1/workers`, `/v1/unroutable-jobs`, `/v1/group-limits` and `/v1/audit`) are opaque and signed. They are bound to the tenant, the list and its
filters. One used by another tenant, on another list, with other filters, edited, or a raw job id,
gets `400`; `limit` may change between pages. Without `CONVEYOR_CURSOR_SECRET` (32+ characters)
each server process signs with its own key, so a cursor only works on the server that issued it
and until it restarts. Set it when several servers share a database.

Tokens can expire (`expiresAt` on `POST /v1/tokens`, `--expires-in` on the CLI); an expired token
is refused from its next request. Rotating a token (`POST /v1/tokens/:id/rotate` with an optional
`graceSeconds`, up to 7 days, or `conveyor token-rotate <id> --grace 1h`) creates a new secret
with the same name and scopes; the old one keeps working for the grace period (by default it stops
at once) and is then refused. A token is rotated once; revoke it to stop it at once. `lastUsedAt`
is updated at most once a minute.

**Development only:** `CONVEYOR_INSECURE_DISABLE_AUTH=true` serves the API without tokens. It is
refused unless the server listens on a loopback address (`127.0.0.1`, `::1`, `localhost`).

The server also refuses, whatever the token:

- a `Host` that isn't one of its names (421): `localhost`, `127.0.0.1`, `::1` and `CONVEYOR_HOST`
  by default, or the names in `CONVEYOR_ALLOWED_HOSTS` (`*` allows any). This stops DNS rebinding.
  `/health` answers any `Host`, for load balancers and probes that use the IP;
- a request from a browser on another origin (an `Origin` header naming another host: 403);
- a `POST`, `PUT` or `PATCH` with a `Content-Type` other than `application/json` (415), even
  with no body. A request with neither a body nor a `Content-Type` (`curl -X POST`) is accepted;
- a request target that isn't a plain path (400): `//x/v1/tokens`, `.` or `..` segments (also
  percent-encoded), backslashes, absolute-form targets;
- slow and surplus connections: `CONVEYOR_HTTP_HEADERS_TIMEOUT_MS`, `CONVEYOR_HTTP_REQUEST_TIMEOUT_MS`,
  `CONVEYOR_HTTP_KEEP_ALIVE_TIMEOUT_MS` and `CONVEYOR_HTTP_MAX_CONNECTIONS`.

An `x-request-id` of up to 128 characters (`A-Z a-z 0-9 . _ : -`) is echoed back and logged;
anything else is replaced by a generated id.

| Method | Path | Scope |
| --- | --- | --- |
| GET | `/health` | – |
| GET | `/metrics` | metrics |
| POST | `/v1/jobs` | jobs:write |
| POST | `/v1/jobs/bulk` | jobs:write |
| GET | `/v1/jobs?queue=&state=&name=&scheduleId=&concurrencyKey=&tags=a,b&tagMatch=all\|any&createdFrom=&createdBefore=&cursor=&limit=` | jobs:read |
| GET | `/v1/jobs/:id` | jobs:read |
| GET | `/v1/jobs/:id/events` | jobs:read |
| GET | `/v1/jobs/:id/dependencies` · `/dependents?cursor=&limit=` | jobs:read |
| GET | `/v1/jobs/:id/explain` (why the job hasn't started: see below) | jobs:read |
| GET | `/v1/jobs/:id/logs?attempt=&minLevel=&cursor=&limit=` (see [Job logs](#job-logs)) | jobs:read |
| GET | `/v1/jobs/:id/logs/summary` | jobs:read |
| POST | `/v1/flows` | jobs:write |
| GET | `/v1/flows/:id` | jobs:read |
| POST | `/v1/flows/:id/cancel` | jobs:write |
| POST | `/v1/batches` | jobs:write |
| GET | `/v1/batches?state=&cursor=&limit=` | jobs:read |
| GET | `/v1/batches/:id` | jobs:read |
| GET | `/v1/batches/:id/jobs?cursor=&limit=` | jobs:read |
| POST | `/v1/batches/:id/close` | jobs:write |
| POST | `/v1/batches/:id/cancel` | jobs:write |
| POST | `/v1/batches/:id/retry` | jobs:write |
| POST | `/v1/jobs/:id/cancel` | jobs:write |
| POST | `/v1/jobs/:id/retry` | jobs:write |
| POST | `/v1/bulk/preview` (what a bulk action would act on: a count and a sample) | jobs:read |
| POST | `/v1/bulk/cancel` · `/v1/bulk/retry` (one batch of jobs matching a filter) | jobs:write |
| POST | `/v1/bulk/delete` (one batch of finished jobs matching a filter) | admin |
| GET | `/v1/queues` | jobs:read |
| GET | `/v1/queues/:name` | jobs:read |
| GET | `/v1/queues/:name/groups` | jobs:read |
| PUT | `/v1/queues/:name` | admin |
| POST | `/v1/queues/:name/pause` · `/resume` | admin |
| POST | `/v1/queues/:name/retry-dead` | jobs:write |
| GET | `/v1/group-limits?queue=&cursor=&limit=` (every queue's limits, or one queue's) | jobs:read |
| GET | `/v1/queues/:name/group-limit?key=` | jobs:read |
| PUT | `/v1/queues/:name/group-limit?key=` (`{"limit": n}`, n at least 1) | admin |
| DELETE | `/v1/queues/:name/group-limit?key=` | admin |
| GET | `/v1/queues/:name/held?limit=&countCap=` (the queue's full groups and the waiting jobs each holds back) | jobs:read |
| GET | `/v1/queues/:name/breaker` | jobs:read |
| PUT / DELETE | `/v1/queues/:name/breaker` | admin |
| POST | `/v1/queues/:name/breaker/force-open` · `/reset` | admin |
| GET | `/v1/queues/:name/hours` · `/hours/preview?from=&count=` | jobs:read |
| DELETE | `/v1/queues/:name/hours` | admin |
| POST | `/v1/leases` | workers |
| POST | `/v1/jobs/:id/heartbeat` · `/progress` · `/complete` · `/fail` · `/release` | workers |
| POST | `/v1/workers` (`{"id", "queues", "labels", "name", "version", "host", "concurrency"}`: register) | workers |
| POST | `/v1/workers/:id/heartbeat` (200 with `state`: `draining` means finish up; 404/409: register again) | workers |
| GET | `/v1/workers?state=&label=&cursor=&limit=` | jobs:read |
| GET | `/v1/workers/:id` (with the jobs it is running) | jobs:read |
| POST | `/v1/workers/:id/drain` (`{"timeoutMs"}` or `{"deadline"}`; default `CONVEYOR_DRAIN_TIMEOUT_MS`) · `/resume` | admin |
| GET | `/v1/unroutable-jobs?cursor=&limit=` (waiting jobs whose `requiredLabels` no active worker has) | jobs:read |
| POST | `/v1/jobs/:id/logs` (a worker's log lines, with its lease; see [Job logs](#job-logs)) | workers |
| GET/POST | `/v1/schedules` | jobs:read / admin |
| GET/PATCH/DELETE | `/v1/schedules/:id` | jobs:read / admin |
| POST | `/v1/schedules/:id/trigger` | jobs:write |
| GET/POST | `/v1/webhooks` | admin |
| POST | `/v1/webhooks/:id/rotate-secret` | admin |
| DELETE | `/v1/webhooks/:id` | admin |
| GET | `/v1/webhooks/:id/deliveries` | admin |
| POST | `/v1/webhooks/:id/deliveries/:deliveryId/redeliver` | admin |
| GET | `/v1/events?types=&queue=&tags=&tagMatch=` (Server-Sent Events, see [Event stream](#event-stream)) | jobs:read |
| GET/POST | `/v1/tokens` | admin |
| POST | `/v1/tokens/:id/rotate` | admin |
| DELETE | `/v1/tokens/:id` | admin |
| GET/POST | `/v1/tenants` (`{"id", "name"}`) | system token |
| GET/PATCH | `/v1/tenants/:id` (`{"status": "suspended" \| "active", "quotas": {...}, "jobLogCaps": {...}}`) | system token |
| POST | `/v1/tenants/:id/tokens` (`{"name", "scopes", "expiresAt"}`) | system token |
| GET | `/v1/tenants/:id/usage` | system token |
| GET | `/v1/usage` | jobs:read |
| GET | `/v1/audit?tenant=&cursor=&limit=` | admin, or a system token (`tenant` for system tokens only) |

Errors use one shape: `{"error": {"code": "validation_error", "message": "..."}}`.

Workers and labels: `POST /v1/jobs` takes `requiredLabels` (at most 32 labels of up to 63
characters: lower case letters, digits and `_ . : = -`, e.g. `gpu` or `region=eu`); such a job
is claimed only by a worker registered with all of them, and its views show `requiredLabels`. A
worker in any language registers with `POST /v1/workers`, heartbeats, and claims with
`POST /v1/leases` passing the id it registered under (`workerId`); a draining, stale or left
worker gets nothing (204). A worker that never registers claims as before. Worker events
(`worker.registered`, `worker.draining`, `worker.resumed`, `worker.stale`, `worker.left`) and
`job.released` are in the event stream (`/v1/events?worker=<id>` keeps those about one worker;
repeat `worker` for several) and can be sent to webhooks, with the worker's id in the data.
`GET /v1/workers?label=` looks at 1000 workers a call, so a page can be short (even empty) and
still have a `nextCursor`; `GET /v1/unroutable-jobs` likewise (1000 labelled jobs a call).

**Concurrency groups.** A group is a queue and a key; the key is the `key` query parameter of the
`group-limit` routes (URL-encoded), not a path segment, because a key may hold any character but
NUL (`/`, `\`, `..` included), which a path can't carry here. A limit is
`{"queue", "concurrencyKey", "limit", "createdAt", "updatedAt"}` (`limit`: how many of the group's
jobs may run at once); `GET` of a group without one, and `DELETE` of it, are `404`. The field's
earlier name is still accepted by `PUT` for one release, with a `conveyor-deprecation` response
header (see [docs/upgrading.md](docs/upgrading.md)); sending both names with different values is a
`400`. `POST /v1/jobs`, `/v1/jobs/bulk` and `/v1/flows` take a
`concurrencyKey` per job, every job's JSON shows it, and schedules take one for the jobs they enqueue
(`PATCH` with `"concurrencyKey": null` removes it). `GET /v1/queues/:name/held` answers
`{"queue", "groups": [{"concurrencyKey", "limit", "active", "waiting", "waitingCapped"}], "truncated"}`:
the groups whose running jobs are at their limit, at most `?limit=` groups (default 50, at most 500), each
with its waiting jobs counted up to `countCap` (default 10,000, at most 100,000; `waitingCapped`:
there are at least that many). It reads only the queue's running jobs with a key and those groups'
waiting jobs, never the queue's whole backlog (see [docs/concurrency-groups.md](docs/concurrency-groups.md)).

**Why hasn't my job started?** `GET /v1/jobs/:id/explain` (CLI: `conveyor explain <id>`) answers
`{"jobId", "state", "queue", "concurrencyKey", "claimable", "reasons": [{"code", "message",
"blocking", "details"}], "checkedAt"}`. The reasons follow the checks a claim makes, in its order:
the job's state (`finished`, `running`, `lease_expired`, `blocked` with its unfinished dependencies,
`delayed`, `retry_backoff`, `promotion_due`), then for a waiting job its queue (`queue_paused`,
`queue_full`), its group (`group_full`, with the running count and the limit) and the waiting jobs a
claim takes first (`jobs_ahead`, counted up to 1,000), or `ready`. `blocking` says whether the
reason alone stops a claim; `claimable` is true when none does. Two notes are never guesses:
`rate_limit` (rate limits are kept in each process's memory, so Conveyor can't see whether a worker
is waiting for a token) and `workers` (no registry says which workers claim which queues). The
`code`s are stable; the messages are for people. It is a snapshot: the facts can change right after.

Limits:
- A claim (`POST /v1/leases`) names 1 to 100 valid queue names.
- A result is at most `CONVEYOR_MAX_RESULT_BYTES` of JSON. Over it, 400, and the job stays leased,
  so the worker can fail it.
- Error text is cut to 8 KiB, marked `[truncated]`.
- A schedule's payload is held to `CONVEYOR_MAX_PAYLOAD_BYTES`, like a job's.
- JSON nested too deeply to store is a 400.
- Two requests creating a schedule with the same name at once get one 201 and one 409.
- A job has at most 10 tags, a tag filter at most 5, and a bulk call at most 500 jobs.
- Bulk previews and batches are limited to `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` (60) per tenant
  and process. Over it, `429` `{"error": {"code": "limit_exceeded", ..., "limit":
  "bulkMaxCallsPerMinute", "max": 60, "retryAfterMs": ...}}`, with a `Retry-After` header.
- A query that PostgreSQL stops at `CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS` is a `503`
  `query_timeout`: narrow the filter.

What each limit bounds, and what isn't bounded: [docs/tags.md](docs/tags.md#abuse-and-limits).

`GET /v1/jobs?state=` takes any job state: `blocked`, `delayed`, `waiting`, `active`, `completed`,
`dead`, `cancelled` or `expired`. A job's deadline shows as `expireAfterMs` and `expiresAt` (ISO-8601)
only for a job that has one, and a queue's `defaultExpireAfterMs` only when it is set (not 0): jobs
and queues without a deadline look as they always have. `POST /v1/jobs/:id/retry` takes an optional
body, `{"expireAfterMs": n}` or `{"expiresAt": "<time>"}`, replacing the job's deadline.

`examples/http-worker.mjs` is a complete worker that uses only the HTTP protocol.

### Circuit breakers

A queue's circuit breaker ([docs/circuit-breaker.md](docs/circuit-breaker.md)) is its own resource
under the queue. Every change is audited as `queue.update`.

- `PUT /v1/queues/:name/breaker` turns it on or changes some of its settings. The body is any of
  `failureRate` (over 0, at most 1), `minCalls`, `windowMs`, `cooldownMs`, `maxCooldownMs`
  (at least `cooldownMs`) and `probes`; those not given are kept, or take their defaults for a
  new breaker (0.5, 20, 60000, 30000, 600000, 3). An unknown or out-of-range setting, a body that
  isn't a JSON object, or a name that isn't a queue name gets 400 and changes nothing; the message
  shows at most 64 characters of a refused value.
- A tenant may have at most `CONVEYOR_BREAKER_MAX_QUEUES` (1000) queues with a breaker: one more
  gets 409 (`conflict`), and turning one off frees its slot.
- `GET /v1/queues/:name/breaker` shows it, and so do the queue routes, in their `breaker` field
  (`null` for a queue without one).
- `POST /v1/queues/:name/breaker/force-open` holds it open until `POST …/reset` closes it.
- `DELETE /v1/queues/:name/breaker` turns it off (a queue without one is left as it is: 204).
- `GET`, `force-open` and `reset` get 404 for a queue without a breaker.

The breaker shows `{"queue", "settings", "state", "since", "openUntil", "cooldownMs", "window":
{"calls", "failures", "failureRate"}, "probeSuccesses"}`, with times in milliseconds since the
epoch. `state` is `closed`, `open`, `half_open` (worked out from the clock once the cool-down has
passed) or `forced_open`.

It records `queue.breaker_opened` (`reason`: `threshold`, `probe_failed` or `forced`, with
`failureRate`, `calls`, `failures` and `openUntil`) and `queue.breaker_closed` (`reason`:
`probes_succeeded`, `reset`, or `turned_off`: turned off while open or forced open) with the
change, in the same transaction. They go to the event stream, to webhooks and to the in-process
event bus.

### Webhook signatures

Webhooks can subscribe to `job.enqueued`, `job.completed`, `job.failed`,
`job.retrying`, `job.dead`, `job.cancelled`, `job.expired`, `flow.completed`, `flow.failed`,
`batch.completed`, `batch.failed`, `batch.cancelled`, `batch.retried`, `group.limit_set` and `group.limit_removed` (a concurrency group's limit set or changed, or removed; see
[docs/concurrency-groups.md](docs/concurrency-groups.md)), `queue.breaker_opened` and `queue.breaker_closed` (a queue's circuit breaker opening or closing, [docs/circuit-breaker.md](docs/circuit-breaker.md)), or `*` for all of them. A job event's
`data` has `batchId` when the job is in a batch (and only then), and `expiresAt` (and
`expireAfterMs`) if it has a deadline; `job.expired` adds `"reason": "deadline_passed"`. A batch event's `data` is the
batch's `id`, `name`, `outcome`, final `counts` and `total`, the `callbackJobId` it enqueued (or
null) and `finishedAt`; a webhook limited to some queues doesn't get batch events. `POST /v1/webhooks` takes `{"url", "events", "queues", "tags", "tagMatch", "secret"}`:
`queues` and `tags` narrow what is sent.
- **Tags.** Up to 5 tags, and `"tagMatch": "all"` (the default: jobs with every one of them) or
  `"any"` (with at least one). They are matched the same way as `GET /v1/jobs?tags=`.
- **Which tags count.** The tags the event recorded, so a later change of the job's tags changes
  which of its later events are sent, not which earlier ones were.
- **Flow verdicts** are sent if one of the flow's jobs is in the queues and has the tags.

See [docs/tags.md](docs/tags.md#events-webhooks-and-the-event-stream).

Each delivery carries `conveyor-signature: t=<unix>,v1=<hex>`, where `v1` is the lowercase hex
HMAC-SHA256 of `"<t>.<raw body>"` using the webhook secret. Verify it with
`verifyWebhook(secret, rawBody, header)` from this package: it parses the header strictly
(`t` a whole number of seconds in plain decimal, each `v1` 64 lowercase hex digits), compares in
constant time, and refuses a timestamp more than 300 seconds from now (`{ toleranceSec }` to
change that). A captured delivery can be replayed within that window, so deduplicate on the
body's `id` (signed, and the same for every attempt of a delivery).

Secrets you supply are 32 to 256 bytes. `POST /v1/webhooks/:id/rotate-secret` (optionally
`{"secret": "...", "graceSeconds": 86400}`) replaces the secret; for the grace period (24 hours by
default, up to 30 days, `0` for none) deliveries carry two `v1` signatures, one per secret, so a
receiver can switch whenever it likes: `verifyWebhook([newSecret, oldSecret], body, header)`
accepts either.

Headers with whitespace around their parts (`t=1, v1=...`), which the old parser tolerated, are
still accepted in this release with a `DeprecationWarning` (`CONVEYOR_DEP_WEBHOOK_SIGNATURE_FORMAT`).
The next minor release refuses them by default, and the one after removes the fallback; pass
`{ legacyHeaders: "reject" }` to refuse them now. Conveyor has never sent that format.

**Where webhooks may point.** A URL must be `http` or `https` (`https` only with
`CONVEYOR_WEBHOOK_REQUIRE_HTTPS=true`), without a user name or password, and at most 2048
characters. Loopback, private, link-local, cloud metadata, CGNAT, unique-local, multicast and
unspecified addresses are refused, in every notation (decimal, hex and octal IPv4, IPv6,
IPv4-mapped and NAT64 IPv6). The check is made when a webhook is registered (its host name is
resolved) and again at every delivery, on the address the connection is made to, so a name that
later resolves to an internal address (DNS rebinding) is refused. Redirects are not followed (a
3xx is a failed attempt), and response bodies are not read. For development against local
receivers, set `CONVEYOR_WEBHOOK_ALLOW_PRIVATE=true`.

### Job logs

What a job's handlers wrote with `ctx.log` (see [Embedding](#embedding)), a page at a time:

```
GET /v1/jobs/:id/logs?attempt=2&minLevel=warn&limit=100&cursor=...
{ "items": [{ "seq": 17, "attempt": 2, "level": "error", "message": "gave up", "fields": { "code": "E1" }, "at": "2026-..." }],
  "nextCursor": "c1....", "complete": false, "jobState": "active", "pruned": null }
```

Lines come in the order they were stored (`seq`, across attempts). `attempt` keeps one attempt's lines,
`minLevel` (`debug`, `info`, `warn`, `error`) that level and above. `limit` is 100 by default and
500 at most, and a page also stops at `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES` (1 MiB) of lines (at least
one line). `attempt` and `limit` are plain positive numbers (`2`, not `02` or `1e2`) and `minLevel` a
level exactly; anything else is a 400. `nextCursor` is always given (bound to your tenant, the job and the filters, like every
cursor), so you can **follow a running job**: ask again with it and you get only newer lines.
`complete: true` means nothing more can come. The page is the last one, and the job is completed,
dead or cancelled (or, with `attempt`, that attempt is over). So: lines in the page, ask again at
once; an empty page and `complete: false`, nothing yet: wait a moment and ask again; `complete:
true`, stop. (A manual retry of a dead or cancelled job starts a new attempt; its lines come after
the same cursor.)

`GET /v1/jobs/:id/logs/summary` gives the totals without reading the lines: lines kept per level,
dropped lines (past a size cap) per attempt, bytes used against each cap (`caps.line`, `attempt`,
`job`, `tenant`: the tenant's own caps where set, this server's settings otherwise), and the first
and last line's times. Another tenant's job is not found (404), as everywhere.

Both routes together take at most `CONVEYOR_JOB_LOG_READS_PER_SECOND` (50) requests a second per
tenant per API process; past it they answer `429` with `"code": "rate_limited"`, `retryAfterMs` and
a `Retry-After` header.

An HTTP worker writes its job's log with its lease:

```
POST /v1/jobs/:id/logs
{ "leaseToken": "...", "lines": [{ "level": "warn", "message": "slow", "fields": { "ms": 812 }, "at": "2026-..." }], "droppedBefore": 0 }
-> { "attempt": 1, "stored": 1, "dropped": 0 }
```

The same caps and checks as an in-process worker's `ctx.log` (`at` is optional, the server's time
if absent; `droppedBefore` is how many lines the worker dropped itself, added to the attempt's
count). At most 1000 lines a request; a malformed line is a 400 and nothing is stored. A lost lease
is 409, another tenant's job 404, and more than `CONVEYOR_JOB_LOG_APPENDS_PER_SECOND` (200) requests
a second per tenant a 429. The lease (`POST /v1/leases`) says which caps apply, in `jobLogCaps`.
`HttpLeaseSource` (see [Embedding](#embedding)) does all of this for a `Worker`.

Lines removed by retention (`CONVEYOR_JOB_LOG_RETENTION_MS`) read as pruned, not as an empty log.
Both routes have `pruned`: `null`, or `{ "at", "lines", "bytes", "attempts" }` (when, and what was
removed). In the summary each attempt has its `prunedAt`, and keeps its counts of what it wrote.

The job's own view (`GET /v1/jobs/:id`) doesn't include its log.

### Event stream

`GET /v1/events` streams the event log as Server-Sent Events: each message's `id` is the event's
position in the log, `event` its type (every recorded event: `job.*`, `queue.*`,
`schedule.fired`, `flow.*`, `batch.*`, `group.*`; not `job.progress`), and `data` the event as stored (JSON:
`id`, `position`, `type`, `at`, `jobId`, `queue`, `flowId`, `batchId` (only for an event about a
batch or one of its jobs), `traceparent`, `data`; a job event's `data.job` has `concurrencyKey` only if the job has one). Authenticate with the
`Authorization` header (tokens in URLs aren't accepted), so use a fetch-based SSE client rather
than the browser's `EventSource`:

```js
const res = await fetch("http://127.0.0.1:7420/v1/events?types=job.*&queue=emails", {
  headers: { authorization: `Bearer ${token}`, "last-event-id": lastSeen ?? "" },
});
// read res.body as text/event-stream: blocks separated by a blank line, "id:", "event:", "data:" lines
```

- **Resuming.** Send `Last-Event-Id` (or `?after=<position>`): you get every event still in the log
  after that position, then new ones as they happen, with no gap and no duplicate. Without it, the
  stream starts with what happens from now on. If events after that position were deleted by
  retention (`CONVEYOR_EVENT_RETENTION_MS`), the stream first sends one `reset` event whose data is
  `{"after": <yours>, "oldestPosition": <first one left>}`, then carries on from there. Any `serve`
  can serve the stream: positions are the same everywhere.
- **Filters.**
  - `types`: a comma list of event types, prefixes ending in `*` (`job.*`) or `*`.
  - `queue`: a comma list of queues. A flow verdict matches if one of the flow's jobs is in one; a
    batch event never does.
  - `tags`: a comma list of up to 5 tags, and `tagMatch` (`all`, the default, or `any`). These
    match the tags each event recorded: a job event's copy of the job, or the job that
    `schedule.fired` enqueued. Queue events never match a tag filter.
  - `batch`: one batch id: that batch's own events and its jobs' (not its callback job's, which is
    in no batch).
  - `jobId`: a comma list of up to 100 job ids, for the events of those jobs only (`job.expired`
    included; a flow verdict by the job it names).

  They mean what a webhook's event types, queues and tags mean. A replayed stream (`after`,
  `Last-Event-Id`) matches exactly what the live one did.
- **Tags in the data.** A job's copy in an event has `tags` (last) only when the job has tags.
  Events of jobs without tags are exactly as they were before tags existed.
- **Heartbeats.** A comment line every `CONVEYOR_STREAM_HEARTBEAT_MS` (15 s). It also carries the
  position the stream has looked at as its `id`, so a client whose filters matched nothing for a
  while doesn't rescan those events when it reconnects.
- **Limits.** At most `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) streams per `serve` process; more get
  503. At most `CONVEYOR_STREAM_MAX_PER_TENANT` (50) of them for one tenant; more get `429`
  (`limit_exceeded`). A stream whose client doesn't read (more than
  `CONVEYOR_STREAM_MAX_BUFFER_BYTES`, 1 MiB, waiting to be sent) is closed; the client reconnects
  with its `Last-Event-Id`.
- **Suspension.** A suspended tenant's open streams end, and its reconnects get 403.

### Webhook delivery

Every change records its events in the database, whichever process makes it (`serve`,
`conveyor worker`, the CLI), and `serve` delivers them: run at least one `serve` for webhooks to
be sent. A webhook receives the events that happen after it was created. Delivery is at least
once: a `serve` that dies after sending but before recording the answer is followed by a second
send of the same delivery. Every delivery of an event (retries, a takeover, a redelivery) has the
same event id, in the `conveyor-event-id` header and as `id` in the body, so a receiver can drop
repeats. The body also has the event's `position` in the event log (it increases with every
event), its `event` type and `createdAt`. A job event's `data` is the job's `id`, `queue`, `name`,
`state`, `attempts`, `result` and `lastError`, plus its `concurrencyKey` if it has one (a job without
a key gets exactly the body it always had). `tags` comes last, only when the job has tags, so the body of a job without tags is the same as before
tags existed. A flow verdict's `jobs` each carry their `tags` the same way.

A failed attempt (not 2xx, a network error, or no answer within `CONVEYOR_WEBHOOK_TIMEOUT_MS`) is
retried after `CONVEYOR_WEBHOOK_RETRY_BASE_MS` (2 s), then twice as long each time, with jitter,
up to `CONVEYOR_WEBHOOK_RETRY_MAX_MS` (5 min), for up to `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` (5)
attempts; then the delivery is `failed` (dead). `POST /v1/webhooks/:id/deliveries/:deliveryId/redeliver`
sends one again as a fresh delivery (a new delivery id and its own attempts, the same event id and
body). A webhook receives one job's events in order: a job's later event waits until the earlier
one was delivered or failed. Several `serve` processes can run: each event is delivered by one.
Only admins can create webhooks, and their URLs may not point at internal addresses (see
[Webhook signatures](#webhook-signatures), "Where webhooks may point").

## Metrics and tracing

(Operating them: [docs/operations.md](docs/operations.md#metrics).)

`GET /metrics` (Prometheus text format) shows the same job metrics in every `serve`, whichever
process made the change (`serve`, `conveyor worker`, the CLI): they are folded from the event log
into the database, each event counted once, and every serve renders them from there. Don't `sum()`
them across serve instances (that counts everything once per serve); pick one, or use `max()`.
Each scrape first folds what is new, so they are up to date when scraped.

| Metric | Type | What |
| --- | --- | --- |
| `conveyor_jobs_enqueued_total`, `_completed_total`, `_failed_total`, `_dead_total`, `_reaped_total`, `_cancelled_by_dependency_total`, `_expired_total` | counter | by `queue` (failed counts attempts; a retry counts as enqueued again; expired counts `job.expired`) |
| `conveyor_flows_finished_total` | counter | by `event` (`flow.completed`, `flow.failed`) |
| `conveyor_jobs_claimed_aged_total` | counter | jobs claimed because they had aged (priority aging), no labels ([docs/fairness.md](docs/fairness.md)) |
| `conveyor_batches_finished_total` | counter | by `outcome` (`completed`, `failed`, `cancelled`); each finish of a retried batch counts |
| `conveyor_batch_duration_seconds` | histogram | from a batch's creation to its finish (no labels: never a batch's id or name) |
| `conveyor_batches` | gauge | batches by `state`, read at scrape time |
| `conveyor_job_wait_seconds` | histogram | from when a job was due (its enqueue, or the run time it was given) to its start, by `queue` |
| `conveyor_job_duration_seconds` | histogram | from a job's start to its completion, by `queue` |
| `conveyor_job_blocked_seconds` | histogram | time blocked on dependencies before release, by `queue` |
| `conveyor_webhook_delivery_seconds` | histogram | from an event to its successful webhook delivery, by the event's `queue` (none for flow verdicts) |
| `conveyor_bulk_calls_total` | counter | bulk action batches (cancel, retry, delete calls; previews aren't counted), by `action` (`cancel`, `retry`, `delete`) and `outcome` (`done`, `more`, `quota`, `failed`) |
| `conveyor_bulk_jobs_changed_total`, `conveyor_bulk_dependents_changed_total` | counter | jobs bulk actions changed, and the dependents changed with them, by `action` |
| `conveyor_bulk_jobs_skipped_total` | counter | jobs bulk actions matched and left alone, by `action` and `reason` (`changed`, `unique_key`, `dependency`, `dependents`, `rate_window`) |
| `conveyor_bulk_apply_seconds` | histogram | how long a bulk call's apply step took, lock waits included, by `action` |
| `conveyor_breaker_opened_total` | counter | times a queue's circuit breaker opened, by `queue` and `reason` (`threshold`, `probe_failed`, `forced`) |
| `conveyor_breaker_probes_total` | counter | circuit breaker probes (jobs claimed while half-open), by `queue` and `outcome` (`succeeded`, `failed`) |

The histograms have fixed buckets (`_bucket{le=...}`, `_sum`, `_count`), so they aggregate and
`histogram_quantile()` works on them: 5 ms to an hour for wait and duration, 0.1 s to a day for
blocked time, 50 ms to 30 minutes for webhook latency, 5 ms to 30 s for a bulk call's apply step. They live in the database (table
`metric_samples`), so they survive restarts; a new installation starts them from the first event
kept in the event log.
At most `CONVEYOR_METRICS_MAX_QUEUES` (100) queues get their own `queue` label; the metrics of
queues seen after that are counted under `queue="other"`. Bulk action metrics have no `queue`
label. Their labels come from fixed lists only, never from a tag or a filter, so a tenant has at
most 33 bulk counter series and 3 histograms however many tags its jobs use. A bulk call's samples
are written in its own transaction: a batch is counted once, when it commits. A call that fails is
rolled back and counted as `failed`.

**Job logs**, per tenant (each tenant's metrics token sees its own), with no label at all, read
from one row of counters at scrape time (never the lines):

| Metric | Type | What |
| --- | --- | --- |
| `conveyor_job_log_lines` / `conveyor_job_log_bytes` | gauge | lines kept (stored and not pruned), and their bytes: what the tenant cap counts |
| `conveyor_job_log_tenant_cap_bytes` | gauge | the tenant's job log cap (its own, or the server's setting) |
| `conveyor_job_log_dropped_lines_total` | counter | lines not stored: past a cap, or dropped by a worker's writer |
| `conveyor_job_log_pruned_lines_total` | counter | lines removed by retention |
| `conveyor_job_log_capped_jobs_total` | counter | jobs that had a line refused for a cap, each counted once |

The counters cover the tenant's whole life: they don't go down when jobs are deleted.

Gauges are read from the database at scrape time: `conveyor_queue_jobs{queue,state}`,
`conveyor_breaker_state{queue}` (each queue with a circuit breaker: 0 closed, 1 half-open, 2 open,
3 forced open; as the API shows it),
`conveyor_queue_hours_open{queue}` (1 open, 0 closed by its hours; only queues with hours),
`conveyor_jobs_overdue{queue}` (waiting and delayed jobs past their deadline that the expiry sweep
hasn't marked yet; read through the deadline index, so it costs only those jobs),
`conveyor_jobs_expired_total{queue}`, `conveyor_webhook_deliveries{status}`, `conveyor_event_log_*`,
`conveyor_event_consumer_backlog*`, `conveyor_workers{state}` (registered workers by state) and
`conveyor_unroutable_jobs` (waiting jobs no active worker can run, among the 1000 newest that
require labels; stale and left counted up to 10000 each, so a scrape reads a bounded number of
rows however many old workers a tenant has). `conveyor_worker_jobs_released_total{queue,reason}` counts the running jobs the
worker sweep took from stale (`worker_stale`) or drained (`drain_deadline`) workers. No metric
has a worker's id, name or labels as a label. `conveyor_event_consumer_backlog*`, For concurrency groups with a limit:
`conveyor_group_jobs{queue,key,state}` (`state` `active`, or `waiting` counted up to 1,000),
`conveyor_group_limit{queue,key}` and `conveyor_group_metrics_truncated`. At most
`CONVEYOR_METRICS_MAX_GROUPS` (50) groups per tenant get series, full groups first, then the
others in queue and key order; `conveyor_group_metrics_truncated` is 1 when some were left out
(`0` turns the group metrics off). The `key` label is the job's key as given: keep keys free of
secrets, and mind the series count (three per group, and one more in this release: the limit's
metric under its earlier name, kept for one release; see [docs/upgrading.md](docs/upgrading.md)). A few describe the serve process itself:
`conveyor_webhook_attempts_total{outcome}` (attempts it made), `conveyor_event_streams`,
`conveyor_event_stream_bytes_total` and `conveyor_event_streams_closed_slow_total`.

Two claim counters cover every process that claims, workers included:
`conveyor_claims_throttled_total` (claims that got no job because a queue was out of rate-limit
tokens) and `conveyor_claims_group_skipped_total{reason}` (claims that passed over a group at its
per-group `concurrency` or `rate` limit). Each process counts its claims in memory, so a claim
costs no extra write, and adds the counts to the database every 10 seconds (and when it stops),
so they can lag by up to 10 s (see [docs/fairness.md](docs/fairness.md)).

**Trace context.** Give a job a W3C `traceparent` when enqueueing it: the `traceparent` header of
`POST /v1/jobs`, `/v1/jobs/bulk` and `/v1/flows` (every job of the flow), `--traceparent` of
`conveyor enqueue`, or `traceparent` in `enqueue()` / `enqueueFlow()`. An invalid value is ignored
(the job has none), not refused. The job keeps it across retries (`traceparent` in the job's JSON),
its worker's log lines carry it, every event of the job has it (`traceparent` in the event stream),
and each webhook attempt for those events sends a `traceparent` header with the same trace id and a
span id of its own. Conveyor doesn't record spans itself. Queue and flow-verdict events carry no
trace.

## CLI

```
conveyor migrate | serve | worker [--name n] [--label l ...] [--worker-version v]
conveyor enqueue <queue> <name> [--payload json] [--delay ms] [--priority n] [--unique key]
                 [--depends-on id,id] [--on-failure fail|ignore|continue] [--traceparent value]
                 [--group name]
                 [--batch id]
                 [--label key=value ...]
                 [--concurrency-key key]
                 [--expire-after 30m | --expires-at 2030-01-31T12:00:00Z]   (0: no deadline)
conveyor workers [--state s] [--label l] [--limit n] | worker-show <id>
conveyor worker-drain <id> [--timeout ms] | worker-resume <id> | unroutable [--limit n]
conveyor flow-submit <file.json | -> | flow <id> | flow-cancel <id>
conveyor batch-create [--name n] [--metadata json] [--callback-queue q --callback-name n [--callback-data json]]
conveyor batch-show <id> | batch-list [--state s] [--limit n]
conveyor batch-close <id> | batch-cancel <id> | batch-retry <id>
conveyor enqueue ... [--tags a,b]         (a comma list, split as ?tags= is: nothing trimmed)
conveyor jobs [--queue q] [--state s] [--concurrency-key key] [--tags a,b] [--tag-match all|any]
              [--created-from iso] [--created-before iso] [--limit n] [--cursor id] | job <id> | cancel <id>
conveyor bulk preview [filter] [--action a] [--sample n] | bulk cancel|retry|delete [filter]
              [--limit n] [--cursor id] [--all]    (filter: --queue --state --job --tags --tag-match
              --created-from --created-before)
conveyor explain <id>                     (why the job hasn't started: what holds it back)
conveyor retry <id> [--expire-after 30m | --expires-at time]   (a new deadline replaces the job's)
conveyor logs <id> [--attempt n] [--min-level level] [--limit n] [--json] | logs <id> --follow [...]
conveyor logs-summary <id> [--json]
conveyor queues | pause <q> | resume <q> | queue-set <q> [... | --default-expire-after 30m | 0] | dlq <q> [--retry]
conveyor queue-set <q> [--group-concurrency n] [--group-rate-max n --group-rate-interval ms]   (0 clears)
conveyor groups <q> [--limit n] [--cursor c]
conveyor group-limit-set <q> <key> <limit> | group-limit <q> <key> | group-limit-rm <q> <key>
conveyor group-limits [--queue q] [--limit n] [--cursor c] | held <q> [--limit n] [--count-cap n]
conveyor queues-export [--out file] | queues-import <file|->   (a tenant's fairness settings)
conveyor schedules | schedule-add <name> --queue q --job j --cron "expr" [--tz zone] [--concurrency-key key] [--tags a,b] | schedule-rm <id>
conveyor breaker <q> | breaker-set <q> [--failure-rate r] [--min-calls n] [--window ms] [--cooldown ms]
                 [--max-cooldown ms] [--probes n] | breaker-open <q> | breaker-reset <q> | breaker-off <q>
conveyor queue-hours <q> | queue-hours-set <q> <file.json | -> | queue-hours-set <q> --tz zone [--weekly ...] [--blackout ...]
conveyor queue-hours-clear <q> | queue-hours-preview <q> [--from time] [--count n]
conveyor token-create <name> --scopes a,b [--expires-in 30d] | tokens | token-revoke <id>
conveyor token-rotate <id> [--grace 1h] [--expires-in 30d]
conveyor tenants [list] | tenants create <id> [--name n] [quota options] | tenants suspend <id> | tenants resume <id>
conveyor tenants quota <id> [--max-jobs n] [--max-schedules n] [--max-webhooks n] [--max-tokens n]
                 [--max-enqueue-rate n]     (a number, or unlimited) | tenants usage <id>
                 [--max-workers n] [--max-labels-per-job n]   (a number, or default)
conveyor tenants log-caps <id> [--line-bytes n] [--attempt-bytes n] [--job-bytes n] [--tenant-bytes n]
                 (a number of bytes, or default: the server's setting)
conveyor audit [--tenant id] [--limit n] [--action name]       (with each change's details: a group's limit before -> after)
conveyor tokens create <name> --scopes a,b [--tenant id] | tokens create <name> --system
conveyor tokens [list] [--tenant id | --system] | tokens revoke <id> [--tenant id | --system]
conveyor export [--out file] | import <file|-> [--verify-only]
```

Workers and labels from the CLI (a label is 1-63 lower case letters, digits and `_ . : = -`):

```bash
# a worker that registers (its id is host:pid:random; --name is for people), offering two labels:
# it runs jobs that require any of them, or none
conveyor worker --handlers h.js --queues render --name gpu-1 --label gpu --label region=eu
conveyor enqueue render frame --label gpu            # only a registered worker with gpu runs it
conveyor workers --state active --label gpu          # who can run it, with their ids
conveyor worker-show <id>                            # a worker and the jobs it is running
conveyor worker-drain <id> --timeout 60000           # no new jobs; it exits when done (what still runs at 60 s is handed over)
conveyor worker-resume <id>                          # changed your mind: back in service
conveyor unroutable                                  # waiting jobs no active worker has the labels for
conveyor tenants quota acme --max-workers 20 --max-labels-per-job 4
```

An unknown worker is `error: worker <id> not found`; one that has stopped heartbeating (stale) or
has left can't be drained or resumed (`error: worker <id> has left and can't be resumed: it must
register again`: restart it). An invalid label is refused with the rule, before anything is
written (a `worker` with one doesn't start).

Deadlines (`--expire-after` takes a duration with `s`, `m`, `h` or `d`, at most `36525d`; `0` is
none; `--expires-at` an ISO-8601 time in the future; one or the other):

```bash
conveyor enqueue reports build --expire-after 15m              # must start within 15 minutes of being runnable
conveyor enqueue reports build --expires-at 2030-01-31T12:00:00Z
conveyor enqueue reports build --expire-after 0                # no deadline, whatever the queue's default
conveyor queue-set reports --default-expire-after 1h           # jobs enqueued without one get 1h
conveyor queue-set reports --default-expire-after 0            # clears it (queued jobs keep theirs)
conveyor jobs --queue reports --state expired                  # the jobs that expired
conveyor retry <id> --expire-after 30m                         # back to waiting, with a new deadline
conveyor retry <id> --expires-at 2030-02-01T00:00:00Z          # needed once an absolute one has passed
conveyor tenants usage <id>                                    # expiredJobs, jobsWithDeadline (when there are some)
conveyor audit --action queue.update                           # who changed a default, from what to what
```

Both options at once, a `--expires-at` in the past (or not after the run time `--delay` gives), or
one that isn't a time, is an error naming the option; a retry of a job that doesn't exist says so.

`--tenant <id>` picks the tenant of any command that reads or changes a tenant's jobs, queues,
schedules or tokens (default: `default`, so existing scripts keep working). A tenant that doesn't
exist or is suspended is refused. `serve`, `migrate`, `export`, `import` and `tenants` don't take it.

Run `conveyor --help` for details.

`conveyor logs <id>` prints a job's log, one line per log line:
`2026-01-05T12:00:00.000Z  WARN   a2 #17  slow query  ms=5012.5 host=db-1`. That is the time, the
level, the attempt and the line's place in the log (`seq`), the message, then the fields. Control
characters in a message are shown escaped (`\x1b`), so a job can't take over your terminal.
`--json` prints one JSON object per line instead (as `GET /v1/jobs/:id/logs` shows a line), for
scripts. `--follow` keeps printing new lines until no more can come, and then exits 0 on its own.
That is once the job has finished, or, with `--attempt`, once that attempt is over. Ctrl-C stops
it (exit 130). It asks every 500 ms while lines come, waiting longer (up to 5 s) while nothing
does. A note on stderr tells when retention removed lines. `conveyor logs-summary <id>` shows
lines per level, dropped and pruned lines, bytes against each cap and the first and last line's
times (`--json`: as `GET /v1/jobs/:id/logs/summary`).

## Configuration

Environment variables (see `.env.example`):

| Variable | Default |
| --- | --- |
| `CONVEYOR_DB` | `./conveyor.db` |
| `CONVEYOR_HOST` / `CONVEYOR_PORT` | `127.0.0.1` / `7420` |
| `CONVEYOR_LOG_LEVEL` | `info` |
| `CONVEYOR_LEASE_MS` | `30000` |
| `CONVEYOR_HEARTBEAT_MS` | `10000` |
| `CONVEYOR_WORKER_TIMEOUT_MS` | `30000` |
| `CONVEYOR_DRAIN_TIMEOUT_MS` | `300000` |
| `CONVEYOR_MAX_WORKERS` | `0` (unlimited). A tenant's `maxWorkers` unless it has its own |
| `CONVEYOR_MAX_LABELS_PER_JOB` | `32` (0-32). A tenant's `maxLabelsPerJob` unless it has its own |
| `CONVEYOR_WORKER_RETENTION_MS` | 7 days (`0`: forever). A stale or left worker running nothing is removed this long after it went so |
| `CONVEYOR_REAPER_INTERVAL_MS` | `5000` |
| `CONVEYOR_SCHEDULER_INTERVAL_MS` | `1000` |
| `CONVEYOR_WEBHOOK_TIMEOUT_MS` | `5000` |
| `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` | `5`. Attempts per webhook delivery; then it is `failed` (see [Webhook delivery](#webhook-delivery)) |
| `CONVEYOR_WEBHOOK_RETRY_BASE_MS` / `CONVEYOR_WEBHOOK_RETRY_MAX_MS` | `2000` / `300000`. A failed webhook attempt is retried after the base delay, doubling each time (with jitter), up to the maximum |
| `CONVEYOR_RETENTION_MS` | 7 days. Completed, cancelled and expired jobs older than this are deleted, unless a job that depends on them is unfinished or their queue sets its own limits; dead jobs are kept unless their queue sets a limit. `0` turns retention off, queues' own limits included (docs/retention.md) |
| `CONVEYOR_RETENTION_BATCH` | `1000`. Jobs one cleanup pass deletes (or archives) at most, in one transaction (docs/retention.md: sizing) |
| `CONVEYOR_RETENTION_INTERVAL_MS` | `60000`. How often each `serve` and `worker` runs a cleanup pass |
| `CONVEYOR_EVENT_RETENTION_MS` | 7 days. Events in the event log older than this are deleted once every event consumer has processed them (never before). `0` keeps processed events (the row cap still applies) |
| `CONVEYOR_EVENT_MAX_ROWS` | `1000000`. Above this many events, processed ones are deleted oldest first even within the retention window; unprocessed events are never deleted (a warning and the `conveyor_event_log_over_cap` gauge report them). `0`: no cap |
| `CONVEYOR_EVENT_POLL_MS` | `250`. PostgreSQL only: how often the event sequencer looks for new events when nothing nudged it |
| `CONVEYOR_EVENT_BACKLOG_WARN_MS` | 10 minutes. Warn when an event consumer's oldest unprocessed event is older than this (with only workers running, nothing consumes), or when events wait this long for their position. `0`: never |
| `CONVEYOR_STREAM_MAX_CONNECTIONS` / `CONVEYOR_STREAM_MAX_BUFFER_BYTES` / `CONVEYOR_STREAM_HEARTBEAT_MS` | `100` / `1048576` / `15000`. Event streams (`GET /v1/events`) per serve process, the unsent bytes after which a stream's client counts as too slow and is disconnected, and the heartbeat interval |
| `CONVEYOR_STREAM_MAX_PER_TENANT` | `50`. Event streams one tenant may have open at once in a serve process; more get `429` |
| `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` | `60`. Bulk action calls (previews and batches) per tenant per minute, in each process; more get `429` with `Retry-After`. `0`: no limit |
| `CONVEYOR_METRICS_MAX_QUEUES` | `100`. Queues that get their own `queue` label in the folded metrics; later ones are counted as `queue="other"` (see [Metrics and tracing](#metrics-and-tracing)) |
| `CONVEYOR_METRICS_MAX_GROUPS` | `50` (at most 1000). Concurrency groups with a limit that get `conveyor_group_*` series, per tenant, full groups first; `0`: no group metrics |
| `CONVEYOR_BREAKER_MAX_QUEUES` | `1000`. Queues with a circuit breaker each tenant may have (1 to 1000000); one more is refused with 409 (see [Circuit breakers](#circuit-breakers)) |
| `CONVEYOR_MAX_PAYLOAD_BYTES` | `262144` |
| `CONVEYOR_MAX_RESULT_BYTES` | `262144`: the largest result a job may complete with |
| `CONVEYOR_BATCH_MAX_JOBS` | `10000`: the most jobs one call may create in a batch (`createBatch` with its jobs, or one `addToBatch`); at most 100000 |
| `CONVEYOR_BATCH_OPERATION_MAX_JOBS` | `10000`: the most jobs one `cancelBatch` or `retryBatch` may change; a batch with more is refused, unchanged; at most 100000 |
| `CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` | `1000`: a tenant's `maxOpenBatches` quota unless it sets its own; `0`: unlimited |
| `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH` | `100000`: a tenant's `maxJobsPerBatch` quota unless it sets its own; `0`: unlimited |
| `CONVEYOR_INSECURE_DISABLE_AUTH` | `false`. Development only: no API authentication. Refused unless `CONVEYOR_HOST` is a loopback address |
| `CONVEYOR_AUDIT_RETENTION_MS` | `7776000000` (90 days). How long audit log entries are kept; `0` keeps them forever |
| `CONVEYOR_JOB_LOG_RETENTION_MS` | `0`: a job's log lines are kept as long as the job. Otherwise, the lines of a completed, dead or cancelled job are removed this long after it finished; the job stays, and its log reads as pruned (see [docs/job-logs.md](docs/job-logs.md)) |
| `CONVEYOR_JOB_LOG_MAX_LINE_BYTES` / `CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES` / `CONVEYOR_JOB_LOG_MAX_JOB_BYTES` / `CONVEYOR_JOB_LOG_MAX_TENANT_BYTES` | `8192` / `1048576` / `4194304` / `1073741824`. Size caps of job logs: one line, one attempt, one job, one tenant. A line past a cap is dropped and counted. Each cap must be at least the one before it. Handlers write job logs with `ctx.log` (see [docs/job-logs.md](docs/job-logs.md)) |
| `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES` | `1048576`. The most bytes of lines one page of a job's log holds (`GET /v1/jobs/:id/logs`, `conveyor logs`), besides its line limit; at least one line. At least `1024` |
| `CONVEYOR_JOB_LOG_READS_PER_SECOND` / `CONVEYOR_JOB_LOG_APPENDS_PER_SECOND` | `50` / `200`. Requests a second per tenant to one API process: reads of job logs (the page and the summary together), and appends over HTTP (`POST /v1/jobs/:id/logs`). Past them: `429` with `Retry-After`. 1 to 1000000 |
| `CONVEYOR_CURSOR_SECRET` | unset: a key per server process. Key (32+ characters) that list cursors are signed with; set it when several servers share a database |
| `CONVEYOR_ALLOWED_HOSTS` | unset: `localhost`, `127.0.0.1`, `::1` and `CONVEYOR_HOST`. Comma-separated host names the API answers to (the `Host` header); `*` for any |
| `CONVEYOR_WEBHOOK_ALLOW_PRIVATE` | `false`. Development and tests only: deliver webhooks to loopback, private and other internal addresses |
| `CONVEYOR_WEBHOOK_REQUIRE_HTTPS` | `false`. Refuse webhook URLs that aren't `https` |
| `CONVEYOR_HTTP_HEADERS_TIMEOUT_MS` / `CONVEYOR_HTTP_REQUEST_TIMEOUT_MS` | `10000` / `30000`: time to receive a request's headers, and the whole request |
| `CONVEYOR_HTTP_KEEP_ALIVE_TIMEOUT_MS` | `5000` |
| `CONVEYOR_HTTP_MAX_CONNECTIONS` | `1000`: connections beyond this are closed as they arrive |
| `CONVEYOR_DATABASE_URL` | unset: SQLite. A `postgres://` or `postgresql://` URL uses PostgreSQL instead (see [PostgreSQL](#postgresql)); anything else is refused |
| `CONVEYOR_AUTO_MIGRATE` | `true`: every process brings the schema up to date on start. `false`: a process whose database is behind refuses to start; run `conveyor migrate` |
| `CONVEYOR_DATABASE_SCHEMA` | `conveyor`. PostgreSQL only: the schema that holds Conveyor's tables, created on first start. A lowercase identifier (`a-z`, `0-9`, `_`; not starting with a digit or `pg_`). Every table name is qualified with it, so an application's own tables (say, its own `jobs`) never clash, whatever `search_path` is |
| `CONVEYOR_DATABASE_POOL_SIZE` | `10`. PostgreSQL only: the most connections each process opens (1-1000) |
| `CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS` | `10000`. PostgreSQL only: how long to wait for a connection (to open one, or for one to be free in the pool) |
| `CONVEYOR_DATABASE_LISTEN` | `true`. PostgreSQL only: idle workers in other processes are woken at once by LISTEN/NOTIFY when work arrives. `false`: they find it by polling (needed behind a pooler in transaction mode) |
| `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` | `60000`. PostgreSQL only: the server ends a session left idle inside a transaction this long (a backstop for a stalled process); `0` for no limit |
| `CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS` | `30000`. PostgreSQL only: the longest a statement may run (`statement_timeout`); `0` for no limit. Migrations are not limited |

Every numeric setting is a whole number: `1.5`, `1e3` and `-1` are refused at startup, with an
error naming the variable. `CONVEYOR_PORT` is 0-65535 (0 picks a free port) and
`CONVEYOR_RETENTION_MS`, `CONVEYOR_AUDIT_RETENTION_MS`, `CONVEYOR_EVENT_RETENTION_MS`,
`CONVEYOR_EVENT_MAX_ROWS`, `CONVEYOR_EVENT_BACKLOG_WARN_MS`,
`CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS`, `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` and
`CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` may be 0; the others must be at least 1. The settings that drive timers
(`CONVEYOR_LEASE_MS`, `CONVEYOR_HEARTBEAT_MS`, the two intervals and `CONVEYOR_WEBHOOK_TIMEOUT_MS`)
are at most 2147483647 (about 24.8 days), the longest a timer can wait. The same rules apply to
settings passed in code (`new Conveyor({ config })`, `createRuntime(overrides)`).

## PostgreSQL

SQLite is the default and needs nothing installed. For workers on several hosts, or workers in
other processes woken the moment work arrives, use PostgreSQL 14 or newer:

```bash
npm install pg           # an optional peer dependency
export CONVEYOR_DATABASE_URL="postgres://user:password@db.internal:5432/app"
conveyor serve           # and `conveyor worker ...` anywhere; every process migrates on start
```

Both backends pass the same store contract and keep the same guarantees (docs/architecture.md,
"PostgreSQL"). **[docs/postgres.md](docs/postgres.md)** covers setup and every setting,
migrations (`conveyor migrate --status`, `--dry-run`, `CONVEYOR_AUTO_MIGRATE`), moving a SQLite
database over (`conveyor export` / `conveyor import`, and what happens to running jobs),
LISTEN/NOTIFY wake-ups and PgBouncer, the trade-offs (lower throughput per worker; clock sync) and
benchmark numbers.

### Migrations (both backends)

```bash
conveyor migrate             # apply what is pending (processes starting together take turns)
conveyor migrate --status    # what is applied (with checksums and when) and what is pending
conveyor migrate --dry-run   # the SQL migrate would run; changes nothing
```

Applied migrations are recorded with a checksum in `schema_migrations`. A database whose applied
migration was edited since, or that a newer release wrote, is refused at startup with an error
naming it, and nothing is run again. For SQLite users, the new `schema_migrations` table is the
only change to an existing database.

**Upgrading from the last release (schema version 9)** adds tenants (every existing row goes to
the `default` tenant, and existing tokens keep working as its tokens), the event log (verdicts
not yet delivered move into it; existing webhooks are delivered from it), then the worker registry
and job labels (migrations 22-28: new `workers` table and indexes, `jobs.required_labels`, NULL for
every existing job, and two tenant quota columns; nothing changes until a worker registers) and job
deadlines (migration 29: existing jobs and queues get none), concurrency groups (migrations 30-31), job
and schedule tags with their indexes (32-34) webhook tag filters (35) and the archive's tags (36). See
[docs/upgrading.md](docs/upgrading.md) for the procedure, and for which development databases must
be recreated because a migration changed before release, and for rolling migration 29 back.

### Stopping

`serve` and `worker` stop on SIGINT or SIGTERM: they stop taking new work, let the work in progress
finish (requests being handled, running jobs up to `shutdownTimeoutMs`, a scheduler tick,
maintenance tasks, webhook deliveries), then close the database (for PostgreSQL, its pool and its
LISTEN connection), so the process exits with nothing left open. `runtime.stop()` does the same
when Conveyor is embedded.

## Development

```bash
npm run typecheck
npm test
npm run dev -- --help
```

## License

[MIT](LICENSE) © 2026 Vignesh Theyagarajan
