# Conveyor

A self-hosted background job queue and worker service for Node.js, written in
TypeScript and backed by SQLite.

- **Queues and priorities**: higher priority runs first, FIFO within a priority.
- **Delayed jobs** and **retries** with fixed, linear or exponential backoff (with jitter).
- **Dead jobs**: jobs that run out of attempts are kept for inspection and can be retried.
- **Leases and heartbeats**: crashed workers' jobs are picked up again automatically.
- **Recurring jobs**: cron expressions with IANA timezones and an overlap policy.
- **Unique jobs**: `uniqueKey` stops the same job being queued twice.
- **Job dependencies and flows**: a job can wait for other jobs, and a whole graph of jobs can be submitted at once; failures and cancellations propagate by policy.
- **Queue controls**: pause and resume, global concurrency limits, token-bucket rate limits (per process, see below).
- **Webhooks**: job lifecycle events, signed with HMAC-SHA256, with delivery history.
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
| Queue | A named stream of jobs. Created on first use; settings via `PUT /v1/queues/:name` (whole numbers: `concurrency`, `rateLimitMax` and `rateLimitIntervalMs` are 0 or more, `defaultMaxAttempts` 1 or more). A queue's `concurrency` limit holds across all processes sharing the database. Its rate limit (`rateLimitMax` per `rateLimitIntervalMs`) is enforced **per process**: each `serve` and `worker` process has its own token bucket, so N processes can together claim up to N times the configured rate. |
| Job | `{queue, name, payload}` plus options. `name` selects the handler. |
| Lease | Time-limited claim on a job by one worker, extended by heartbeats. |
| Dependency | A job that must finish before another can run. The waiting job is `blocked`. |
| Reaper | Ends leases that expired (crashed or stalled worker). This counts as a failed attempt: the job is retried after its backoff, or goes to dead once it has no attempts left. Safe to run in any number of processes. |
| Schedule | A cron expression that enqueues a job each time it fires. |

Delivery is **at-least-once**. Write idempotent handlers. See [docs/architecture.md](docs/architecture.md).

### Enqueue options

| Option | Default | Description |
| --- | --- | --- |
| `priority` | `0` | -1000..1000, higher first |
| `delayMs` / `runAt` | now | Earliest run time. `delayMs` is at most 100 years; `runAt` must be between 1970-01-01 and 9999-12-31T23:59:59.999Z |
| `maxAttempts` | queue default (3) | Including the first attempt; a positive integer up to 2^53 - 1 |
| `backoff` | exponential 1s → 10m, jitter | `{type: "fixed"|"linear"|"exponential", ...}`; each delay setting is at most 100 years |
| `timeoutMs` | `0` (none) | Per-attempt limit, at most 2147483647 ms (about 24.8 days, the longest a timer can wait). The handler's signal aborts; the failure is recorded, and the retry can start, only once the handler has stopped |
| `uniqueKey` | – | 1-256 characters, no NUL. Return the existing job while one with this key is unfinished (in the same queue; enforced by the database, across processes). A dead or cancelled job can't be retried while a newer job holds its key. A `blocked` job holds its key too |
| `dependsOn` | – | Job ids (or `{jobId, onFailure}`) that must finish first; at most 1000. The job is `blocked` until they have |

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

### Retries and retention

Retrying a failed dependency brings back, blocked, the dependents its failure cancelled. A job
is never retried without a dependency it was created with: if retention has deleted one, the
retry is refused with 409 naming the missing job (and `retry-dead` reports it as skipped).

Retention (`CONVEYOR_RETENTION_MS`) never deletes a finished job while a job that depends on it
is unfinished; once all its dependents have finished, normal retention applies.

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
  per request, so a suspension applies from the next request.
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
| `maxUnfinishedJobs` | jobs blocked, delayed, waiting or active | a job is enqueued (singly, in bulk, in a flow), fired by a schedule, or retried |
| `maxEnqueuePerMinute` | jobs created in the last 60 seconds | a job is enqueued or fired by a schedule |
| `maxSchedules` | schedules | a schedule is created |
| `maxWebhooks` | webhooks | a webhook is created |
| `maxTokens` | tokens not revoked and not expired | a token is created (a rotation replaces one and isn't counted) |

A write that would go past a quota is refused with `429`, nothing of it stored:
`{"error": {"code": "quota_exceeded", "message": "...", "quota": "maxUnfinishedJobs", "limit": 100}}`.
The check is made in the same transaction as the write, after it, so two writes at once can't
both take the last slot. A schedule whose run would go past a job quota skips that run (and logs
it) and fires again at its next slot. `GET /v1/usage` returns the caller's tenant's quotas and its
counts against them (`unfinishedJobs`, `schedules`, `webhooks`, `tokens`, `enqueuesLastMinute`),
and `GET /v1/tenants/:id/usage` the same for any tenant, for system tokens.

**Audit log.** Token create, rotate and revoke; tenant create, suspend, resume, quota and job log cap changes;
webhook create, secret rotation and delete; schedule create, update and delete; queue pause,
resume and settings changes are recorded with who made them (the token's id, never its secret,
or `cli`), the tenant, the action, the target's id, the time and the request's `x-request-id`. Each
entry is written in the same transaction as its change, so a change that fails or doesn't happen
leaves none. No secrets, signatures or payloads are logged. `GET /v1/audit` lists the log newest
first with the same opaque cursors: a tenant's admin token sees its own tenant's, a system token
every tenant's (or one's, with `?tenant=`). Entries are kept for `CONVEYOR_AUDIT_RETENTION_MS`
(90 days by default; `0` keeps them).
`/metrics` is per tenant: a token reads its own tenant's job, flow and webhook metrics (the log-wide gauges and process counters only the server's own tenant, `default`, sees). Event streams, webhooks and event consumers are per tenant too: they receive their tenant's events only, and the positions of a tenant's events have gaps where other tenants' events are.

**Cursors** (`nextCursor` of `GET /v1/jobs`, `/v1/jobs/:id/dependencies` and
`/v1/jobs/:id/dependents`) are opaque and signed. They are bound to the tenant, the list and its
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
| GET | `/v1/jobs?queue=&state=&name=&cursor=&limit=` | jobs:read |
| GET | `/v1/jobs/:id` | jobs:read |
| GET | `/v1/jobs/:id/events` | jobs:read |
| GET | `/v1/jobs/:id/dependencies` · `/dependents?cursor=&limit=` | jobs:read |
| GET | `/v1/jobs/:id/logs?attempt=&minLevel=&cursor=&limit=` (see [Job logs](#job-logs)) | jobs:read |
| GET | `/v1/jobs/:id/logs/summary` | jobs:read |
| POST | `/v1/flows` | jobs:write |
| GET | `/v1/flows/:id` | jobs:read |
| POST | `/v1/flows/:id/cancel` | jobs:write |
| POST | `/v1/jobs/:id/cancel` | jobs:write |
| POST | `/v1/jobs/:id/retry` | jobs:write |
| GET | `/v1/queues` | jobs:read |
| GET | `/v1/queues/:name` | jobs:read |
| PUT | `/v1/queues/:name` | admin |
| POST | `/v1/queues/:name/pause` · `/resume` | admin |
| POST | `/v1/queues/:name/retry-dead` | jobs:write |
| POST | `/v1/leases` | workers |
| POST | `/v1/jobs/:id/heartbeat` · `/progress` · `/complete` · `/fail` · `/release` | workers |
| POST | `/v1/jobs/:id/logs` (a worker's log lines, with its lease; see [Job logs](#job-logs)) | workers |
| GET/POST | `/v1/schedules` | jobs:read / admin |
| GET/PATCH/DELETE | `/v1/schedules/:id` | jobs:read / admin |
| POST | `/v1/schedules/:id/trigger` | jobs:write |
| GET/POST | `/v1/webhooks` | admin |
| POST | `/v1/webhooks/:id/rotate-secret` | admin |
| DELETE | `/v1/webhooks/:id` | admin |
| GET | `/v1/webhooks/:id/deliveries` | admin |
| POST | `/v1/webhooks/:id/deliveries/:deliveryId/redeliver` | admin |
| GET | `/v1/events` (Server-Sent Events, see [Event stream](#event-stream)) | jobs:read |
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

Limits: a claim (`POST /v1/leases`) names 1 to 100 valid queue names; a result is at most
`CONVEYOR_MAX_RESULT_BYTES` of JSON (400 otherwise: the job stays leased, so the worker can fail
it); error text is cut to 8 KiB (marked `[truncated]`); a schedule's payload is held to
`CONVEYOR_MAX_PAYLOAD_BYTES` like a job's; JSON nested too deeply to store is a 400. Two requests
creating a schedule with the same name at once get one 201 and one 409.

`examples/http-worker.mjs` is a complete worker that uses only the HTTP protocol.

### Webhook signatures

Webhooks can subscribe to `job.enqueued`, `job.completed`, `job.failed`,
`job.retrying`, `job.dead`, `job.cancelled`, `flow.completed` and `flow.failed`, or `*` for
all of them.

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
`schedule.fired`, `flow.*`; not `job.progress`), and `data` the event as stored (JSON: `id`,
`position`, `type`, `at`, `jobId`, `queue`, `flowId`, `traceparent`, `data`). Authenticate with the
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
- **Filters.** `types`: a comma list of event types, prefixes ending in `*` (`job.*`) or `*`;
  `queue`: a comma list of queues (a flow verdict matches if one of the flow's jobs is in one). They
  mean what a webhook's event types and queues mean.
- **Heartbeats.** A comment line every `CONVEYOR_STREAM_HEARTBEAT_MS` (15 s). It also carries the
  position the stream has looked at as its `id`, so a client whose filters matched nothing for a
  while doesn't rescan those events when it reconnects.
- **Limits.** At most `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) streams per `serve` process; more get
  503. A stream whose client doesn't read (more than `CONVEYOR_STREAM_MAX_BUFFER_BYTES`, 1 MiB,
  waiting to be sent) is closed; the client reconnects with its `Last-Event-Id`.

### Webhook delivery

Every change records its events in the database, whichever process makes it (`serve`,
`conveyor worker`, the CLI), and `serve` delivers them: run at least one `serve` for webhooks to
be sent. A webhook receives the events that happen after it was created. Delivery is at least
once: a `serve` that dies after sending but before recording the answer is followed by a second
send of the same delivery. Every delivery of an event (retries, a takeover, a redelivery) has the
same event id, in the `conveyor-event-id` header and as `id` in the body, so a receiver can drop
repeats. The body also has the event's `position` in the event log (it increases with every
event), its `event` type and `createdAt`.

A failed attempt (not 2xx, a network error, or no answer within `CONVEYOR_WEBHOOK_TIMEOUT_MS`) is
retried after `CONVEYOR_WEBHOOK_RETRY_BASE_MS` (2 s), then twice as long each time, with jitter,
up to `CONVEYOR_WEBHOOK_RETRY_MAX_MS` (5 min), for up to `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` (5)
attempts; then the delivery is `failed` (dead). `POST /v1/webhooks/:id/deliveries/:deliveryId/redeliver`
sends one again as a fresh delivery (a new delivery id and its own attempts, the same event id and
body). A webhook receives one job's events in order: a job's later event waits until the earlier
one was delivered or failed. Several `serve` processes can run: each event is delivered by one.
Conveyor doesn't check webhook URLs against private or internal addresses (SSRF); only admins can
create webhooks.

## Metrics and tracing

(Operating them: [docs/operations.md](docs/operations.md#metrics).)

`GET /metrics` (Prometheus text format) shows the same job metrics in every `serve`, whichever
process made the change (`serve`, `conveyor worker`, the CLI): they are folded from the event log
into the database, each event counted once, and every serve renders them from there. Don't `sum()`
them across serve instances (that counts everything once per serve); pick one, or use `max()`.
Each scrape first folds what is new, so they are up to date when scraped.

| Metric | Type | What |
| --- | --- | --- |
| `conveyor_jobs_enqueued_total`, `_completed_total`, `_failed_total`, `_dead_total`, `_reaped_total`, `_cancelled_by_dependency_total` | counter | by `queue` (failed counts attempts; a retry counts as enqueued again) |
| `conveyor_flows_finished_total` | counter | by `event` (`flow.completed`, `flow.failed`) |
| `conveyor_job_wait_seconds` | histogram | from when a job was due (its enqueue, or the run time it was given) to its start, by `queue` |
| `conveyor_job_duration_seconds` | histogram | from a job's start to its completion, by `queue` |
| `conveyor_job_blocked_seconds` | histogram | time blocked on dependencies before release, by `queue` |
| `conveyor_webhook_delivery_seconds` | histogram | from an event to its successful webhook delivery, by the event's `queue` (none for flow verdicts) |

The histograms have fixed buckets (`_bucket{le=...}`, `_sum`, `_count`), so they aggregate and
`histogram_quantile()` works on them: 5 ms to an hour for wait and duration, 0.1 s to a day for
blocked time, 50 ms to 30 minutes for webhook latency. They live in the database (table
`metric_samples`), so they survive restarts; a new installation starts them from the first event
kept in the event log.
At most `CONVEYOR_METRICS_MAX_QUEUES` (100) queues get their own `queue` label; the metrics of
queues seen after that are counted under `queue="other"`.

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
`conveyor_webhook_deliveries{status}`, `conveyor_event_log_*` and
`conveyor_event_consumer_backlog*`. A few describe the serve process itself:
`conveyor_webhook_attempts_total{outcome}` (attempts it made), `conveyor_event_streams`,
`conveyor_event_stream_bytes_total` and `conveyor_event_streams_closed_slow_total`.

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
conveyor migrate | serve | worker
conveyor enqueue <queue> <name> [--payload json] [--delay ms] [--priority n] [--unique key]
                 [--depends-on id,id] [--on-failure fail|ignore|continue] [--traceparent value]
conveyor flow-submit <file.json | -> | flow <id> | flow-cancel <id>
conveyor jobs [--queue q] [--state s] | job <id> | cancel <id> | retry <id>
conveyor logs <id> [--attempt n] [--min-level level] [--limit n] [--json] | logs <id> --follow [...]
conveyor logs-summary <id> [--json]
conveyor queues | pause <q> | resume <q> | queue-set <q> [...] | dlq <q> [--retry]
conveyor schedules | schedule-add <name> --queue q --job j --cron "expr" [--tz zone] | schedule-rm <id>
conveyor token-create <name> --scopes a,b [--expires-in 30d] | tokens | token-revoke <id>
conveyor token-rotate <id> [--grace 1h] [--expires-in 30d]
conveyor tenants [list] | tenants create <id> [--name n] [quota options] | tenants suspend <id> | tenants resume <id>
conveyor tenants quota <id> [--max-jobs n] [--max-schedules n] [--max-webhooks n] [--max-tokens n]
                 [--max-enqueue-rate n]     (a number, or unlimited) | tenants usage <id>
conveyor tenants log-caps <id> [--line-bytes n] [--attempt-bytes n] [--job-bytes n] [--tenant-bytes n]
                 (a number of bytes, or default: the server's setting)
conveyor audit [--tenant id] [--limit n] [--action name]
conveyor tokens create <name> --scopes a,b [--tenant id] | tokens create <name> --system
conveyor tokens [list] [--tenant id | --system] | tokens revoke <id> [--tenant id | --system]
```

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
| `CONVEYOR_REAPER_INTERVAL_MS` | `5000` |
| `CONVEYOR_SCHEDULER_INTERVAL_MS` | `1000` |
| `CONVEYOR_WEBHOOK_TIMEOUT_MS` | `5000` |
| `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` | `5`. Attempts per webhook delivery; then it is `failed` (see [Webhook delivery](#webhook-delivery)) |
| `CONVEYOR_WEBHOOK_RETRY_BASE_MS` / `CONVEYOR_WEBHOOK_RETRY_MAX_MS` | `2000` / `300000`. A failed webhook attempt is retried after the base delay, doubling each time (with jitter), up to the maximum |
| `CONVEYOR_RETENTION_MS` | 7 days. Completed and cancelled jobs older than this are deleted, unless a job that depends on them is unfinished; dead jobs are kept. `0` keeps everything |
| `CONVEYOR_EVENT_RETENTION_MS` | 7 days. Events in the event log older than this are deleted once every event consumer has processed them (never before). `0` keeps processed events (the row cap still applies) |
| `CONVEYOR_EVENT_MAX_ROWS` | `1000000`. Above this many events, processed ones are deleted oldest first even within the retention window; unprocessed events are never deleted (a warning and the `conveyor_event_log_over_cap` gauge report them). `0`: no cap |
| `CONVEYOR_EVENT_POLL_MS` | `250`. PostgreSQL only: how often the event sequencer looks for new events when nothing nudged it |
| `CONVEYOR_EVENT_BACKLOG_WARN_MS` | 10 minutes. Warn when an event consumer's oldest unprocessed event is older than this (with only workers running, nothing consumes), or when events wait this long for their position. `0`: never |
| `CONVEYOR_STREAM_MAX_CONNECTIONS` / `CONVEYOR_STREAM_MAX_BUFFER_BYTES` / `CONVEYOR_STREAM_HEARTBEAT_MS` | `100` / `1048576` / `15000`. Event streams (`GET /v1/events`) per serve process, the unsent bytes after which a stream's client counts as too slow and is disconnected, and the heartbeat interval |
| `CONVEYOR_METRICS_MAX_QUEUES` | `100`. Queues that get their own `queue` label in the folded metrics; later ones are counted as `queue="other"` (see [Metrics and tracing](#metrics-and-tracing)) |
| `CONVEYOR_MAX_PAYLOAD_BYTES` | `262144` |
| `CONVEYOR_MAX_RESULT_BYTES` | `262144`: the largest result a job may complete with |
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
`CONVEYOR_RETENTION_MS`, `CONVEYOR_EVENT_RETENTION_MS`, `CONVEYOR_EVENT_MAX_ROWS` and
`CONVEYOR_EVENT_BACKLOG_WARN_MS` may be 0; the others must be at least 1. The settings that drive timers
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
LISTEN/NOTIFY wake-ups and PgBouncer, the trade-offs (lower throughput per worker; per-process rate
limits; clock sync) and benchmark numbers.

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
the `default` tenant, and existing tokens keep working as its tokens) and the event log (verdicts
not yet delivered move into it; existing webhooks are delivered from it). See
[docs/upgrading.md](docs/upgrading.md) for the procedure, and for which development databases must
be recreated because migration 11 changed before release.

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
