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
by the transition that decides it, and `serve` delivers it from there. So flow webhooks are
sent whichever process ran the jobs, unlike job webhooks (KB-23). Retrying jobs after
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
and `conveyor_flows_finished_total{event}` counts flow verdicts. (Like the other event metrics,
the last three count what happens in the process serving `/metrics`.)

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

**Audit log.** Token create, rotate and revoke; tenant create, suspend, resume and quota changes;
webhook create, secret rotation and delete; schedule create, update and delete; queue pause,
resume and settings changes are recorded with who made them (the token's id, never its secret,
or `cli`), the tenant, the action, the target's id, the time and the request's `x-request-id`. Each
entry is written in the same transaction as its change, so a change that fails or doesn't happen
leaves none. No secrets, signatures or payloads are logged. `GET /v1/audit` lists the log newest
first with the same opaque cursors: a tenant's admin token sees its own tenant's, a system token
every tenant's (or one's, with `?tenant=`). Entries are kept for `CONVEYOR_AUDIT_RETENTION_MS`
(90 days by default; `0` keeps them).
`/metrics` covers the server's own tenant (`default`), and only that tenant's tokens may read it.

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
| GET/POST | `/v1/schedules` | jobs:read / admin |
| GET/PATCH/DELETE | `/v1/schedules/:id` | jobs:read / admin |
| POST | `/v1/schedules/:id/trigger` | jobs:write |
| GET/POST | `/v1/webhooks` | admin |
| POST | `/v1/webhooks/:id/rotate-secret` | admin |
| DELETE | `/v1/webhooks/:id` | admin |
| GET | `/v1/webhooks/:id/deliveries` | admin |
| GET/POST | `/v1/tokens` | admin |
| POST | `/v1/tokens/:id/rotate` | admin |
| DELETE | `/v1/tokens/:id` | admin |
| GET/POST | `/v1/tenants` (`{"id", "name"}`) | system token |
| GET/PATCH | `/v1/tenants/:id` (`{"status": "suspended" \| "active", "quotas": {...}}`) | system token |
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

## CLI

```
conveyor migrate | serve | worker
conveyor enqueue <queue> <name> [--payload json] [--delay ms] [--priority n] [--unique key]
                 [--depends-on id,id] [--on-failure fail|ignore|continue]
conveyor flow-submit <file.json | -> | flow <id> | flow-cancel <id>
conveyor jobs [--queue q] [--state s] | job <id> | cancel <id> | retry <id>
conveyor queues | pause <q> | resume <q> | queue-set <q> [...] | dlq <q> [--retry]
conveyor schedules | schedule-add <name> --queue q --job j --cron "expr" [--tz zone] | schedule-rm <id>
conveyor token-create <name> --scopes a,b [--expires-in 30d] | tokens | token-revoke <id>
conveyor token-rotate <id> [--grace 1h] [--expires-in 30d]
conveyor tenants [list] | tenants create <id> [--name n] [quota options] | tenants suspend <id> | tenants resume <id>
conveyor tenants quota <id> [--max-jobs n] [--max-schedules n] [--max-webhooks n] [--max-tokens n]
                 [--max-enqueue-rate n]     (a number, or unlimited) | tenants usage <id>
conveyor audit [--tenant id] [--limit n] [--action name]
conveyor tokens create <name> --scopes a,b [--tenant id] | tokens create <name> --system
conveyor tokens [list] [--tenant id | --system] | tokens revoke <id> [--tenant id | --system]
```

`--tenant <id>` picks the tenant of any command that reads or changes a tenant's jobs, queues,
schedules or tokens (default: `default`, so existing scripts keep working). A tenant that doesn't
exist or is suspended is refused. `serve`, `migrate`, `export`, `import` and `tenants` don't take it.

Run `conveyor --help` for details.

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
| `CONVEYOR_WEBHOOK_MAX_ATTEMPTS` | `5` |
| `CONVEYOR_RETENTION_MS` | 7 days. Completed and cancelled jobs older than this are deleted, unless a job that depends on them is unfinished; dead jobs are kept. `0` keeps everything |
| `CONVEYOR_MAX_PAYLOAD_BYTES` | `262144` |
| `CONVEYOR_MAX_RESULT_BYTES` | `262144`: the largest result a job may complete with |
| `CONVEYOR_INSECURE_DISABLE_AUTH` | `false`. Development only: no API authentication. Refused unless `CONVEYOR_HOST` is a loopback address |
| `CONVEYOR_AUDIT_RETENTION_MS` | `7776000000` (90 days). How long audit log entries are kept; `0` keeps them forever |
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
`CONVEYOR_RETENTION_MS` may be 0; the others must be at least 1. The settings that drive timers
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
LISTEN/NOTIFY wake-ups and PgBouncer, the trade-offs (lower throughput per worker; per-process webhooks, metrics and rate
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
the `default` tenant, and existing tokens keep working as its tokens). See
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
