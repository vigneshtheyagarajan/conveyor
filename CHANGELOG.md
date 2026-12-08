# Changelog

## Unreleased

New: job tags (schema versions 13 and 14, on both backends; design in docs/tags.md).
`EnqueueRequest.tags` (`enqueue`, `enqueueBulk`, flow jobs) takes up to 10 (`MAX_TAGS`) distinct
tags of 1-64 characters (`MAX_TAG_LENGTH`), ASCII letters, digits and `_ . : -`, starting with a
letter or digit (`TAG_PATTERN`). Tags are case-sensitive. A repeated tag is kept once, and
anything else invalid is a `ValidationError` that stores nothing. `Job.tags` is always an array
(`[]` for none, and for every job from before). It is stored in `jobs.tags` (migration 13, a JSON
array) on SQLite and PostgreSQL, returned on every read, and carried by export and import; events'
copies of the job carry it when it isn't empty (see below). The stores refuse tags that break the rules on every insert path.
`listJobs` filters by tags (`tags`, and `tagMatch`: `"all"`, the default, or `"any"`; at most
`MAX_FILTER_TAGS` = 5 distinct tags) and by creation time (`createdFrom` inclusive,
`createdBefore` exclusive), combined with the other filters. Bad input is a `ValidationError`.
The filter runs in the database through ten partial indexes on `jobs`, one per tag slot
(migration 14, which blocks writes to `jobs` on PostgreSQL while it builds them). A page reads
at most a page's worth of each index when the rows it reads match; a filter whose other
conditions (a second tag in "all" mode, a state) are rare among a tag's jobs reads further (see
docs/tags.md, "Abuse and limits"). Cursor paging never repeats or skips a job, whatever changes
between pages. Breaking for code that builds `Job` objects or implements `Store`: `Job` has a new
required field, and `listJobs` must take the new filters.

New: bulk actions (schema version 16; docs/tags.md, "Bulk actions"). Cancel, retry or delete every
job that matches a job listing's filters. `Conveyor.previewBulk`/`bulk`, `POST /v1/bulk/preview`
(jobs:read) and `/v1/bulk/{cancel,retry}` (jobs:write) and `/v1/bulk/delete` (admin), `conveyor bulk
preview|cancel|retry|delete`.
- Preview counts up to 10,000 ("more than" beyond) and shows a sample.
- Execute works in batches of at most 500 jobs (default 100), dependents included. It returns the
  counts (changed, dependents, skipped by reason) and `more` with a cursor (signed on the API,
  bound to the action and the filter).
- Each job is decided when it is applied: one changed since it was matched is skipped.
- Cancel and retry do what the single ones do, with the same events. Retry refusals are skipped;
  the job quota stops a batch.
- Delete removes finished jobs only, never one an unfinished job depends on, nor (under a rate
  quota) one made within the quota's window.
- A filter with no condition needs `all: true`.
- One audit entry per call (`jobs.bulk_*`) with the filter and counts in `audit_log.details`
  (migration 16; `details` in `GET /v1/audit` and `conveyor audit`).

New store methods: `previewBulk`, `bulkCandidates`, `applyBulk` (breaking for `Store`
implementations; `AuditEntry` has `details`).

Limits on tags and bulk actions (docs/tags.md, "Abuse and limits": what a caller can make
Conveyor do, what bounds each, what still doesn't).
- New setting `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` (`bulkMaxCallsPerMinute`, default 60, `0` no
  limit). It caps bulk previews and batches per tenant, per `Conveyor` (in `serve`, per tenant and
  process). Over it: `LimitExceededError`, HTTP 429 `limit_exceeded` with `limit`, `max`,
  `retryAfterMs` and a `Retry-After` header. Refused input doesn't count, and neither does a
  call of a suspended tenant, which is told it is suspended (the tenant is checked first).
- New setting `CONVEYOR_STREAM_MAX_PER_TENANT` (`streamMaxPerTenant`, default 50): the event
  streams one tenant may hold open in a `serve` process. Over it: 429 `limit_exceeded`.
- A job's tags can be changed at most 100 times (`MAX_TAG_CHANGES_PER_JOB`), since each change
  keeps a history row. Past that: `LimitExceededError`, nothing written.
- The API answers a statement stopped by PostgreSQL's `statement_timeout` with 503
  `query_timeout` and what to do, instead of a 500.
- New error class `LimitExceededError` (code `limit_exceeded`, HTTP 429).
- A suspended tenant's open event streams end (live or catching up). Before, a stream opened
  before the suspension kept sending. A stream whose setup fails now gets its error answer, not
  an empty 200.
- The same tags are accepted on every path (`hostile-tags.test.ts` feeds hostile input to 25).
  - `conveyor ... --tags` no longer trims or drops empty pieces, so it splits as `?tags=` does
    (`commaTags`): `--tags "a, b"` is now refused, as `?tags=a,%20b` always was.
  - `conveyor import` checks the tags of jobs and schedules and webhooks' tag filters as the
    stores do, and refuses a file that breaks the rules (an edited file, or a database written
    outside Conveyor), importing nothing.
- Job list and bulk filters refuse a state, queue or job name no job can have (400, exit code 1),
  on every path. Before, invalid queue and job names gave an empty list, and so did an unknown
  state in the library. The CLI's time flags use the API's check and message.

Tags for watchers (schema version 17; docs/tags.md, "Events, webhooks and the event stream" and
"Metrics of bulk actions").
- Every job event's copy of the job (`data.job`, in the event log, `GET /v1/events` and its
  replay) and every webhook body that carries a job (`data`, and a flow verdict's `jobs`) ends with
  the job's `tags` when it has any. `schedule.fired` carries its job's tags the same way.
- A job without tags produces exactly the events and bodies it did before, byte for byte. There is
  no `tags: []`; a development build of this release recorded one, and those events stay as
  written.
- Webhooks take a tag filter: `tags` (at most 5) and `tagMatch` (`all`, the default, or `any`) in
  `POST /v1/webhooks` and `WebhookDispatcher.create`, shown by `GET /v1/webhooks`. It is stored in
  `webhooks.tags` and `webhooks.tag_match` (migration 17); existing webhooks get none.
- `GET /v1/events` takes `tags` (a comma list) and `tagMatch`.
- Both filters use the job list's rules, through the same function as the other filters. They
  match the tags each event recorded, not the job's current ones, so replay and live streams, and
  late webhook fan-out, agree. A flow verdict matches through its flow's jobs, and queue events
  never match a tag filter. Bad input is a 400.
- Bulk action metrics: `conveyor_bulk_calls_total{action,outcome}` (batches; previews aren't counted),
  `conveyor_bulk_jobs_changed_total{action}`, `conveyor_bulk_dependents_changed_total{action}`,
  `conveyor_bulk_jobs_skipped_total{action,reason}` and `conveyor_bulk_apply_seconds{action}`.
  They are written in the batch's own transaction, so each batch is counted once; a failed call is
  counted as `failed`. Labels come from fixed lists only (never tags), at most 33 counter series
  and 3 histograms per tenant.
- Breaking for code that builds `Webhook` objects or implements `Store`: `Webhook.tags` and
  `Webhook.tagMatch` are required, and stores must store them. Receivers that refuse unknown
  fields must accept `tags`.

Bulk actions on PostgreSQL, race-safe (docs/tags.md, "Locks on PostgreSQL" and "Races on a real
PostgreSQL server").
- A batch now takes every lock it may need up front, in one order: the tenant's row (a retry under
  a job quota), then every job row it may touch in id order (candidates, the dependents a cancel
  reaches or a retry brings back, a retry's dependencies), then unique keys, then flows. Two
  batches over overlapping jobs used to deadlock on a real server (PostgreSQL aborted one side
  after 1 s and the call ran again); they no longer do.
- Fewer statements a job, with no change in behaviour: the swept rows are used as read, only a
  retry runs under a savepoint, a history row goes in with its events (single cancels and retries
  too), and a delete is one statement. A cancel went from 7 statements a job to 3. In the
  measurements, workers waited half as long or less for a batch's locks.
- New race tests, run against a PostgreSQL server: `bulk-races.test.ts` and
  `bulk-lock-order.test.ts`. New contract tests on every backend: a job the batch changed earlier
  is skipped, and a candidate in a state the action doesn't apply to is never acted on.

Job tags, continued (schema version 15). Schedules have `tags` (`Scheduler.create`/`update`,
`POST`/`PATCH /v1/schedules`, `conveyor schedule-add --tags`), given to every job they enqueue;
`schedules.tags` is migration 15. An existing job's tags can be changed:
`TenantStore.addJobTags`/`removeJobTags` (every backend) and `Conveyor.addTags`/`removeTags`.
- The tags given follow the enqueue rules, and a job keeps at most 10.
- Adding a tag the job has and removing one it hasn't are safe no-ops, which record nothing.
- Any state is allowed. Only `tags` is written (not `updatedAt`), atomically, and a tag filter
  sees the change at once.
- Recorded with a history row, a new `job.tags_changed` event (log, bus and event stream; not
  webhooks) and an audit entry (`job.tag` / `job.untag`).

The HTTP API and the CLI take tags on enqueue (`tags` in `POST /v1/jobs`, `/bulk`, `/v1/flows`;
`conveyor enqueue --tags`) and show them (`tags` in the job view; a TAGS column in `conveyor
jobs`). `GET /v1/jobs` and `conveyor jobs` filter by `tags`, `tagMatch`, `createdFrom` and
`createdBefore`. The signed list cursor covers the new filters (the tags as a set); cursors of
lists without them are unchanged. `conveyor jobs --cursor` pages. Breaking for code that builds
`Schedule` objects or implements `Store`: `Schedule.tags` is required, and `TenantStore` has the
two new methods.

Tenants (schema version 11, both backends): every job, dependency edge, queue setting, schedule,
webhook, flow verdict and API token belongs to a tenant; existing rows are the `default` tenant's.
The HTTP API and the CLI work per tenant (see below); a deployment that never creates a second
tenant sees no change (see docs/upgrading.md). `Store` is split: the
store is a `SystemStore` (migrations, sweeps across tenants, token lookup by hash, `forTenant(id)`),
and every other call goes through a `TenantStore` from `store.forTenant(id)`, whose statements all
bind the tenant (breaking for `Store` implementations and for code calling the store directly:
`store.getJob(id)` is now `store.forTenant(DEFAULT_TENANT).getJob(id)`). `Conveyor` takes an
optional `tenant` and has `system`, `store` (its tenant's view) and `forTenant()`. Jobs, schedules,
webhooks, tokens and flow verdicts carry `tenantId`; `QueueWatchHandlers.onWake` gets the tenant
too. New exports: `TenantId`, `tenantId()`,
`DEFAULT_TENANT`, `SystemStore`, `TenantStore`. Upgrading: stop every process, migrate, start
(processes of the previous release can't write to a migrated PostgreSQL schema, and their
advisory-lock keys differ). The migration rebuilds indexes on `jobs` and, on SQLite, writes every
row of the tables that get the column (not `job_events`): expect it to take a while on large
databases. Exports of version 10 must be migrated and exported again.

Tenants, continued (still schema version 11, which is unreleased: a database migrated with an
earlier build of it is refused by checksum; recreate it or restore it from before). A tenant is a
row in the new `tenants` table (`active` or `suspended`; `SystemStore.insertTenant`, `getTenant`,
`listTenants`, `setTenantStatus`). A tenant's store view refuses every call
(`TenantUnavailableError`, code `tenant_unavailable`) when the tenant doesn't exist or is
suspended, checked at most every `tenantCheckMs` (new store option, default 2000 ms) and at once
after a status change through the same store; `Conveyor.forTenant()` is now `async` and checks up
front. Sweeps skip suspended tenants. PostgreSQL refuses an empty `tenant_id` (check constraints).
Promotion and retention take a fair share per tenant per run, with new tenant-first indexes. The
layers above the store are per tenant: a `Worker` belongs to its broker's tenant (`tenantId`, in its
status and logs) and only claims and wakes for it; `RateLimiter.acquire/release/retryAfterMs` take
the tenant (breaking for custom limiters), and buckets are per tenant and queue; every event carries
its tenant (`queue.paused`/`queue.resumed` and `schedule.fired` gain a `tenantId` argument; new
`eventTenant()` and `events.forTenant(id)`); metrics count only their Conveyor's tenant; webhooks
only see their own tenant's events. New: `scripts/sql-audit.ts` (`npm run audit:sql`) and its report
`docs/sql-audit.md`, checked by the tests.

Tenants in the HTTP API and the CLI (breaking for API clients that page through lists, see
cursors). Every API token belongs to one tenant, and a request works in its token's tenant only:
no header or parameter can change it. Another tenant's job, schedule, webhook, flow or token id gets
exactly the response of an id that doesn't exist. A suspended tenant's tokens get `403`
(`tenant_unavailable`, now mapped in the server's error table) on every route, and a token whose
tenant no longer exists gets `401`; the token and its tenant's status are read in one lookup
(`SystemStore.findCredential`). New system tokens (table `system_tokens`, added to the unreleased
migration 11), created only from the CLI (`conveyor tokens create <name> --system`): they manage
tenants (`GET/POST /v1/tenants`, `GET/PATCH /v1/tenants/:id` to suspend or resume) and mint
tenant tokens (`POST /v1/tenants/:id/tokens`), and get `403` everywhere else; tenant tokens get
`403` on those routes. Cursors (`nextCursor` of `GET /v1/jobs`, `/dependencies` and `/dependents`)
are now opaque and signed, bound to the tenant, the list and its filters. Another tenant's cursor,
changed filters, an edited cursor or a raw job id get `400`, so clients must pass `nextCursor`
back unchanged. New setting `CONVEYOR_CURSOR_SECRET`: without it, a cursor only works on the server
process that issued it. `/metrics` is only served to tokens of the server's tenant (`default`).
CLI: `--tenant <id>` for every command that works on a tenant's rows (default `default`; refused by
`serve`, `migrate`, `export`, `import` and `tenants`), `conveyor tenants create|list|suspend|resume`,
and `conveyor tokens create|list|revoke [--tenant <id>] [--system]`; the existing commands and
their output are unchanged. `Authenticator.authenticate` returns a `Principal` (tenant or system)
instead of the token. `WebhookDispatcher.forTenant()` is new. Exports include `system_tokens`.

Quotas, usage and an audit log (still in the unreleased migration 11: a database migrated with an
earlier build of it is refused by checksum). Tenants have quotas: max unfinished jobs, schedules,
webhooks, API tokens, and jobs created per minute. They are set by system tokens (`PATCH
/v1/tenants/:id` with `quotas`) or `conveyor tenants quota`; unset means unlimited, for `default`
too. A write past a quota gets `429` `quota_exceeded`, with `quota` and `limit` in the body. It is
checked in the write's own transaction, so concurrent writes can't both take the last slot.
Scheduled and retried jobs count; a schedule at its tenant's job quota skips that run. New
`GET /v1/usage`, `GET /v1/tenants/:id/usage` and `conveyor tenants usage <id>`. New audit log
(`audit_log`, append-only): token, tenant, webhook, schedule and queue changes, with the token's
id, tenant, action, target, time and request id, written in the change's transaction. No secrets
or bodies are stored. Read it with `GET /v1/audit` (a tenant's admin token: its own; a system
token: any, `?tenant=`). Entries are kept for `CONVEYOR_AUDIT_RETENTION_MS` (default 90 days).
Store methods that make audited changes take an optional audit entry, and `Conveyor.pause/resume/
updateQueue`, `Scheduler.create/update/remove`, the webhook methods and `createToken/rotateToken`
take an optional actor; changes made without one are recorded as `library`. `TenantStore` gains
`usage()` and `listAudit()`; `SystemStore` gains `updateTenant()`, `tenantUsage()`, `listAudit()`
and `deleteAuditBefore()`. `Tenant` has `quotas`. `FireOutcome` has `"quota"`.

Upgrade path, export/import and security documentation. `conveyor export`/`import` carry
tenants (status and quotas), system tokens, API tokens with their tenant and the audit log. The
import sets the job history's and the audit log's identity sequences past the highest imported id,
and refuses (importing nothing) a file with a row whose tenant isn't among the file's tenants. New
`conveyor audit [--tenant <id>] [--limit n] [--action <name>]` prints a tenant's audit log (the
default tenant's without `--tenant`; a suspended tenant's too), with no secrets;
`SystemStore.listAudit` takes an `action` filter. New docs: `docs/security.md` (threat model,
how a request's tenant is decided, tokens, webhooks and SSRF, input limits, cursors, quotas, the
audit log, known limits, production settings, a deployment checklist) and `docs/upgrading.md`
(upgrading from schema version 9: what changes, the procedure). Development databases migrated by
a build with an earlier draft of migration 11 must be recreated; upgrading.md lists the release's
checksums to check them against.

Database guards (still in the unreleased migration 11). A trigger on both backends refuses a
dependency edge whose jobs belong to another tenant than the edge. The audit log refuses updates,
and deletes of entries at or after a retention cutoff (new one-row table `audit_retention`). The
retention sweep moves the cutoff forward, never back, in the transaction that deletes the older
entries.

Security (breaking): authentication is always on. With no token, every endpoint except `/health`
is refused (401); it used to be open until the first token existed, and open again after the last
one was revoked (was KB-2), or for up to 2 s after the first was created through the API (was
KB-24). Create the first token with `conveyor token-create`. `/metrics` needs a token too, with
the new `metrics` scope (or `admin`). `CONVEYOR_INSECURE_DISABLE_AUTH=true` turns authentication
off for local development, and is refused unless the server listens on a loopback address.
`tokensExist()` is removed and `Authenticator` takes `{ disabled }` instead of a callback.

Security (breaking): the HTTP server refuses a `Host` that isn't its own (421; see
`CONVEYOR_ALLOWED_HOSTS`, default `localhost`, `127.0.0.1`, `::1` and `CONVEYOR_HOST`; `/health`
is exempt), a browser request from another origin (403), a `POST`/`PUT`/`PATCH` whose
`Content-Type` isn't JSON even with an empty body (415), and request targets that aren't plain
paths, such as `//x/v1/tokens` (400). `x-request-id` is echoed only if it is at most 128 simple
characters. New settings: `CONVEYOR_HTTP_HEADERS_TIMEOUT_MS`, `CONVEYOR_HTTP_REQUEST_TIMEOUT_MS`,
`CONVEYOR_HTTP_KEEP_ALIVE_TIMEOUT_MS`, `CONVEYOR_HTTP_MAX_CONNECTIONS`.

Security (breaking): webhook URLs may not point at loopback, private, link-local, metadata, CGNAT,
unique-local, multicast or unspecified addresses (any notation), nor contain credentials. Checked
at registration and at every delivery on the address connected to (DNS rebinding fails). Redirects
are no longer followed (a 3xx is a failed attempt) and response bodies are no longer read.
`CONVEYOR_WEBHOOK_ALLOW_PRIVATE=true` allows internal addresses (development);
`CONVEYOR_WEBHOOK_REQUIRE_HTTPS=true` refuses `http://`. Webhooks already stored with a forbidden
address stop being delivered (each attempt fails with the reason). Failed attempts record a short
reason (`timed out after 5000ms`, `request failed (ECONNREFUSED)`, `refused: ...`).

Security: `verifyWebhook()` compares in constant time (`crypto.timingSafeEqual`; was KB-9), parses
the header strictly, accepts several `v1` signatures and several secrets, and refuses an empty
secret. Whitespace around the header's parts is still accepted in this release with a
`DeprecationWarning`; `{ legacyHeaders: "reject" }` refuses it now, and the next minor release will
by default. Secrets given on registration must be 32-256 bytes. New:
`POST /v1/webhooks/:id/rotate-secret`, which signs with the old and new secret (two `v1`) for a
grace period.

New: token expiry (`expiresAt`, `--expires-in`) and rotation (`POST /v1/tokens/:id/rotate`,
`conveyor token-rotate`, with an optional grace period). Schema version 10 on both backends adds
`api_tokens.expires_at`, `api_tokens.replaced_by`, `webhooks.previous_secret` and
`webhooks.previous_secret_expires_at`. `Store` gains `rotateToken()` and `rotateWebhookSecret()`
(breaking for `Store` implementations). Exports from version 9 must be migrated and exported again.

Limits: a claim names at most 100 queues, each a valid queue name (a long list held a PostgreSQL
connection and a lock per queue for seconds); results are limited to `CONVEYOR_MAX_RESULT_BYTES`
(default 256 KiB); error text is cut to 8 KiB; schedule payloads are held to
`CONVEYOR_MAX_PAYLOAD_BYTES`; webhook URLs (2048 characters), events and queues (100) are limited;
JSON nested too deeply is a 400 instead of a 500; two schedules created with one name at once give
a 409 instead of a 500. `conveyor export` writes its file with mode 0600 (it holds webhook secrets
and token hashes).

Verification tools and tests: `stress/kill-serves.ts` (three `serve` processes on PostgreSQL killed with SIGKILL in a loop, with a deduping webhook receiver and an event-stream client: delivery at least once and never twice after dedupe, gap-free positions and stream, metrics equal to the log) and `stress/soak-retention.ts` (the event log stays bounded by retention under load); new regression tests for the delivery fencing token while the new holder is still sending, metrics added only with the folder's cursor move, the event-stream hand-over skip, the fan-out's second look at flow events, and the metrics folder's background loop. PostgreSQL inserts more than 100 jobs at once (`enqueueBulk`, flows) 100 to a statement instead of one statement each. Known bugs KB-30 (a new webhook can get events from just before its creation, PostgreSQL) and KB-31 (an abandoned event consumer holds the log) are listed.

Faster event log: PostgreSQL writes a transaction's events in the statement that also writes the job's history and its NOTIFY wake-ups (as `VALUES` lists, which plan in a fraction of the time unnest() took), enqueue writes job and history in one statement, and completion skips two reads (18 statements per job, from 25; 22 before the event log); SQLite makes an event's position its row id (no position index, no counter write per commit; a trigger keeps the high-water mark when the newest events are deleted, and export writes it for PostgreSQL). Throughput cost against the commit before the event log (bench/README.md, nine runs each in one session, pooled medians): PostgreSQL 12.7%, SQLite 14.2%; the 10% goal is not met, and the machine's noise that session was larger than the difference. `Broker.complete` no longer reads the job before completing it. Migration 12 changed again (SQLite `events`: `position` is `CHECK (position = id)` instead of `UNIQUE`, new trigger `events_high_water`).

New: [docs/operations.md](docs/operations.md), the operations guide (processes and what each runs, event log retention and backlog warnings, webhook delivery states and redelivery, the event stream, metrics per tenant, trace context, settings).

New: metrics and trace context across processes. Job counters and histograms are folded from the event log into the database (`metric_samples`, migration 12) by a `metrics` event consumer, each event once, so every `serve` shows the same values whichever process made the change (was: each process counted its own events). New histograms `conveyor_job_wait_seconds` (due to start), `conveyor_job_duration_seconds` (start to completion) and `conveyor_webhook_delivery_seconds` (event to successful delivery) have fixed buckets; `conveyor_job_blocked_seconds` is folded too. At most `CONVEYOR_METRICS_MAX_QUEUES` (100) queue labels, then `queue="other"`. Jobs keep a W3C `traceparent` (the `traceparent` header of `POST /v1/jobs`, `/bulk`, `/v1/flows`; `conveyor enqueue --traceparent`; `enqueue()`; an invalid one is ignored): on the job, its events, its worker's log lines, and each webhook attempt (same trace, new span). Exported: `MetricsFolder`, `METRICS`, `foldEvents`, `renderSamples`, the traceparent helpers. `Store` gains `listMetricSamples`, a `metrics` write in `consumeEvents` and an argument of `finishDelivery`. The flows API's `outcome.dispatchedAt` is deprecated (always null for new verdicts).

New: `GET /v1/events`, the event log as Server-Sent Events (resume with `Last-Event-Id` or `?after`, a `reset` event past retention, `types`/`queue` filters, heartbeats, per-process caps); metrics `conveyor_event_streams` and `conveyor_event_stream_bytes_total`; `Store.listPendingFlowOutcomes` and `claimFlowOutcome` are gone.

New: the event log (schema version 12). Every change to a job or a queue records its events in
the `events` table in the same transaction as the change, in whichever process makes it (`serve`,
`conveyor worker`, the CLI), on SQLite and PostgreSQL: a change and its events commit together or
not at all. What a change records is decided by one function (`eventsFor`), and the events
published on the in-process `EventBus` are exactly those the store recorded, after commit. Events
are read in `position` order, which is the order they committed and is never reused; PostgreSQL
gives positions after commit (`Store.sequenceEvents`). `job.progress` stays in-process only. This
is the base for cross-process webhook delivery, the live event stream and the folded metrics
(entries above and below), which read from the log. Migration 12 also adds `jobs.traceparent`, the
webhook deliveries' ordering, lease and trace columns, and `metric_samples`. (Unreleased: migration
12 may still change before release; a development database at version 12 may have to be
recreated.)

New: the event log can be consumed. On PostgreSQL, `serve` and every `conveyor worker` run an event
sequencer that gives committed events their positions (nudged by NOTIFY and by the process's own
commits, polling every `CONVEYOR_EVENT_POLL_MS`; one round at a time across processes); SQLite still
gives them on insert. Consumers keep cursors in the database (`registerConsumer`,
`consumeEvents`: the next events after the cursor, the consumer's writes and the cursor's move in
one transaction, so a range is processed once across processes); `listEvents` reads from an
explicit position. Retention deletes processed events older than `CONVEYOR_EVENT_RETENTION_MS`
(7 days), never unprocessed ones; a row cap (`CONVEYOR_EVENT_MAX_ROWS`, a million) trims processed
events and only warns about unprocessed ones. Warnings (`CONVEYOR_EVENT_BACKLOG_WARN_MS`) and
gauges (`conveyor_event_log_*`, `conveyor_event_consumer_backlog*`) show a backlog, which builds up
when only workers run. Export and import carry the log, its counter and the cursors. `Store` gains
`positionsOnInsert`, `watchEvents` (optional), `registerConsumer`, `listConsumers`,
`deleteConsumer`, `consumeEvents`, `eventLogStats` and `pruneEvents`. Exported: `EventSequencer`.
Processes that run a sequencer don't NOTIFY for their own events (it is nudged in-process); the CLI
and embedding applications without one do. Cost of this first version, measured against the
commit before the event log: 22-25% of `npm run bench` throughput on PostgreSQL (two more
statements per job) and 25-39% on SQLite (see `bench/README.md`; brought down since, see "Faster
event log" above); the stress test passes every check, with a new one for the log.

Fixed (was KB-23): webhooks are delivered from the event log, so jobs run by `conveyor worker`
(and changes made by the CLI) produce webhooks. Delivery runs in `serve` only. Each webhook is an
event consumer with its own cursor (created with it: it receives events after its creation);
fan-out writes its deliveries in the transaction that moves the cursor. Deliveries are leased
(`FOR UPDATE SKIP LOCKED` on PostgreSQL) with a fencing token, so several `serve` processes never
send one twice, and a dispatcher whose lease expired can't record a result. Retries back off
exponentially with jitter (`CONVEYOR_WEBHOOK_RETRY_BASE_MS`, `CONVEYOR_WEBHOOK_RETRY_MAX_MS`); after
`CONVEYOR_WEBHOOK_MAX_ATTEMPTS` a delivery is dead (`failed` in the API). One job's events reach a
webhook in order. The body has a stable `id` (the event's id, also in a `conveyor-event-id` header)
and the event's `position`; `createdAt` is when the event happened. New:
`POST /v1/webhooks/:id/deliveries/:deliveryId/redeliver`; deliveries in the API gain `eventId` and
`position`. Metrics: `conveyor_webhook_deliveries{status}` and
`conveyor_webhook_attempts_total{outcome}`. Flow verdicts that were not delivered yet are moved
into the event log by migration 12. `WebhookDispatcher.dispatch()`, `deliverFlowOutcomes()` and
`invalidate()` are gone (`fanOut()` and `deliverDue()` run one pass each); `Store` gains
`claimDeliveries`, `finishDelivery`, `getDelivery`, `countDeliveries` and `lastEventPosition`, and
`insertWebhook`/`deleteWebhook` manage the webhook's event consumer. `Store.findPendingDeliveries`
and `updateDelivery` are deprecated (no longer used: they ignore leases and the per-job order).

New events: `job.released` (a running job handed back, e.g. on shutdown) and `job.promoted` (a
delayed job whose time came). Neither is delivered to webhooks.

Fixed (was KB-28): changing a queue's settings (`updateQueue`, `pause`, `resume`,
`PUT /v1/queues/:name`, `/pause`, `/resume`, `conveyor queue-set`, `pause`, `resume`) no longer
reads every setting in one call and writes them all back in another, which let a concurrent change
(a pause, say) be undone. `Store.updateQueue(name, patch, now)` reads, merges, checks and writes
only the given settings in one transaction, and `queue.paused` / `queue.resumed` are decided from
the row it read under its lock: recorded once per change, never for a no-op.

`Store` (breaking for implementations and direct callers; on `TenantStore`, except `sequenceEvents`,
`positionsOnInsert` and the system-wide event reads on `SystemStore`): `upsertQueue` is replaced by
`updateQueue`; `claimNext` returns `{ job, events }`, `promoteDelayed` `{ jobs, events }`,
`fireSchedule` `{ outcome, events }`, `insertFlow` `{ settled, events }`, `insertJob` the events it
recorded; transition, insert, cancellation and reconcile results gain `events`. New:
`sequenceEvents`, `listEvents`, and an optional `options` argument of `insertJobs`.
`Conveyor.announce`, `announceFlows` and `announceEnqueued` are replaced by `Conveyor.publish`.

Task 6 (the reliable event log) merged onto tenants and the audit log. What the two together mean:

- Every event row carries its tenant (`events.tenant_id`, immutable, not empty), and so do the event
  consumers' cursors (`event_consumers` is keyed by tenant and name; tenant `''` is a *system*
  consumer, which reads every tenant's events) and the folded metric samples (`metric_samples`). A
  tenant's token sees only its own events (`GET /v1/events`: the stream carries its tenant, and
  positions are one global order, so a tenant sees gaps in them), its own deliveries and redelivers
  only its own webhooks' deliveries (`/v1/webhooks/:id/deliveries/:deliveryId/redeliver`). A
  webhook is handed its own tenant's events only and signs with its own secret (the previous secret
  too during a rotation's grace period).
- `GET /metrics` serves the metrics of the tenant of the token: the counters and histograms folded
  from the log for that tenant, and its queues, deliveries and consumers. The process-wide and
  log-wide gauges (event streams, webhook attempts, the log's size and last position) are in the
  server's own tenant's `/metrics` only. This replaces "metrics only for the default tenant".
- Event writes and audit writes share the change's transaction: `updateQueue`, the webhook calls
  and token calls write their audit entry in the same statement block as the change and its events.
- The sequencer's positions stay one order for every tenant (SQLite: row ids). Delivery,
  fan-out, retention, the metrics folder and the sequencer run across tenants, but only for the
  *active* ones: a suspended tenant's webhooks are not fanned out to or delivered, and their
  cursors wait (KB-31).
- Task 5's webhook address checks (no private addresses, redirects not followed, DNS rebinding
  checked at connect time), secret rotation and size limits apply to every delivery: the delivery
  attempt checks the address again each time.
- `conveyor export` / `import` carry the event log, `event_consumers` and `metric_samples` with
  their tenants (a system consumer has the tenant `''`).
- `GET /v1/flows/:id` `outcome.dispatchedAt` is deprecated (always null for new verdicts).
- Migrations: Task 5's 10 (token expiry and rotation, webhook secret rotation) and 11 (tenants) are
  unchanged; the event log is migration 12.


New: PostgreSQL. `CONVEYOR_DATABASE_URL=postgres://...` makes every process (`serve`, `worker`,
the CLI) use `PostgresStore`, a PostgreSQL backend behind the same `Store` interface that passes
the same store contract as `SqliteStore`; without it, SQLite works exactly as before. Tables live
in their own schema (`CONVEYOR_DATABASE_SCHEMA`, default `conveyor`); also
`CONVEYOR_DATABASE_POOL_SIZE`, `CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS` and
`CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS`. The URL wins over `CONVEYOR_DB` (with a warning); `--db`
with a URL is an error. It needs `pg`, an optional peer dependency that SQLite users don't
install; without it, startup fails saying what to install. Exported: `PostgresStore`,
`connectPostgresStore`, `createStore`, `chooseStore`. See docs/postgres.md.

New: instant wake-ups on PostgreSQL. Enqueues, retries, releases, unblocked dependents, delayed
jobs becoming due, resumed queues and freed concurrency slots wake idle workers in every process at
once with LISTEN/NOTIFY (6 ms p50 enqueue-to-start across processes, against 1.7 s by polling). The
notification is part of the change's transaction; a listener connection of its own per process
(outside the pool) reconnects with backoff and triggers a catch-up poll. `CONVEYOR_DATABASE_LISTEN=false`
turns it off. `Store` gains an optional `watchQueues()`. SQLite is unchanged.

New: `conveyor export` (a SQLite database, streamed to a file) and `conveyor import` (into an empty
PostgreSQL schema, in one transaction, verified by per-table row counts and checksums; exit 1 on
any mismatch; `--verify-only`). See docs/postgres.md, "Moving from SQLite".

New: `conveyor migrate --status` (applied and pending migrations, with checksums) and
`--dry-run` (the SQL that would run, changing nothing). `CONVEYOR_AUTO_MIGRATE=false` makes a
process whose schema is behind refuse to start instead of migrating. `Store` gains
`migrationStatus()` (breaking for `Store` implementations).

Stopping: `runtime.stop()` (and so `serve` on SIGTERM) lets requests being handled, a scheduler
tick and maintenance tasks finish before closing the store, instead of cutting connections and
closing the store under them; `Maintenance.stop()` and `Scheduler.stop()` now return promises that
resolve once their work in progress is done. docs/architecture.md ("PostgreSQL") explains what keeps each guarantee across
connections. A connection lost in the middle of a transaction (server restart, failover) fails
that transaction and is replaced; it doesn't crash the process (`onError` receives it).

PostgreSQL: `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` (default 60000, `0` turns it off)
makes the server end a connection left idle inside a transaction, so a stuck client can't hold
row or advisory locks indefinitely (`conveyor import` turns it off for its one long transaction).

PostgreSQL: a retry that raced a dependency completing at the same moment could deadlock (it
locked the job, then its dependencies; a completion locks in the other order). It now locks the
dependencies first. Unique keys also take a per-key advisory lock (inserts in sorted order, up
front), so a retry and an insert of the same key take turns instead of deadlocking on the unique
index. Both were found by new race tests; PostgreSQL broke the deadlocks after 1 s and the
transaction was re-run, so no result was wrong, only slow.

Tests against a PostgreSQL server (`CONVEYOR_TEST_DATABASE_URL`) use schemas named
`cvt_<run>_...`, drop them when the run ends, and drop those of runs older than 6 hours (left by
a killed run). `npm run stress` and `npm run bench` take `--backend postgres`
(with `CONVEYOR_DATABASE_URL`); stress also takes `--queue-concurrency n` and checks the limit
held. CI runs the suite against PostgreSQL 14, 16 and 17 as well as SQLite/PGlite.

New: job dependencies. `enqueue({ ..., dependsOn: [id, { jobId, onFailure }] })` makes a job
wait for other jobs in the new `blocked` state. When a dependency ends dead or cancelled, the
edge's policy decides: `fail` (default) cancels the dependent without running it (with
`terminatedBy` set), `ignore` and `continue` let it run. `retry()` brings back the dependents
a failure cancelled, and refuses (409, naming it) to retry a job whose dependency retention has
deleted. Migration 9 adds the `job_dependencies` and `flow_events` tables, the `flow_id`,
`flow_key` and `terminated_by` columns, and a unique index on `(flow_id, flow_key)`; it also
recreates the unique-key index of migration 8 so that a `blocked` job holds its key. See the
README's "Dependencies and flows" and docs/architecture.md.

New: flows. `conveyor.enqueueFlow({ jobs, onFailure })` submits a graph of new jobs that name
each other by `key` and may depend on existing jobs by id, all or nothing; `getFlow` returns the
jobs, edges and a derived status (`running`, `completed`, `failed`, `cancelled`); `cancelFlow`
cancels every unfinished job of a flow. HTTP: `POST /v1/flows`, `GET /v1/flows/:id`,
`POST /v1/flows/:id/cancel`, `dependsOn` on `POST /v1/jobs` and `/v1/jobs/bulk`, and
`GET /v1/jobs/:id/dependencies` and `/dependents`. CLI: `enqueue --depends-on ... [--on-failure p]`,
`flow-submit <file|->`, `flow <id>`, `flow-cancel <id>`. Jobs returned by the API gain `flowId`,
`flowKey` and `terminatedBy`.

New: dependency results. In-process handlers read their dependencies with `ctx.dependencies()`
and `ctx.dependency(key)` (loaded lazily, cached per attempt; `dependency` throws a
`DependencyError` if the dependency didn't complete). Under `ignore` a failed dependency is left
out of the list; under `continue` it is listed with its state and error. HTTP leases include
`dependencies` (`{id, key, name, state}`), and `GET /v1/jobs/:id/dependencies` now returns
results, paged (`cursor`, `limit`, and `all=true` for failed `ignore` dependencies).
`threaded(path, name, { dependencies: true })` passes them to the thread function as a second
argument.

New: flow webhooks. `flow.failed` (as soon as a job in the flow is dead or cancelled) and
`flow.completed` (once every job has completed); one verdict per flow, delivered once, from the
database, so they are sent whichever process ran the jobs. `GET /v1/flows/:id` shows the
verdict as `outcome`.

New metrics: `conveyor_job_blocked_seconds`, `conveyor_jobs_cancelled_by_dependency_total` and
`conveyor_flows_finished_total`; `conveyor_queue_jobs` includes `state="blocked"`.

Retention keeps completed and cancelled jobs while a job that depends on them is unfinished.

`POST /v1/queues/:name/retry-dead` returns `{retried, skipped}`: jobs that can't be retried are
skipped with the reason instead of stopping the batch (`Conveyor.retryDead`; `retryAllDead`
still returns the count). `conveyor dlq --retry` lists them.

Known limitations: see docs/architecture.md ("retry the whole flow" is not built).

Breaking changes for `Store` implementations:

- `SCHEMA_VERSION` (in `storage/store.ts`) is the schema version every backend's `migrate()` ends at and returns.
- Stores replace NUL with U+FFFD in the error text given to `scheduleRetry`, `markDead` and `expireLease`, and refuse a job whose `uniqueKey` contains NUL with a ValidationError (`checkStorable` and `errorText` in `storage/shared.ts`, which also holds the child check, flow verdicts, flow-order validation, error texts and row mappers every backend shares).

- Transitions are guarded and return what they changed: `completeJob(id, leaseToken, result, now)`,
  `scheduleRetry(id, leaseToken, error, runAt, now)`, `markDead(id, leaseToken, error, now)`,
  `releaseLease(id, leaseToken, now)`, `cancelJob(id, now)`, the new `retryJob(id, now)` and
  `expireLease(params)` return a `TransitionResult` (the job, its previous state,
  the dependents changed as a consequence and the flow verdicts recorded), or `undefined` without changing anything if the
  job isn't in the expected state or the lease token doesn't match. Each writes its history
  entry itself, in the same transaction; callers no longer call `appendJobEvent` for them.
- `requeueJob` is removed: use `retryJob` (dead/cancelled -> waiting) or `expireLease` (the
  reaper).
- `insertJobs(jobs, events, dependencies?)` takes dependency edges and returns `{ jobs, settled }`:
  for each input job, the job holding its place (the existing one if its unique key was held),
  and the dependents it released at once. A job that wasn't inserted keeps no edges.
- `expireLease` returns a `TransitionResult` like the other transitions: a job that goes to dead
  because its lease expired with no attempts left settles its dependents, so they no longer stay
  blocked behind a job that keeps crashing its worker.
- `deleteFinishedBefore` must keep jobs that an unfinished job depends on.
- New: `listDependencies(jobId)`, `listDependencyJobs(jobId, { after, limit, visibleOnly })`, `listDependentJobs(jobId, page)`,
  `reconcileBlocked(now, limit)` (returns `{ jobs, flowOutcomes }`), for flows `insertFlow(flow)`,
  `cancelFlow(flowId, now)`, `listFlowJobs(flowId)` and `listFlowDependencies(flowId)`, and for
  verdicts `getFlowOutcome`, `listPendingFlowOutcomes` and `claimFlowOutcome`.
- Transitions that finish a flow job must record the flow's verdict in the same transaction, at
  most once per flow. A retry must refuse a job whose dependency no longer exists: edges are
  kept when their dependency is deleted.
- `Job` has three new fields: `flowId`, `flowKey` and `terminatedBy`.
- Every transition must check the dependents it affects in the same transaction as the change
  (see "Why unblocking can't be missed" in docs/architecture.md).

Behaviour changes:

- New job state `blocked`. It appears in queue counts (`counts.blocked`), the `conveyor_queue_jobs`
  metric, `GET /v1/jobs?state=blocked`, `conveyor jobs --state blocked` and a new column in
  `conveyor queues`. A blocked job counts as unfinished for `uniqueKey` and for schedules with
  `overlap: "skip"`.
- Completing, failing, cancelling, retrying and releasing a job, and the reaper's requeue, are
  atomic and can't overwrite each other: of two that race, exactly one changes the job (fixes
  KB-13). A completion or failure reported for a job that was cancelled or reaped in the meantime
  gets `LeaseLostError`; a second cancel or retry gets a conflict.
- A change to a job and its history entry are written together; before, a failed history
  write could leave the change without its entry.
- New in-process event `job.unblocked` (with how long the job was blocked; not delivered to
  webhooks); in-process workers wake up on it. A dependent cancelled because its dependency failed emits `job.cancelled`.
- `Maintenance` runs a new reconcile sweep (`reconcileIntervalMs`, default 5s).

- Jobs with the same priority now run strictly first-in-first-out, including jobs enqueued in the same millisecond.
- `enqueueBulk` / `POST /v1/jobs/bulk` is all-or-nothing: if any job is invalid or the insert fails, no job is created.
- Releasing a lease (for example on worker shutdown) no longer uses up one of the job's attempts.
- A worker that reaches its shutdown timeout hands running jobs back instead of failing them.
- Retention (`CONVEYOR_RETENTION_MS`) deletes completed and cancelled jobs only; dead jobs are kept.
- After downtime, a schedule runs once and continues from its next future slot, instead of once per missed slot.
- Cron: Vixie cron rules for `*`-prefixed day fields, correct wall-clock times across daylight-saving changes (see docs/architecture.md), and stricter parsing (`1-5-9`, `1/5/7` are rejected).
- Webhooks can only subscribe to the events they receive (`job.enqueued`, `job.completed`, `job.failed`, `job.retrying`, `job.dead`, `job.cancelled`, `*`).
- `migrate()` refuses a database written by a newer version of Conveyor.
- Pending webhook deliveries survive a restart: `start()` resumes them at their stored next attempt time (new migration 7 adds an index for this; `Store` gains `findPendingDeliveries`).
- `Worker.stop()` always finishes within `shutdownTimeoutMs`: jobs whose handlers ignore the abort signal are handed back, and a job claimed while stopping is handed back without running.
- CLI: `--help` exits 0; number options must be integers (`--delay abc` is an error, not NaN); `token-revoke` of an unknown or revoked token exits 1; `cancel` and `retry` now actually cancel/retry without `--json` (they used to only print a message) and exit 1 when nothing changed; `jobs --state` rejects unknown states.
- Limits: `runAt` must be between 1970-01-01 and 9999-12-31T23:59:59.999Z, and every delay (`delayMs`, `retryInMs`, backoff settings) is at most 100 years (`MAX_RUN_AT`, `MAX_DELAY_MS`). Larger values are a 400 instead of a stored job that could not be displayed.
- Times are whole milliseconds, on every storage backend: `delayMs`, `runAt`, `timeoutMs`, the backoff settings and `retryInMs` are rounded with `Math.round` before they are checked and stored (a library caller passing `delayMs: 1.5` now gets a job with `runAt` = now + 2, where it used to be stored as given). Negative values are refused even if they would round to 0. `maxAttempts` must be a safe integer (1e300 used to be accepted). The HTTP API and CLI already only took integers, so only library callers see a difference.
- Job timeouts are limited to 2147483647 ms (about 24.8 days), the longest a Node.js timer can wait; a longer `timeoutMs` is a ValidationError. Before, such a timeout fired at once, on every attempt (fixes KB-29). A job stored with a longer timeout by an earlier version waits the longest a timer can.
- Queue settings must be whole numbers: `concurrency`, `rateLimitMax` and `rateLimitIntervalMs` non-negative, `defaultMaxAttempts` positive (a library caller could set `concurrency: 1.5` before). Error messages name the setting ("concurrency must be a non-negative integer"; was "queue limits must be non-negative", and "defaultMaxAttempts must be a positive integer"; was ">= 1").
- Numeric settings must be whole numbers in range, from the environment and in code: `CONVEYOR_LEASE_MS=1500.5`, `1e3`, `0` or a value over 2147483647 for a timer setting is refused at startup ("CONVEYOR_LEASE_MS must be an integer from 1 to 2147483647, got 1500.5"; was "must be a non-negative number"). `CONVEYOR_PORT` and `CONVEYOR_RETENTION_MS` still accept 0, and a blank value still means "unset". The `Broker`'s `leaseMs` option is checked the same way.
- Behaviour change in releasing dependents: a job whose dependencies have all settled is released as `waiting` unless it was given a later run time, which now means a `run_at` after the moment it became blocked (that is still ahead). Before, it was `delayed` whenever its `run_at` was ahead of the releasing process's clock, so when that process read its clock slightly before the one that created the job (seen in `dependency-races.test.ts` under load, and more likely across hosts), a job that was due was released as `delayed` and waited for the promoter (up to 500 ms). A job with a genuine later run time is still released as `delayed`.
- Lists with equal sort keys are ordered the same way on every backend, by id last: webhooks and API tokens by `(created_at, id)`, a webhook's deliveries by `(created_at, id)` newest first, expired leases by `(lease_expires_at, id)`, due schedules by `(next_run_at, id)`. The promoter and retention take their batches in `(run_at, id)` and `(finished_at, id)` order. (Before, SQLite returned equal keys in insertion order, and batches in no particular order.)
- A `workerId` containing NUL is refused with a ValidationError (400 from `POST /v1/leases`); stores refuse such a claim too.
- Migrations are recorded in a new `schema_migrations` table with the SHA-256 of their SQL, and a database whose applied migration was edited since is refused at startup. An existing SQLite database gets the table, and its history recorded, the first time this version opens it (its `user_version` is unchanged). The runner is shared with the PostgreSQL store.
- NUL characters: a `uniqueKey` containing NUL is refused with a ValidationError (the store refuses it too), and error messages recorded for failed jobs (`lastError`, the history entry and the emitted event) have every NUL replaced with U+FFFD.
- API: a body over the size limit is answered with 413 instead of a dropped connection; `GET /v1/schedules/:id` computes `upcoming` from Conveyor's clock.
- Claims are atomic: `Store.claimNext()` replaces `findClaimCandidate()` + `activateJob()` and picks and leases a job in one `BEGIN IMMEDIATE` transaction. Concurrent claims (worker loops, HTTP workers, several processes) no longer lease the same job twice, and queue concurrency limits hold across processes.
- Lease calls are conditional on the lease token: `extendLease`, `updateProgress`, `completeJob`, `scheduleRetry`, `markDead` and `releaseLease` take the token and return whether they changed the job. A worker whose lease was lost between its check and its write now gets `LeaseLostError` instead of overwriting the job's new holder.
- Rate limits are documented as per process. A queue that is out of rate-limit tokens no longer blocks the other queues in the same claim.
- An expired lease counts as a failed attempt. The reaper retries the job after its normal backoff (it used to go straight back to `waiting`), or moves it to dead once it has no attempts left, with an error such as "lease expired 3 times; worker may be crashing" (it used to be retried forever). Reaping now also emits `job.failed` and `job.retrying` / `job.dead`, so webhooks and metrics see these failures. Log messages: "lease expired, retry scheduled" (warn) and "lease expired, job is dead" (error).
- The reaper only ends a lease that is unchanged since it read it (same token and expiry), so a heartbeat or completion in between wins and any number of reapers can run at once. Store: `expireLease()` replaces `requeueJob()`.
- Unique keys are enforced by the database (migration 8: a partial unique index, one unfinished job per queue and key). The check and the insert are one transaction, so concurrent enqueues with the same key, from any number of processes, create one job and the others get it back, as before. On upgrade, a database that already holds duplicates keeps one job per key (an active one, else the oldest); the other waiting or delayed duplicates are cancelled, and other active ones lose their key but keep running; each change is recorded as a job event. Store: `insertJobs()` returns the stored or existing job for each input (in `jobs`); `findActiveByUniqueKey()` is removed. A `blocked` job holds its key like any unfinished job.
- Retrying a dead or cancelled job whose unique key a newer unfinished job holds is refused with a 409 until that job finishes.
- Schedules fire each slot once, however many `serve` processes run: `Store.fireSchedule()` checks the slot (compare-and-set on `next_run_at`), applies overlap "skip", inserts the job and advances the schedule in one transaction. A tick writes only the timing columns, and `Scheduler.update` / `PATCH /v1/schedules/:id` write only the fields given, so an edit made during a tick is kept and an edit can no longer make a slot fire twice. Store: `updateSchedule(id, patch)` replaces `updateSchedule(schedule)`; `hasUnfinishedForSchedule()` is removed. `Conveyor` gains `buildJob()` and `announceEnqueued()`.
- Several processes can open and migrate a new database file at the same time: each migration re-reads the schema version inside a `BEGIN IMMEDIATE` transaction, and switching a new file to WAL is retried while it is locked.
- A timed-out job keeps its lease until its handler has stopped: the worker aborts the signal, keeps heartbeating and records the failure only when the handler returns or throws (or when `stop()` gives up on it). A retry can no longer run next to the timed-out handler, even one that ignores its signal; such a handler holds its job and worker slot until it returns.
- An enqueue wakes every idle worker loop, not only the one that went idle last, and so does resuming one of the worker's queues (it used to wait out the poll backoff, up to `maxPollMs`). Both are in-process events: work that appears through another process is found by polling.
- `npm run stress`: an opt-in multi-process stress test (workers killed with SIGKILL and restarted, a separate reaper, an enqueuer adding jobs while they run) that checks no job is lost, stuck, completed twice or run twice at once, and that unique keys hold. See `stress/README.md`.
- Every `Worker.stop()` call returns the same promise. A second call used to return at once, while running jobs were still being finished or handed back.
- Documented: what happens to handlers that ignore their abort signal, and that CPU-heavy synchronous handlers block heartbeats (at-least-once; use `threaded()`).
- Cancel and retry check the state and change it in one step. `cancel` applies only to delayed, waiting or active jobs and never overwrites a job that completed or died meanwhile; `retry` applies only to dead or cancelled jobs, so of two concurrent retries one gets a 409. Store: `cancelJob()` and the new `retryJob()` return `{ changed, from }` and record their event themselves. `retryAllDead` skips jobs someone else retried meanwhile and returns how many it retried.

Fixes: an empty schedule timezone is a 400; `stop()` no longer waits out a poll interval; any thrown value (including `undefined`) is recorded as a job failure; NaN/Infinity `runAt` and `progress` are rejected as validation errors; malformed URL encoding returns 400; a schedule whose cron never matches, or a rename onto an existing name, is rejected with 400/409; one failing schedule no longer stops the others; deleted webhooks are no longer retried; rejected promises from async event listeners are reported to `onListenerError`; empty `CONVEYOR_DB`, `CONVEYOR_HOST` and `CONVEYOR_LOG_LEVEL` fall back to their defaults; changing a rate limit no longer grants a fresh burst; `stop()` no longer leaves a timer running; a worker running the same job twice (its lease expired and another of its loops claimed it again) tracks both runs, so `stop()` no longer waits forever for the second one; a failure reported after the lease was lost is logged as a warning, not an error.

## 0.1.0

First release.

- SQLite-backed queues with priorities, delayed jobs, retries with backoff and dead jobs
- Leases with heartbeats and a reaper for crashed workers
- In-process workers, worker-thread handlers, and an HTTP worker protocol
- Cron schedules with timezones
- Unique jobs, queue pause/resume, concurrency and rate limits
- Signed webhooks, scoped API tokens, Prometheus metrics, CLI
