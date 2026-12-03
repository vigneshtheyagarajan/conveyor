# Architecture

```
            producers (app code, HTTP API, CLI, scheduler)
                              |
                         Conveyor  ── EventBus ──> webhooks, metrics
                              |
                            Store (SQLite)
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
| `src/core/events.ts` | Typed in-process event bus |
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
| `src/metrics/` | Prometheus-format metrics |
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

Delivery can't rely on the in-process event bus, as job webhooks do (KB-23): the deciding
transaction may run in a `conveyor worker` process with no dispatcher. So `flow_events` is also
an outbox. Every `WebhookDispatcher` polls it (every second, and immediately when a verdict is
recorded in its own process) and *claims* each verdict in one transaction that sets
`dispatched_at` only if it is still null and stores the webhook deliveries. Two dispatchers that
find the same verdict can't both claim it. From then on, delivery and retries are the normal
webhook delivery machinery, which survives restarts. The race tests cover recording and
delivering under concurrency for every combination of the last two jobs completing or dying.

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
- Job webhooks and all metrics only see changes made in their own process (KB-23). Flow
  webhooks don't have this limitation: they are delivered from the database.
- Results have no size limit yet (`maxResultBytes` is a follow-up). A job with many large
  dependency results loads them all in `ctx.dependencies()`; over HTTP they are paged.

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

Both backends are at the same `SCHEMA_VERSION`. SQLite has its full history (migrations 1-9);
PostgreSQL starts at a baseline that creates the version-9 schema in one step, and from then on
every migration is added to both (`schema-parity.test.ts` compares the two schemas).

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
through the events; across processes through the `<tenant>:<queue>` payload). The rate limiter is
keyed by tenant and queue (`acquire(tenantId, queue)`), so two tenants' queues of the same name
have separate buckets. Every event names its tenant (jobs, flows, schedules and webhooks carry
`tenantId`; `queue.paused`/`queue.resumed` and `schedule.fired` have it as an argument;
`eventTenant(event, args)` reads it), and `events.forTenant(id)` is a view that delivers only that
tenant's events: the metrics count their own tenant's, and the webhook dispatcher, which runs
across tenants, matches an event only to webhooks of the event's tenant (a webhook with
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
`Broker` sharing the server's rate limiter, a `Scheduler`, and `WebhookDispatcher.forTenant`), made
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

`/metrics` is the serving process's own Conveyor's, which belongs to `default`. Only that
tenant's tokens may read it (another tenant's `metrics` token gets `403`). Per-tenant metrics
would need a registry per tenant.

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

**Audit log.** `audit_log` (tenant, actor kind and token id, action, target id, time, request id)
is written by the store in the same transaction as the change it records: the `TenantStore` and
`SystemStore` methods that make audited changes take an optional `AuditInput`. The entry is only
written if something changed (revoking an unknown token writes none), and it rolls back with the
change (a write refused by a quota leaves none). Callers name the actor: the API a tenant's or the
system's token (`actorOf`), the CLI `cli`, and code calling the library without one `library`.
Secrets, signatures and payloads never reach it; it has no column for them. A trigger refuses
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
| Pause is strict (once `pauseQueue` returns, no claim from that queue commits) | Pausing waits for the write lock, so a claim that read the queue as running has already committed. | Changing a queue's settings takes the queue's advisory lock exclusively, so it waits for every claim holding it (even shared); a later claim reads the queue paused. |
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

- **Queue settings are read, changed and written back in two steps** (KB-28). A change to a
  queue's settings that lands while another is being made, in any process, can be lost; for
  example a pause can be undone by a concurrent concurrency change.

- **Rate limits are per process.** Each process has its own in-memory token buckets, so N
  processes can together claim up to N times `rateLimitMax` per interval. A limited queue does
  not block the other queues in the same claim.
- **Wake-ups from other processes need PostgreSQL.** `job.enqueued` and `queue.resumed` are
  in-process events. With SQLite, a worker notices work that appears through another process (for
  example `conveyor enqueue`, or the API of a separate `serve`) only by polling, within `pollMs` to
  `maxPollMs` (5s by default). With PostgreSQL, every change that can make a job claimable sends a
  NOTIFY on the schema's channel (payload: `<tenant>:<queue>`) in its own transaction, so it is delivered
  only on commit; each process LISTENs on one connection outside the pool, and a worker wakes all
  its idle loops for one of its queues. A notification is only a hint (workers still poll, and
  after the listening connection comes back they look once, since notifications sent meanwhile
  were lost).
- **Events are per process** (webhooks, metrics). Jobs finished by a `conveyor worker` process
  produce no webhooks (KB-23).
- **Lost leases are signalled, not enforced.** Conveyor can't stop a handler that ignores
  `LeaseLostError`; it only makes sure such a handler can no longer change the job.
- **One clock.** Lease expiry, run times and schedule slots compare times taken by different
  processes. With SQLite they are on one machine (WAL mode needs every process there, not on a
  network filesystem), so they share a clock. With PostgreSQL, processes can run on several hosts:
  their clocks must be synchronized (NTP). A host whose clock runs ahead by more than the time a
  lease has left can have its reaper end a live lease, and the job then runs twice.
