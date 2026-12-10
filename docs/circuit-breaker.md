# Circuit breakers

When a service that a queue's handlers depend on goes down, its jobs keep failing and retrying:
each failure uses up an attempt, and jobs pile up as dead. A queue's circuit breaker notices that
failure rate, stops handing out the queue's jobs for a cool-down, then lets a few probe jobs
through, and closes again once they succeed. While it holds the queue, the queue's jobs stay
waiting and keep their attempts.

A breaker is optional and per queue; a queue has none until one is turned on. It works the same on
SQLite and PostgreSQL.

- [States](#states)
- [Which outcomes count](#which-outcomes-count)
- [Settings and limits](#settings-and-limits)
- [Using it](#using-it): the library, the HTTP API, the CLI
- [Events](#events)
- [Metrics](#metrics)
- [How it works](#how-it-works)
- [Cost for a queue without a breaker](#cost-for-a-queue-without-a-breaker)
- [Tests](#tests)
- [Left out](#left-out)

## States

```
               failures/calls ≥ failureRate and calls ≥ minCalls (within windowMs)
   closed ───────────────────────────────────────────────────────────────> open
     ▲                                                          (openUntil = now + cooldown)
     │                                                                 │ now ≥ openUntil
     │ `probes` probe successes                                        ▼   (nothing written)
     └──────────────────────────────────────────────────────────── half-open
                   any probe failure ──> open (cool-down doubled, up to maxCooldownMs)

   operator: force-open ──> forced open (counts nothing) ── reset ──> closed
   operator: turn off (open or forced open) ──> no breaker (the queue is handed out again)
```

| State | Claims | Outcomes |
| --- | --- | --- |
| closed | as without a breaker | counted in the sliding window |
| open | hand out nothing, as for a paused queue | ignored (the jobs were claimed before it opened) |
| half-open | up to `probes` of the queue's jobs active at once (or its concurrency limit, if lower) | the jobs claimed from `openUntil` on are the probes |
| forced open | hand out nothing, until reset | ignored |

- **Open:** jobs stay `waiting` or `delayed` and use no attempts. Enqueues are accepted as usual.
  Other queues in the same claim are picked from as if the held one weren't there.
- **Half-open:** an open breaker whose `openUntil` has passed. It is worked out from the clock when
  it is read; nothing is written when a cool-down ends. Every active job of the queue counts
  against `probes`, including one still running from before the breaker opened.
- **Probes:** `probes` successes close the breaker, with an empty window. One probe failure opens
  it again.
- **Cool-down:** the first opening lasts `cooldownMs`. Each reopening after a failed probe lasts
  twice the previous cool-down, up to `maxCooldownMs`, and never less than `cooldownMs`. Closing
  brings it back to `cooldownMs`.
- **Forced open:** an operator holds the breaker open, counting nothing, until they reset it.
- **Reset:** an operator's reset closes any breaker, with an empty window and the cool-down at its
  start.
- **Turning a breaker on** starts it closed, counting jobs claimed from then on. Changing its
  settings leaves its state as it is.
- **Turning it off** deletes its state. If it was open or forced open, that closes it (reason
  `turned_off`).
- **Jobs already running** are never stopped. Only new claims look at the breaker; heartbeats,
  progress, completion and failure don't.

**An outcome counts only toward the period in which its job was claimed.** The job's `startedAt`
must be at or after the start of the breaker's current period (`since`; for half-open,
`openUntil`). Without this rule:

- jobs still running when the breaker opened would keep pushing its cool-down forward as they fail;
- they would be taken for probes;
- they would trip the breaker again right after it closed.

**The failure rate** is measured over a two-bucket sliding window: the current bucket of
`windowMs`, plus the previous one weighted by how much of it is still in the window. `minCalls`
stops a result like 1 failure out of 1 from opening the breaker.

## Which outcomes count

| Outcome | Counted? | Why |
| --- | --- | --- |
| A job completes | a success | |
| The handler throws, or an HTTP worker's `/fail`, leading to a retry or to dead on the last attempt | a failure | This is the signal. |
| A timeout (`JobTimeoutError`) | a failure | A slow dependency is the classic reason for a breaker. |
| Unrecoverable (`UnrecoverableError`, `unrecoverable: true`, "no handler registered") | no | It is about the job, not the dependency. A batch of bad payloads shouldn't stop the queue, and stopping it wouldn't help. |
| Lease expired (the reaper) | no | A worker crashed or stalled (a deploy, out of memory). Heartbeats run on a timer of their own, so a handler stuck on a dependency doesn't lose its lease. |
| Release on shutdown, cancel, manual retry, dependents cancelled | no | None of these is a result from the dependency. |
| Lease lost | no | It is counted in the transition's transaction, and that transition didn't happen. |

Each outcome is counted the moment it is recorded, in the same transaction, so every failure
counts at once. The window and `minCalls` decide when the breaker opens.

A handler with no `timeoutMs` that hangs on a dead dependency produces no outcome, so the breaker
never sees the problem. **Give jobs that call other services a timeout.**

## Settings and limits

### A breaker's settings

| Setting | Default | Accepted |
| --- | --- | --- |
| `failureRate` | 0.5 | a number greater than 0 and at most 1 |
| `minCalls` | 20 | an integer from 1 to 1,000,000 |
| `windowMs` | 60,000 (60 s) | an integer from 1,000 to 86,400,000 (1 s to 1 day) |
| `cooldownMs` | 30,000 (30 s) | an integer from 1,000 to 86,400,000 |
| `maxCooldownMs` | 600,000 (10 min) | an integer from 1,000 to 86,400,000, and at least `cooldownMs` |
| `probes` | 3 | an integer from 1 to 100 |

They are `DEFAULT_BREAKER` and `BREAKER_LIMITS` in `src/core/breaker.ts`.

- **Changing settings:** those given replace the current ones; the others are kept (or take their
  defaults, for a breaker being turned on). They are checked together, so `maxCooldownMs` is
  compared with the `cooldownMs` the breaker will have.
- **Times are at least a second**, because a shorter window or cool-down would make the breaker
  flap on noise.
- **Times are at most a day.** Holding a queue for longer is what forcing it open, or pausing it,
  is for.

### Refused input

Anything outside these ranges is refused with a `ValidationError`: a 400 through the API, and exit
code 1 through the CLI. A refused change changes nothing: no settings, no state, no queue row, no
audit entry, no event. This covers:

- a value of the wrong type (a string, `true`, `null`, an object);
- a fraction where an integer is needed;
- zero or negative values;
- a value too large to be a number;
- a maximum cool-down below the cool-down;
- a body that isn't a JSON object, and invalid JSON;
- unknown fields, including `__proto__` and `constructor`;
- a name that isn't a queue name (through every breaker route).

Error messages show at most 64 characters of a refused value, followed by its length, so a hostile
value can't make the answer as long as the request. A body larger than
`CONVEYOR_MAX_PAYLOAD_BYTES` × 4 is refused by the server before it is read (413), as on every
route.

### How many queues may have one

Each tenant may have at most **1000 queues with a breaker**, set with `CONVEYOR_BREAKER_MAX_QUEUES`
(`breakerMaxQueues` in code; an integer from 1 to 1,000,000).

- **Past the limit:** turning one more on is refused with a `ConflictError` (409 through the API,
  exit 1 through the CLI), changing nothing. Turning a breaker off frees its slot.
- **Existing breakers stay manageable:** at the limit, or after the limit is lowered below what a
  tenant has, they can still be changed, forced open, reset and turned off.
- **Per tenant:** one tenant at its limit doesn't hold another back.
- **Concurrency:** the count is taken in the change's own transaction, after its write. On
  PostgreSQL it is taken under a lock on the tenant's row, as the tenant quotas are, so connections
  turning breakers on at the same moment can't both take the last slot.

## Using it

### The library

```ts
await conveyor.setBreaker("emails", {});                   // turn it on, with the defaults
await conveyor.setBreaker("emails", { minCalls: 50 });      // change one setting
await conveyor.breaker("emails");                           // settings and state (null: none)
await conveyor.forceOpenBreaker("emails");                  // hold it open
await conveyor.resetBreaker("emails");                      // close it
await conveyor.removeBreaker("emails");                     // turn it off
```

- **Through the queue's settings:** these all go through `Conveyor.updateQueue`, which takes
  `{ breaker: {...} | null }` and `{ breakerControl: "force_open" | "reset" }` too. Each change is
  audited as `queue.update`.
- **Without a breaker:** forcing open or resetting a queue without one is a `NotFoundError`;
  turning off a queue without one does nothing.

### The HTTP API

| Method | Path | Scope | Does |
| --- | --- | --- | --- |
| GET | `/v1/queues/:name/breaker` | jobs:read | shows it; 404 without one |
| PUT | `/v1/queues/:name/breaker` | admin | turns it on, or changes the settings in the body |
| DELETE | `/v1/queues/:name/breaker` | admin | turns it off; 204, with or without one |
| POST | `/v1/queues/:name/breaker/force-open` | admin | holds it open; 404 without one |
| POST | `/v1/queues/:name/breaker/reset` | admin | closes it; 404 without one |

The routes answer with the breaker as it is now:

```json
{
  "queue": "emails",
  "settings": { "failureRate": 0.5, "minCalls": 20, "windowMs": 60000, "cooldownMs": 30000, "maxCooldownMs": 600000, "probes": 3 },
  "state": "half_open",
  "since": 1767614400000,
  "openUntil": 1767614430000,
  "cooldownMs": 30000,
  "window": { "calls": 0, "failures": 0, "failureRate": null },
  "probeSuccesses": 1
}
```

- **`state`** is `closed`, `open`, `half_open` (worked out from the server's clock) or
  `forced_open`.
- **`window`** is the closed window's estimate at that moment (counts rounded to 2 decimals).
- **Times** are milliseconds since the epoch, as in the queue routes.
- **The queue routes** (`GET /v1/queues`, `GET`/`PUT /v1/queues/:name`, `pause`, `resume`) show the
  same object in their `breaker` field, `null` for a queue without one.
- **Errors:** an invalid setting gets 400, and one breaker past the tenant's limit gets 409 (see
  [Settings and limits](#settings-and-limits)).

### The CLI

```
conveyor breaker <q>                  show it (JSON), or "queue <q> has no circuit breaker"
conveyor breaker-set <q> [--failure-rate r] [--min-calls n] [--window ms] [--cooldown ms]
                         [--max-cooldown ms] [--probes n]
conveyor breaker-open <q>             force it open
conveyor breaker-reset <q>            close it
conveyor breaker-off <q>              turn it off
```

- **Output:** each prints the breaker as JSON, as `queue-set` prints its queue. `queues --json` and
  `queue-set` include it.
- **Tenants:** every command takes `--tenant`.
- **Refused input:** exits 1 with the reason. A value that starts with a dash must be written
  `--flag=-5`.

**Tenants:** a tenant never sees, changes or trips another tenant's breaker, nor gets its events or
metrics. The same queue name in two tenants is two breakers.

## Events

Every change that opens or closes a breaker records an event in the same transaction. A change
that rolls back records none, and an event that can't be written rolls the change back.

| Event | When | `reason` | Also |
| --- | --- | --- | --- |
| `queue.breaker_opened` | the failure rate over the window tripped it | `threshold` | `failureRate`, `calls`, `failures`: the window's estimate (counts can be fractional, rounded to 2 decimals); `openUntil` |
| `queue.breaker_opened` | a probe failed while half-open | `probe_failed` | the probes of that period (`failures` 1); `openUntil` after the doubled cool-down |
| `queue.breaker_opened` | an operator forced it open | `forced` | the closed window at that moment (0 if it wasn't closed); `openUntil` null |
| `queue.breaker_closed` | `probes` probes succeeded | `probes_succeeded` | |
| `queue.breaker_closed` | an operator reset an open or forced-open breaker | `reset` | |
| `queue.breaker_closed` | an operator turned off an open or forced-open breaker | `turned_off` | |

- **Nothing else records one:** a cool-down ending (half-open), forcing a forced-open breaker,
  resetting a closed one, turning a breaker on, changing its settings, and turning off a closed one
  (or a queue without one).
- **Where they go:** after commit, to the event stream (`GET /v1/events`), to webhooks (also through
  `*`, and through a webhook's queue filter), and to the in-process `EventBus`. (`queue.paused` and
  `queue.resumed` are not delivered to webhooks.)
- **In the event log:** the queue and the tenant, `orderKey` `queue:<name>`, and `data` `{queue,
  reason, ...}`.
- **On the bus:** listeners get `(queue, tenantId, {reason, ..., at})`.
- **In webhook deliveries:** the same `data`, with `openUntil` as an ISO time.
- **Waking workers:** when a breaker closes (any `queue.breaker_closed`), its queue's idle workers
  look at once, as when a queue is resumed. In the same process that is through the event bus; in
  other processes (PostgreSQL), through the NOTIFY the closing transaction sends. A queue whose
  cool-down has passed (half-open, which writes nothing) is found by polling, within `maxPollMs`
  (5 s by default).

## Metrics

| Metric | Type | Labels | From |
| --- | --- | --- | --- |
| `conveyor_breaker_state` | gauge | `queue` | read at scrape time, for each queue with a breaker: 0 closed, 1 half-open, 2 open, 3 forced open |
| `conveyor_breaker_opened_total` | counter | `queue`, `reason` (`threshold`, `probe_failed`, `forced`) | folded from `queue.breaker_opened` |
| `conveyor_breaker_probes_total` | counter | `queue`, `outcome` (`succeeded`, `failed`) | added in the transaction that counts the probe's outcome |

- **A queue without a breaker adds no series.** The three families are declared (`# HELP`,
  `# TYPE`) like every metric.
- **The gauge shows the same state as the API and the CLI,** read with the same clock, so half-open
  is worked out from it. Like `conveyor_queue_jobs`, it has a series for every queue it covers.
  Alert on a breaker holding its queue with `conveyor_breaker_state >= 2`.
- **Queue labels on the counters:** at most `CONVEYOR_METRICS_MAX_QUEUES` per tenant, like the other
  folded metrics; later queues are counted as `queue="other"`.
- **Probe counting:** a probe that succeeds without closing the breaker records no event, so
  probes can't be folded from the log. Each probe's outcome is added to `metric_samples` in its own
  transaction, as webhook latency is.
- **Tenants:** a tenant's `/metrics` has its own queues only.

## How it works

### Storage

- **Settings** are columns of `queues`: `breaker_failure_rate`, `breaker_min_calls`,
  `breaker_window_ms`, `breaker_cooldown_ms`, `breaker_max_cooldown_ms` and `breaker_probes`. They
  are all NULL for a queue without a breaker.
- **State** is a row in `queue_breakers (tenant_id, queue)`. It exists while the breaker is on, and
  holds:
  - `state` (`closed`, `open`, `forced_open`) and `since`;
  - `open_until` and `cooldown_ms`;
  - the window (`window_start`, `calls`, `failures`, `prev_calls`, `prev_failures`);
  - `probe_successes` and `updated_at`.

  It is kept out of the `queues` row, which every claim reads, because it changes with every
  counted outcome. A breaker with no state row (after an import) is closed and counts every job.
- **Schema:** both were added by migration 13 (schema version 13).
- **One set of decisions,** in `src/storage/shared.ts`, is shared by both stores:
  `breakerDecision` (an outcome), `breakerAfterUpdate` (a change of settings or an operator's
  action), `claimLimit` (what a claim may take), and `breakerView` (what is shown).

### Counting an outcome

- **Where:** `completeJob` counts a success. `scheduleRetry` and `markDead` count a failure, unless
  `markDead` is given `unrecoverable` (what `Broker.fail` passes for an unrecoverable failure).
  `expireLease`, `releaseLease`, `cancelJob` and `retryJob` count nothing.
- **How (PostgreSQL), inside the transition's own transaction:**
  - The transition's `UPDATE … RETURNING` tells it whether the queue has a breaker. Without one it
    takes no further step.
  - With one, it locks the state row (`SELECT … FOR UPDATE`), reads the settings in a new statement
    (so a change of them it waited for is seen), decides, and writes.
  - A missing row is inserted (`ON CONFLICT DO NOTHING`) and then locked like any other.
  - The state row is the last lock the transaction takes, after its job rows.
- **SQLite** does the same under its single write lock.
- **Guarantees:**
  - no count is lost;
  - one trip or one close is decided once;
  - an outcome is counted exactly once, with the job's change (a rollback or a lost lease counts
    nothing);
  - claims never wait for it, because they read the state without locking its row.
- **Contention:** counted outcomes in a queue *with* a breaker take turns on its row until they
  commit, as claims on a queue with a concurrency limit take turns on its lock.

### Claims

- **SQLite:** `hasRoom`, which every claim runs for each queue, reads `breaker_probes` with `paused`
  and `concurrency`. Only a queue with a breaker reads its state row too.
- **PostgreSQL, the look before the transaction:** it reads the same rows as without breakers. Its
  list of queues to lock exclusively also returns the claimed queues that have a breaker, each
  marked with a `*`. Only those get a second look at their states:
  - a held queue (open or forced open) is left out;
  - if every queue is held, or the others have nothing due, the claim ends without a transaction;
  - a half-open queue's lock is taken exclusively, so its active jobs are counted exactly across
    connections, as a concurrency limit's are.
- **PostgreSQL, under the locks:** the claim reads the breaker states again.
  - A breaker that turned half-open since the look, whose lock was taken shared, makes the claim
    start again with that lock exclusive.
  - One that opened since the look is left out, as a queue paused since then is.
- **A deliberate gap:** a breaker opening doesn't take the queue's advisory lock, because a
  completion taking it would reverse the lock order claims use. So a claim that read the state
  just before it opened can still lease one job. That job's outcome is then ignored, since it was
  claimed before `since`.
- **Clocks:** `openUntil` and a job's `startedAt` come from different processes' clocks, as
  `run_at` and leases do. Clock skew shifts the cool-down, and the period an outcome counts toward,
  by the size of the skew.

### Export and import

Each queue's breaker settings are copied, as columns of `queues`. The state (`queue_breakers`) is
not, so every breaker starts closed in the imported database.

## Cost for a queue without a breaker

- **Claims:** no statement added, on SQLite, PGlite or PostgreSQL. That is 12 statements per claim
  on SQLite and 6 on PostgreSQL, and 2 and 1 for an idle poll, before and after. SQLite's `hasRoom`
  reads one more column. On PostgreSQL, the look's statement changed only in a filter and a `CASE`,
  and the read under the locks gained one column. In interleaved runs on PostgreSQL 16, neither was
  slower, within the measurement noise (about ±30 µs per statement), and claim-and-complete cycles
  ran as fast as before on all three backends.
- **Completing a job, or failing an attempt that will be retried:** no statement added. That is 10
  and 9 statements on SQLite and 3 and 2 on PostgreSQL, before and after (as measured). A job that
  dies goes through the same steps. On PostgreSQL, the transition's `RETURNING` has one more
  subquery on the queue's row, which it already reads.
- **Broker and worker:** nothing. No memory, timers or events.
- **The limit:** only a change that turns a breaker on counts the tenant's breakers.

## Tests

| File | What | Where |
| --- | --- | --- |
| `test/unit/breaker.test.ts` | the decisions, `claimLimit` and validation, with a manual clock | no backend |
| `test/integration/breaker-contract.ts` (run by `breaker.test.ts`) | each outcome, the settings path, periods, claims, the broker and a worker | SQLite, PGlite, PostgreSQL |
| `test/integration/breaker-api.test.ts` | events, wake-ups, the API, the CLI, tenants | SQLite, PGlite, PostgreSQL; the API and CLI on SQLite |
| `test/integration/breaker-metrics.test.ts` | the metrics, the state they show against the API and the CLI, turning off an open breaker | SQLite, PGlite, PostgreSQL |
| `test/integration/breaker-limits.test.ts` | refused input through the API and the CLI, the per-tenant limit, the limit under concurrent connections | SQLite, PGlite, PostgreSQL |
| `test/integration/breaker-races.test.ts` | races between connections | PostgreSQL only |

The PostgreSQL runs need `CONVEYOR_TEST_DATABASE_URL`. Each race test fails when the lock it is
about is removed:

| Race | Holds because of |
| --- | --- |
| failures on six connections at once: no count lost, one open | the state row `FOR UPDATE` |
| the first failures with no state row yet (after an import) | the row inserted (`ON CONFLICT DO NOTHING`), then locked |
| two probe successes at once: one close | the state row `FOR UPDATE` |
| half-open: never more than `probes` jobs handed out across connections | the queue's advisory lock taken exclusively by claims |
| a probe failure racing the closing probe: one event, and the state it says | the state row `FOR UPDATE` |
| a probe failure racing a reset: events the states allow, and the state they lead to | the state row `FOR UPDATE` |
| many connections turning breakers on at once: never past the limit (in `breaker-limits.test.ts`) | the tenant's row `FOR UPDATE` |

## Left out

- Counting lease expirations.
- Breakers per job name or per dependency. A breaker is per queue, so dependencies that fail on
  their own belong in separate queues.
- Classifying errors beyond unrecoverable.
- A gradual ramp-up after closing. Every waiting job is released at once; a concurrency limit
  softens that.
- Triggers based on consecutive failures or on slow calls.
- Refusing enqueues while the breaker is open.
- Per-tenant values of the breaker limit. `CONVEYOR_BREAKER_MAX_QUEUES` is one number for every
  tenant, unlike the tenant quotas.
