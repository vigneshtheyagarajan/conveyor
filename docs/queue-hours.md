# Queue hours

What exists, on SQLite and PostgreSQL alike: claims keep to a queue's hours; workers whose queues
are all closed sleep until the first opens; the HTTP API and the CLI set, show, clear and preview
hours; a change of hours that opens or closes a queue records `queue.opened` or `queue.closed`; the
`conveyor_queue_hours_open` gauge shows each queue's state; hours move with an export and an import.
What is not there is listed under [Left out](#left-out).

A queue today is running or paused. Queue hours add a third control: a queue that hands out jobs
only during **weekly active hours** in an IANA time zone, and never during **blackouts** (one-off
closures). Outside them the queue is *closed*: its jobs stay where they are (waiting, delayed,
blocked), nothing fails, nothing is moved or rescheduled, and enqueueing goes on as usual. Jobs
already running when a queue closes run to the end.

## Describing hours

Hours are one JSON document per queue, a queue setting next to `paused` and `concurrency`:

```json
{
  "timezone": "Europe/London",
  "weekly": [
    { "days": ["mon", "tue", "wed", "thu", "fri"], "from": "09:00", "to": "17:30" },
    { "days": ["sat"], "from": "22:00", "to": "06:00" }
  ],
  "blackouts": [
    { "start": "2026-12-24T12:00:00Z", "end": "2026-12-29T09:00:00Z", "label": "Christmas" }
  ]
}
```

- **Open** = inside any weekly range (their union) **and** outside every blackout. Every span is
  half-open: a range from 09:00 to 17:30 is open at 09:00:00.000 and closed at 17:30:00.000.
- **`weekly`**: ranges of wall-clock time. `from` is `HH:MM` (00:00-23:59), `to` is `HH:MM` or
  `24:00`. A `to` at or before `from` ends on the next day, and the range belongs to the day it
  **starts**: `{"days": ["sat"], "from": "22:00", "to": "06:00"}` is Saturday 22:00 to Sunday 06:00
  (and Friday night isn't part of it). `from` equal to `to` is refused: it could mean empty or a
  whole day, so a whole day is written `00:00`-`24:00`. Ranges may overlap or touch; they are
  joined. Minute precision only.
- **`weekly` left out (or null)**: open all week; only blackouts close the queue. An empty list is
  refused: it would mean "never open", which is what pausing is for, and it is more likely a bug
  than an intent.
- **`timezone`**: required whenever there are weekly ranges. No silent default: a queue that opens
  at 09:00 UTC instead of 09:00 in Sydney is worse than a 400. Any name `Intl` accepts is taken and
  stored **as given** (so `US/Eastern` stays `US/Eastern`; ICU's canonical names surprise people,
  `EST` becomes `America/Panama`), except UTC offsets such as `+01:00`, which `Intl` also accepts
  but which are not IANA zones and have no daylight saving.
- **`blackouts`**: **absolute instants**, `[start, end)`, given as ms since the epoch or as ISO 8601
  with `Z` or an explicit offset (`2026-12-24T18:00+01:00`); a local time without an offset is
  refused. They are one-off, so the unambiguous form is the safe one: there is no "which 01:30?"
  question. Stored as ms, sorted by start. Overlapping and touching blackouts are joined. A
  blackout covers the queue whatever the weekly ranges say, and an optional `label` says why.
- **Writing replaces the whole document** (`hours: {...}`); `hours: null` removes it. On every
  write, blackouts that have already ended are **dropped**, so sending back what was read never
  fails on a blackout that ended in between, and old ones don't count against the limit. Hours
  that close nothing after that (no weekly ranges, no blackouts left) are stored as none (null).
- Hours are checked when they are written, and not again when another setting of the queue
  changes: a pause never fails because of a time zone the runtime no longer knows.

### Limits

| Limit | Value | Why |
| --- | --- | --- |
| Weekly ranges | 50 | Each lists any number of days; 50 is several times any real schedule |
| Blackouts not yet ended | 100 | Evaluated on every claim decision (linear scan) |
| Blackout label | 100 characters, no control characters | For people to read (and PostgreSQL text can't hold NUL) |
| Time zone name | 64 characters | The longest IANA name is about 30 |
| Blackout instants | 1970-01-01 to 9999-12-31T23:59:59.999Z | The range of `runAt` (`MAX_RUN_AT`) |
| The document as stored | 64 KiB | A backstop for the row every claim reads |

At every other limit, with labels of 3-byte characters, the document is 40 KB (a unit test builds
it); only labels that JSON has to escape (6 bytes a character) can reach the 64 KiB backstop. The
example above is 186 bytes.

## Daylight saving and midnight

Weekly ranges are wall-clock times, so office hours stay 09:00-17:30 on both sides of a change.
Each occurrence of a range becomes **one unbroken span of real time**, whose ends follow one rule:

> A boundary is the **first instant at which the local clock reads that time or later** on that date.

| When | Example (Europe/London, 2026) | Result |
| --- | --- | --- |
| A boundary in the skipped hour (clocks go forward) | 29 March, 01:00 GMT → 02:00 BST; a range from 01:30 | Opens at the jump, 01:00Z (02:00 BST) |
| A range wholly inside the skipped hour | Sunday 01:15-01:45 | Doesn't open that day; opens again the next Sunday |
| A range across the forward change | Sunday 00:30-03:00 | Open 1h30 of real time (00:30Z to 02:00Z) |
| A boundary in the repeated hour (clocks go back) | 25 October, 02:00 BST → 01:00 GMT; a range to 01:30 | Closes at the **first** 01:30 (00:30Z) and does **not** reopen when the clock reads 01:00-01:30 again |
| A range across the backward change | Sunday 00:30-03:00 | Open 3h30 of real time, through both 01:00-02:00s |
| Overnight through a change | Saturday 22:00-06:00 | 7 h in March, 9 h in October |

This is the rule fixed-time cron schedules already follow ("a skipped time runs at the jump; a
repeated time runs the first time"), so Conveyor has one answer to "which 01:30". The alternative,
"open whenever the wall clock reads inside a range", was rejected: a range ending at 01:30 on the
October Sunday would close at the first 01:30 and reopen for half an hour at the second, which
nobody asks for, and "when does it next open" would have gaps that depend on how the question is
asked.

Midnight needs no special case: an overnight range is one span starting on its day, and zones
whose changes happen *at* midnight (America/Santiago: 00:00 doesn't exist one day in September,
and 23:00-00:00 happens twice one day in April) follow the same rule. Besides hand-worked cases
for both 2026 London changes, `test/unit/hours.test.ts` checks random hours in ten zone/change
pairs (both 2026 changes in London, New York and Santiago; Sydney; Lord Howe's half-hour change;
Kolkata's +05:30 with no changes; Chatham's +12:45) against a brute-force reference that reads the
wall clock from `Intl` minute by minute and does no offset arithmetic of its own. Swapping the
rule's "first occurrence" for the last, or dropping the search for the jump, fails both.

The fast path assumes a zone's offset doesn't change twice within 52 hours. A scan of all 418
zones of tz 2025b from 1970 to 2040 found no two changes within 72 hours; the days a zone does
change its offset take a slow, exact path.

Time zone rules come from the runtime's ICU (Node 22.21 ships tz 2025b). Processes running
different Node versions can disagree about a zone whose rules changed between their tz releases:
run the same Node everywhere, as for cron schedules.

## How hours combine with the other controls

A waiting job is claimed only if its queue passes **every** gate, in this order: not paused, open
by its hours, below its concurrency limit, and (per process) a rate-limit token. Hours gate the
*start* of jobs; no gate acts on jobs already running. On SQLite, PGlite and a PostgreSQL server,
`test/integration/queue-hours-api.test.ts` checks promotion, the reaper, running jobs, concurrency
and rate limits next to hours, and `queue-hours-pg.test.ts` the pause. Schedules, flows and queue
lag are not tested with hours: they don't look at them.

| Control | With hours |
| --- | --- |
| **Pause** | Checked first. A paused queue is closed whatever its hours (and its hours aren't looked at); resuming during closed hours leaves it closed until it opens. Hours never set or clear `paused`. |
| **Concurrency** | A closed queue takes no slot. Jobs started before a close keep running and keep counting against the limit. At an opening, waiting jobs go out in their usual order (priority, then run time), no more at once than the limit. |
| **Rate limit** (per process) | The broker leaves a closed queue out *before* asking for its token, so a closed queue takes none. Its bucket fills while it is closed, so at an opening each process may start up to `rateLimitMax` jobs at once: the burst the setting already allows, not more. |
| **Run times, retries, backoff** | Unchanged. A delayed or retrying job is promoted when due, closed or not, and waits as `waiting` until the queue opens. |
| **Leases, heartbeats, the reaper** | Unchanged. A job running at the close keeps its lease, heartbeats and completes normally; a lease that expires during closed hours is ended by the reaper as usual (a failed attempt), and the retry waits for the opening. |
| **Enqueue, schedules, unique keys, dependencies, flows** | Unchanged. Enqueueing into a closed queue is accepted (queueing during closed hours is the point); cron schedules fire as usual; a flow whose next job is in a closed queue simply takes longer. |
| **Queue lag** | `oldestWaitingAt` keeps growing while the queue is closed, by design. Alert on lag only while the queue is open: the queue view's `open` and the `conveyor_queue_hours_open` gauge say when. |

A job that must not *run* past the close needs a `timeoutMs`; stopping running jobs at a close is
left out.

## Setting and reading hours

**Library.** `Conveyor.updateQueue(name, { hours })` sets them (`null` removes them) with the other
queue settings, in the store's one `updateQueue` transaction under the queue's lock.
`Conveyor.queueHours(name)` shows them with the current state, `clearQueueHours(name)` removes them,
and `previewQueueHours(name, { from, count })` lists the coming openings and closings.
`QueueSettings.hours` is the stored document (null for none). Every change is audited as
`queue.update` (who, which queue, when, the request id); the audit log has no column for what
changed, so the hours before and after are not in it.

**HTTP API.** Times are ms since the epoch, as in the rest of the queue view.

| Method | Path | Scope | What |
| --- | --- | --- | --- |
| PUT | `/v1/queues/:name` | admin | `{"hours": {...}}` replaces the hours (`null` removes them), with any other settings in the same body. A document that doesn't check out is a 400 naming the problem; nothing is changed |
| GET | `/v1/queues`, `/v1/queues/:name` | jobs:read | The queue view: `hours`, and `open`, `closedBy` (`paused`, `hours`, `blackout` or null), `opensAt`, `closesAt` |
| GET | `/v1/queues/:name/hours` | jobs:read | `{queue, hours, paused, at, open, closedBy, opensAt, closesAt}` |
| DELETE | `/v1/queues/:name/hours` | admin | Removes them; answers as GET |
| GET | `/v1/queues/:name/hours/preview?from=&count=` | jobs:read | The next `count` openings and closings after `from` |

`open`, `closedBy`, `opensAt` and `closesAt` are worked out from the clock each time they are read
(paused first, then `hoursAt`) and never stored: nothing is written when a queue opens or closes.
`opensAt` is null when the queue is open, paused, or has no known opening; `closesAt` is null when
it is closed, or when its hours never close it.

The preview answers `{queue, timezone, paused, from, open, changes}`, each change
`{at, iso, open}` (an opening when `open` is true). `count` is 1 to 20, 5 by default; anything
else is a 400, as is a `from` that isn't whole ms or ISO 8601 with `Z` or an offset (default: now).
It follows the hours only (`paused` says whether the queue is paused now), in the hours' time
zone, and stops early when the hours stop changing (a queue without hours: none).

**CLI.** Each command prints JSON and takes `--tenant` (default `default`):

```bash
conveyor queue-hours <queue>                      # the hours and the state now
conveyor queue-hours-set <queue> <file.json | ->  # from a JSON document (- reads stdin)
conveyor queue-hours-set <queue> --tz Europe/London --weekly mon-fri@09:00-17:30 \
    --weekly sat@22:00-06:00 --blackout 2026-12-24T12:00Z/2026-12-29T09:00Z/Christmas
conveyor queue-hours-clear <queue>
conveyor queue-hours-preview <queue> [--from time] [--count n]
```

`--weekly days@from-to` takes a list of days (`mon,wed`), a range (`mon-fri`; `fri-mon` wraps round
the weekend) or both; `--blackout start/end[/label]` takes instants as blackouts do. Either form
replaces the hours as a whole; the file and the flags can't be combined.

Tenants are kept apart: a tenant's hours, views, previews, gauge samples and events are its own,
and another tenant's queue of the same name is unaffected.

## Claims

**Decided in JavaScript, not SQL,** by the one pure function `hoursAt(hours, now)`
(`src/core/hours.ts`): open with `closesAt`, or closed with a `reason` (`hours` or `blackout`) and
`opensAt`. SQLite has no time zone database, and PostgreSQL's (`AT TIME ZONE`) is a different copy
of tzdata than Node's ICU: two backends, two answers around a rule change. With one function, every
process gives the same answer for the same hours and time, on both backends. The time is the claim's
`now`: the claiming process's clock, the same `now` that decides `run_at <= now`.

**Where it is checked.** Both stores decide with `openByStoredHours` (`src/storage/shared.ts`),
after the pause and before the concurrency limit:

- **SQLite**: in `hasRoom`, in the claim's look before the write lock and again inside
  `BEGIN IMMEDIATE`. It reads the same row as before (`SELECT paused, concurrency, hours`): one
  statement, as before hours.
- **PostgreSQL**: the look without a transaction also returns, in the same statement, the stored
  hours of the requested queues that have hours and aren't paused (`json_object_agg`, NULL when
  none has). Closed queues are left out there; if none is left, the claim ends without a
  transaction. Then, under each queue's advisory lock, the settings read the claim already made
  also reads `hours`, and a closed queue joins the paused and full ones. `updateQueue` takes the
  same lock **exclusively**, so a change of hours is as strict as a pause: a change landing between
  the look and the lock is seen by the claim, and once `updateQueue` has returned no claim that saw
  the old hours can commit. One gap: the look's `due` is one answer for all the requested queues,
  so a claim on a closed queue with a backlog next to an open, empty one still opens a transaction
  that finds nothing (the broker leaves closed queues out first, which makes this rare).

**The broker looks first.** `Broker.claim` reads each requested queue's settings on every claim
anyway (for its rate limit). For a queue that isn't paused and has hours it evaluates `hoursAt`,
and leaves a closed queue out before asking for its token. When every requested queue is closed by
its hours it doesn't call the store at all and calls `onClosed(opensAt)` (the third argument,
`ClaimOptions`) with the earliest opening. The store still decides under its lock.

**Unreadable stored hours close their queue** (fail closed): the broker logs "queue hours can't be
read; the queue is closed until they are set again" and serves the other queues, and the stores
treat the queue as closed. An enqueue into such a queue fails (it reads the queue's settings);
setting the hours again repairs it.

**The guarantee**: no claim whose `now` is outside the hours succeeds. A claim that decided at
17:29:59.999 may commit a few milliseconds after 17:30, or later if it waited on a lock (bounded by
the statement timeout), and that job then runs past the close like any job started before it.
Hosts must keep their clocks in sync (NTP), as for leases and run times: a host 2 s fast opens a
queue 2 s early.

## How workers find out the next opening

Nothing is written when a queue opens, so no NOTIFY fires for it. A worker's claim that finds every
one of its queues closed by their hours gets the earliest opening (`onClosed`), and the worker
sleeps `min(maxPollMs, opensAt - now)` plus a random 0-250 ms (`OPENING_JITTER_MS`; tests set
`WorkerOptions.random`), straight away instead of backing off from `pollMs`. The jitter keeps every
loop of every worker from claiming in the same millisecond at the opening. Wake-ups (in-process
events, PostgreSQL's NOTIFY) still cut a sleep short; on PostgreSQL `updateQueue` sends one for a
queue that isn't paused, so removing a blackout wakes idle workers at once.

Capped by `maxPollMs` (5 s by default), a worker whose queues are closed for the night still looks
every `maxPollMs`: it saves the fast polls of the backoff, wakes on the opening, and sees a change of
hours made by another process within `maxPollMs`. A larger `maxPollMs` polls less while closed, and
also backs off further on open but empty queues. If any polled queue is open (even empty), paused
or out of tokens, the worker keeps its usual backoff and serves the open queues at once.

## Events

`queue.opened` and `queue.closed` are recorded **when a change of a queue's hours opens or closes
it at that moment**: `updateQueue` (and so `PUT /v1/queues/:name`, `DELETE .../hours`, the CLI)
compares the state by `hoursAt` at the change's time before and after, and records the event in the
change's own transaction, like `queue.paused`. For example: hours set outside their ranges, or a
blackout added over now, record `queue.closed`; removing the hours of a closed queue, or ending a
blackout early, records `queue.opened`. A change that leaves the state as it was records nothing,
nor does a change of other settings.

**The clock crossing a boundary records nothing**: at 09:00 the queue opens for claims, and no
event is written. Recording those exactly once, however many processes run maintenance, needs
stored state (which opening was last announced) or an index on the event log: a migration, left
out.

Each event has the queue, the tenant and `reason`: `hours` (outside the weekly ranges) or
`blackout`. For `queue.closed` it is what closes the queue now; for `queue.opened`, what had kept it
closed. In the event log the row has the queue, `data` `{"queue", "reason"}` and the ordering key
`queue:<name>`; on the `EventBus` the listener gets `(queue, tenantId, reason)`. They are the
queue's tenant's only. Pausing keeps its own events: an update that pauses and changes hours
records `queue.paused`, then the hours event.

They are in the event stream (`GET /v1/events?types=queue.opened,queue.closed`, or `queue.*`) and
the in-process bus. Like `queue.paused` and `queue.resumed`, they are **not delivered to
webhooks**, which get job events and flow verdicts only: a webhook that names one is refused, and
one subscribed to `*` doesn't get them.

## The metric

`conveyor_queue_hours_open{queue}` is a gauge in each tenant's `/metrics`: 1 when a queue's hours
have it open, 0 when they have it closed, worked out with `hoursAt` at scrape time and never
stored. Only queues with hours have a sample; a tenant sees only its own queues. It follows the
hours only: a paused queue whose hours are open shows 1. It is read with the queue depth gauge
(`conveyor_queue_jobs`), from the same list of the tenant's queues, so it adds no query.

## Storage, export and import

**One nullable column, `queues.hours`**: JSON text written by `queueHoursText` (fixed field order,
so equal hours store equal text on both backends; migration 13). A column, not a table: the claim
reads the queue's row anyway, so it costs no extra statement, join or lock. It is written only by
`updateQueue`, like every queue setting.

It travels with `conveyor export` (SQLite) and `conveyor import` (PostgreSQL), every tenant's, as the
same text; claims on the restored database keep to it. An export of schema version 12, made before
hours, still imports: its queues have none (`IMPORTABLE_OLDER_EXPORTS` in `src/storage/transfer.ts`;
older versions are refused as before). The transfer only goes from SQLite to PostgreSQL.

## What a claim costs

**A queue without hours**: the same statements as before hours, and no time zone work (no `Intl`
call). Measured by counting every statement run (SQLite: each one executed; PGlite: each sent;
the server: each sent by `pg`, confirmed against its own statement log); the counts are pinned by
`test/integration/queue-hours-pg.test.ts`:

| A claim on a queue without hours | SQLite | PGlite | PostgreSQL server |
| --- | --- | --- | --- |
| Taking a job (`Broker.claim`) | 11 | 8 | 8 |
| Taking a job, with a concurrency limit | 13 | 8 | 8 |
| Finding the queue empty (`store.claimNext`) | 2 | 1 | 1 |

Its settings read has one more column, NULL; the decision is one null check (`hoursAt(null, t)`
about 0.1 µs). The migration added the column without rewriting any row.

**A queue with hours**: open, the same statements as without; closed, `Broker.claim` ends after
reading the settings (1 statement on SQLite, no transaction), and on PostgreSQL the store's claim
ends at its look (1 statement). Working out the state takes 6-8 µs once warm (about 22 µs in a week
with a daylight-saving change; 100-150 µs the first time a zone is seen), against a claim of about
300 µs on SQLite and 7.5 ms on PostgreSQL; it is done in the broker and again in the store.

## Left out

- **Events when the clock crosses a boundary** (see [Events](#events)): they need a migration.
- **Webhooks for queue events**: none of `queue.paused`, `queue.resumed`, `queue.opened`,
  `queue.closed` is delivered to webhooks.
- **The hours before and after in the audit log**: it records that a queue was updated, not how.
- **`Retry-After` on `POST /v1/leases`**: an HTTP worker whose queues are closed gets the usual 204
  and polls.
- **A memo of each queue's state until its next change**, which would spare the per-claim
  evaluation above; and a throughput benchmark with hours.
- **Race tests across connections** for a change of hours against claims on a PostgreSQL server
  (the change between the look and the lock is tested, one connection at a time).
- **Stopping or pausing running jobs at the close** ("drain by 17:30", a hard stop that aborts
  handlers). Hours gate starts only; use `timeoutMs`.
- **Calendars**: recurring exceptions (public holidays, "the first Monday"), RRULEs, per-date
  overrides. Blackouts cover one-offs; a holiday calendar can be fed in as blackouts.
- **Blackouts in local time** (`"2026-12-24T18:00"` in the queue's zone). Absolute instants only;
  give an offset.
- **Enqueue-time behaviour**: refusing enqueues while closed, or setting `run_at` to the opening.
  Jobs keep their run times, which keeps lag honest.
- **Different limits per window** (a lower concurrency at night), hours per job, per tenant, or on
  schedules.
- **Editing one blackout at a time.** The document is replaced whole; two admins editing at once
  get last-writer-wins (each write is atomic and checked).
- **A database CHECK on the JSON.** Like `payload` and `backoff`, it is checked by the code that
  writes it; a row that doesn't read back closes its queue (above).
- **An export from PostgreSQL, or an import into SQLite.**

## Where it lives

`src/core/hours.ts` (the document, its checks and limits, `hoursAt`, `hoursChanges`); the claim in
`src/storage/sqlite-store.ts`, `src/storage/postgres/postgres-store.ts` and `src/storage/shared.ts`
(which also decides the events); `src/broker/broker.ts` and `src/worker/worker.ts`;
`src/core/conveyor.ts`, `src/api/handlers/queues.ts` and `src/cli/index.ts`;
`src/metrics/conveyor-metrics.ts`; `src/storage/transfer.ts`. Tests: `test/unit/hours.test.ts` and
`test/integration/queue-hours-{storage,claim,pg,api,events}.test.ts`.

## Decisions made where the brief left room

- Hours gate claims only: running jobs are never touched, and enqueueing isn't refused (except into
  a queue whose stored hours can't be read, above).
- Boundaries follow the first-instant rule above (the cron rule), not "wall clock inside a range".
- A range that ends at or before its start runs past midnight and belongs to its start day;
  `from` = `to` is refused; `24:00` is allowed as an end.
- `timezone` is required with weekly ranges (no UTC default); offsets are refused; names are stored
  as given.
- Blackouts are absolute instants (ms or ISO 8601 with an offset), dropped once ended, capped at
  100; labels are at most 100 characters.
- An empty `weekly` list is refused (pause instead); no weekly ranges means open all week.
- One JSON column on `queues`, replaced whole, evaluated in JavaScript on both backends.
- A paused queue is closed whatever its hours, and hours never change `paused`.
- The claiming process's clock decides, as it does for run times.
