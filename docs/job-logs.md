# Job logs (design note)

A handler can write log lines while its job runs. They are stored against the job and the attempt
that wrote them, so that a failed job has something to read. This note is the design. What exists:
the types (`src/core/job-logs.ts`), the settings, the schema (versions 13 to 16, see
[upgrading.md](upgrading.md)), and the store on both backends: `appendJobLogs`, `listJobLogs`,
`listJobLogAttempts`, `jobLogSummary`, `pruneJobLogs` and `jobLogUsage` on `TenantStore`, the same
behaviour on SQLite, PGlite and PostgreSQL (one contract, `test/integration/job-log-contract.ts`).
Export and import carry the logs. Handlers write with `ctx.log` (see
[Writing from a handler](#writing-from-a-handler)), in process or in a worker over HTTP (see
[Writing from an HTTP worker](#writing-from-an-http-worker)). The API and the CLI read them (see
[Reading over HTTP](#reading-over-http) and [From the command line](#from-the-command-line)), and
retention can remove old lines before their jobs go (see [Retention](#retention)). What each of
these costs, and what bounds it, is in [Costs and bounds](#costs-and-bounds).

## A line

| Part | What |
| --- | --- |
| `level` | `debug`, `info`, `warn` or `error` |
| `message` | text. NUL becomes U+FFFD, as in error texts, because PostgreSQL can't store it |
| `fields` | optional, at most 16: a name (a letter or `_`, then letters, digits, `_ . -`; 64 characters at most) and a scalar (string, finite number, boolean, null). Stored as JSON; none is `null` |
| `at` | when the handler wrote it (ms) |

A malformed line (unknown level, a nested field, too many fields...) is a `ValidationError`, and
nothing of its append is stored. An append carries at most 1000 lines.

A line's **size** is the UTF-8 bytes of its message, plus those of its fields as JSON, plus 64
for the row itself (`JOB_LOG_LINE_OVERHEAD_BYTES`), so that a flood of empty lines fills the caps
too. The statement that stores a line computes its size from the text it stores, and keeps it in
`job_logs.bytes`. `jobLogSize()` is the same calculation in TypeScript.

## Order

Each job's lines are numbered by `seq` (1, 2, 3...) in the order they were stored, across all its
attempts. The statement that stores a line gives it the next number: one past the lines the
job's attempts have stored, from their counters, which retention keeps, so numbers go on after
pruned lines. `at` is shown, not sorted on:
clocks of different workers disagree, and a line's place should not depend on them. A dropped
line takes no number, so the numbers have no gaps.

`listJobLogs(jobId, { after, limit, attempt, minLevel, maxBytes })` reads by `seq`: `after` is
the cursor (the last `seq` seen; `nextCursor` of the page, `null` on the last one), `limit` is 100
by default and 500 at most, `attempt` keeps one attempt's lines, `minLevel` keeps that level and
those above. The cursor is a `seq`, so paging inside a filter skips what the filter leaves out.

A page is also held to a **byte budget**, `maxBytes` (1 MiB by default; `Conveyor.jobLogs`, and so
the route and the CLI, pass `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES`, or less if the caller asks for
less). The page stops before the line that would take it past the budget, with a cursor to go on
from; its first line always comes, even one larger than the budget, so paging never gets stuck.
This is one statement: it reads the keys and sizes of at most `limit + 1` lines first (a window sum
of their sizes), then only the lines that fit, with the number it found (more found than kept:
there is more). The line limit itself is applied in code (`jobLogPageOf`), so the statement reads
at most one line more than the page: PostgreSQL 16.15 ignores a `row_number() <= n` condition next
to a running sum, which the contract caught on a real server. On PostgreSQL a long message stays in TOAST for that first part; on SQLite,
reading a row's size goes through its overflow pages, so the first part costs up to `limit + 1`
lines' reads there.

## Jobs and attempts

Lines are appended only with the job's current lease: the job must be `active` and hold the
caller's lease token, or nothing is stored and the call returns `undefined` (like `extendLease`).
A worker whose lease was lost (reaped, cancelled, claimed again) can't write into someone else's
attempt.

An **attempt** is one lease. Its first append creates its row in `job_log_attempts`, identified by
a SHA-256 of the lease token (`lease_key`; the token itself, a credential of the running attempt,
stays out of the log). Later appends with the same lease find that row. The log numbers attempts
with the job's own count (`job.attempts`) as long as that only goes up. A manual retry of a dead or
cancelled job restarts the job's count at 0, so from then on the log uses one past its highest
number instead: a retried job's lines never mix with the earlier ones. Each attempt row also keeps
`jobAttempt` (the job's count at the time, as in its `claimed` history entry) and `startedAt`.
`listJobLogAttempts(jobId)` returns the attempts with their `lines`, `bytes` and `dropped`.

Lines belong to their job like `job_events` do: `job_logs` has no tenant column. Every statement
reaches the log through the job's row under the tenant condition, so another tenant's job is not
found, exactly like a missing one (the tenant contract has a case for each of the six methods,
on every backend). `job_log_attempts` carries its tenant (never empty, never
changed: a trigger) so that its bytes can be given back to the tenant after the job's row is gone.

## Bounded storage

Four caps, in bytes as a line is counted (settings, or a tenant's own: see "Per-tenant caps"; each
must be at least the one before it, and none can be turned off):

| Cap | Setting | Default |
| --- | --- | --- |
| one line | `CONVEYOR_JOB_LOG_MAX_LINE_BYTES` (256 to 1 MiB) | 8 KiB |
| one attempt | `CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES` | 1 MiB |
| one job, every attempt | `CONVEYOR_JOB_LOG_MAX_JOB_BYTES` | 4 MiB |
| one tenant, every job | `CONVEYOR_JOB_LOG_MAX_TENANT_BYTES` | 1 GiB |

**Past a cap, a line is dropped whole**: it is not stored, not cut, and the append doesn't fail.
It is counted in its attempt's `dropped`, so a reader can see that lines are missing. The next
line is checked on its own, so a smaller line after a dropped one can still fit. A truncated line
would look complete, and failing the append would turn a chatty handler into a failed job.

**The check is in the statement that stores the line.** The `INSERT` computes the line's size and
compares it with each cap, against the attempt's bytes, the sum of the job's attempts and the
tenant's usage (`job_log_usage`), in its `WHERE`. Triggers keep those counters: a stored line adds
its bytes to its attempt and its tenant, and a deleted attempt gives its bytes back. So the next
line, in the same append or in another connection or process, is checked against everything
stored before it. The store never reads the counters to decide in code. The caps are a parameter
of each append (the caller passes `jobLogCaps(config)`), so the store doesn't need the
configuration, and a lowered cap applies at once to what is already stored.

On SQLite the append runs in one `BEGIN IMMEDIATE` transaction, one `INSERT` per line, so the
decisions are made one after the other under the write lock. PostgreSQL makes the same decisions
in one `INSERT` for the whole append (see below). `test/integration/job-log-contract.ts` checks
every cap, and that the counters always equal the lines stored.

## Removal

Lines leave with their job, or before it by retention (below). `job_logs` and `job_log_attempts`
reference `jobs` with `ON DELETE CASCADE`, so whatever deletes a job (retention of completed and
cancelled jobs after `CONVEYOR_RETENTION_MS`, or SQL) deletes its log. The attempts' delete
trigger gives their bytes back to the tenant, unless pruning already did, which makes room for new
lines. Lines never change: a trigger refuses any `UPDATE` of `job_logs`. Nothing else deletes
single lines; doing so would leave the counters too high (the caps would be stricter than set,
never looser).

## Retention

`CONVEYOR_JOB_LOG_RETENTION_MS` (0 by default: lines live as long as their job) removes the lines
of a completed, dead, cancelled or expired job that long after it finished. The job stays, with its
history, result and error. Dead jobs are never deleted, so without this their logs would count
against the tenant cap forever.

**What pruning keeps.** The attempt rows, with every counter as written: lines, bytes, per level,
dropped. Each gets `pruned_at`, the time its lines were removed. Setting it gives the attempt's
bytes back to the tenant (a trigger, in the same statement), and a pruned attempt's later delete
gives nothing back twice. So:
- the tenant's usage is always the bytes of its unpruned attempts;
- the job cap counts unpruned attempts only;
- a pruned log reads as pruned. The routes' `pruned` and the summary tell when and what; an empty
  page alone would look like a job that never logged;
- line and attempt numbers go on after a retry. The next seq comes from the counters, not from the
  lines left (which would restart at 1 and break every follower's cursor). The next attempt comes
  from the attempt rows, which stay.

**How it runs.** Maintenance (`serve` and every worker, on the janitor's 60 s interval, only when
the setting is on) takes each active tenant in turn, through its own view, so every statement is
the tenant's (`TenantStore.pruneJobLogs`). A run is bounded, however many tenants there are:
- at most 10 batches a tenant, and at most 50 batches in the whole run, every tenant together
  (`MaintenanceOptions.jobLogPruneRunBatches`). The rest waits for the next run;
- round robin: the next run starts with the first tenant this one didn't get to. If every tenant
  had its turn, it starts one further, so no tenant is always first. A tenant whose turn the budget
  cut short doesn't go first again, so one tenant's backlog can't hold up the others;
- one run at a time per process: a run that comes due while the last one is still going (a slow
  database) is skipped, not started alongside it. Runs of different processes can overlap; their
  batches are safe together (see below), they just share the work.

A batch:
1. reads where the tenant's pruning stopped last: a watermark of finish time and job id, on its
   usage row;
2. looks at the next finished jobs in finish order (an index of a tenant's finished jobs by finish
   time, `idx_jobs_ended`), at most 500;
3. takes those with lines to prune while their lines add up to at most 10 000 (the first one
   always, whole). A job's lines go all at once, so a job is never half pruned;
4. marks their attempts pruned and deletes their lines, then moves the watermark past what it
   looked at, forward only.

Each run costs what it looks at, never a scan of everything finished before. A job that finishes
again after a retry has a later finish time, so the watermark reaches it again.

**No race with a retry or an append.** A job's lines are pruned only while it is finished, and
"finished before the cutoff" is decided with the job locked:
- **SQLite:** the whole batch is one `BEGIN IMMEDIATE` transaction, under the write lock.
- **PostgreSQL:** the batch locks the jobs it picks `FOR NO KEY UPDATE`, and PostgreSQL re-checks
  their state and finish time on the latest row. A retry that committed first has made the job
  unfinished (state `waiting` or `blocked`, no finish time), so the batch leaves it out. A retry
  that comes later waits for the batch, and its new attempt's lines are stored after it. The
  attempts pruned are those of the finished runs: no attempt can start while the row is locked
  and the job finished.
- **Appends:** only a running job's lease holder appends, and a running job is not finished, so
  pruning and appending never touch the same job.
- **Lock order:** the same as appends everywhere: the jobs' rows, then the tenant's usage row
  (the trigger, and the watermark). A retention delete of jobs (`deleteFinishedBefore`) skips
  rows a batch holds.

The finished-state condition and the finish-time condition both exclude a retried job, because a
retry clears the finish time. Removing either alone is caught by nothing: the other still holds.

**Checked by.** `test/integration/job-log-prune-races.test.ts` (a real server) runs four races:
- appends racing a prune of the same job while it completes;
- a prune racing a manual retry that claims and logs a new attempt;
- a prune racing the job's delete, in both orders;
- two prunes of one tenant.

Attempts' counters, the tenant's usage and lifetime totals, and line numbers stay exact in every
round. The watermark only moves forward. A new attempt's lines are never pruned, and an old attempt
is pruned whole or kept whole.

What each lock and check is, and what fails without it:
- **The watermark's forward-only update:** the two-prunes race fails (the watermark went back).
- **The prune's row lock:** the races don't show it. For a prune to take a new attempt, the retry,
  the claim and the new attempt's first append must all land between the prune's read and its
  marking, and in 30 rounds they never did, even with the prune's statements slowed to 15 ms each.
  So `job-logs.test.ts` has a fixed-order test that pauses the prune after it has picked the job
  and then retries, claims and appends. With the lock the retry waits; without it the new attempt
  is pruned with the old one, and the test fails.
- **What the lock isn't needed for:**
  - Two prunes give the same bytes back once anyway: the marking `UPDATE` repeats
    `pruned_at IS NULL`, and PostgreSQL re-checks it on the row it waited for.
  - A prune and a delete can't double-count either: an attempt row is either marked (and its
    delete then gives nothing back: the delete trigger's `WHEN pruned_at IS NULL`) or deleted
    (nothing to mark).
  - Appends can't meet a prune: a job is only appended to while running, and a run's last line
    commits before its end. That is the append's own lock, tested in `job-log-races.test.ts`.
- **The delete trigger's condition** fails the contract's "deleting a pruned job gives the tenant
  nothing back a second time" without it, deterministically. The race file's run budget went to
  the locks.

## Per-tenant caps

Each tenant can have its own caps: `tenants.job_log_max_line_bytes`, `_attempt_bytes`,
`_job_bytes` and `_tenant_bytes` (migration 16). NULL means the server's setting
(`CONVEYOR_JOB_LOG_MAX_*_BYTES`), so one tenant can have a smaller or a larger limit than another.
- **Where they are read:** by the statement that stores the lines, the same `INSERT` as before. It
  takes `COALESCE(tenant's cap, the cap the caller gave)` for each cap. The caller gives the
  server's settings (`Broker.appendLogs`).
- **Concurrency:** nothing else changed. The tenant cap's counter is still locked by one append at
  a time, so two writers can't both take a tenant's last room. `job-log-races.test.ts` has that
  race with the cap set on the tenant, not passed; with the tenant's cap left out of the `INSERT`,
  24 lines went in where 10 fit.
- **A change** applies to every statement that starts after it commits. An append already running
  finishes under the caps it read.
- **The writer:** a worker cuts long messages to the tenant's own line cap. `Broker.jobLogCaps()`
  reads the tenant's caps, cached for 2 s (the server's settings if the read fails). The store still
  decides every line itself.
- **Setting them:** system tokens (`PATCH /v1/tenants/:id` with `jobLogCaps`, or at `POST
  /v1/tenants`) and the CLI (`conveyor tenants log-caps`), as for quotas.
  - Each cap is a whole number or null: the line cap from 256 to 1 MiB, the others from 1.
  - Among those set, each must be at least the one before it (line, attempt, job, tenant), the same
    rule as the settings. The check runs in the store's transaction against the caps kept, so a
    PATCH of one cap can't break the order with another.
  - A change writes an audit entry (`tenant.log_caps`) and records a `tenant.log_caps` event, with
    the caps before and after, in the same transaction, and only if a cap changed. The event is on
    the tenant's event stream and in the event log, not sent to webhooks (they take job and flow
    events).
  - A `PATCH` that also changes status or quotas applies the caps first, in their own transaction.
    A refused cap leaves everything as it was.
  - The statements go through the tenant's own view (its `tenants` row, bound to it), so they need
    no new exemption in the SQL audit.

## Metrics

Each tenant's `/metrics` (its metrics token) has six job log series, with no label at all: no job,
attempt, queue or level. So the count is fixed: six per tenant scrape, whatever the tenant runs.
The series:
- `conveyor_job_log_lines` and `conveyor_job_log_bytes`: kept lines and their bytes (gauges);
- `conveyor_job_log_tenant_cap_bytes`: its own tenant cap or the server's (gauge);
- `conveyor_job_log_dropped_lines_total`, `conveyor_job_log_pruned_lines_total` and
  `conveyor_job_log_capped_jobs_total` (counters).

**What a scrape reads:** one row, the tenant's `job_log_usage`, plus its `tenants` row for the cap.
No line, and no attempt. The triggers keep it up to date:
- a stored line adds to `lines` and `bytes`;
- a pruned attempt moves its lines to `pruned_total`;
- a deleted attempt takes its kept lines away;
- a dropped count adds to `dropped_total`.

**Lifetime totals.** The three `_total` counters never go down, not even when jobs are deleted, so
they are proper Prometheus counters (`rate()` works). Export and import carry them.

**Capped jobs.** A job counts once, the first time one of its attempts has a line refused for a cap.
Attempts count those lines in `capped`, apart from lines their worker's writer dropped itself
(`dropped` counts both). Jobs that hit a cap before migration 16 aren't known (`capped` wasn't
kept), so the count starts there.

## From the command line

`conveyor logs <id>` reads through `Conveyor.jobLogs`, the same reads and the same `complete` and
`pruned` as `GET /v1/jobs/:id/logs`. The CLI works on the database directly, so it keeps the
cursor's position (a seq) itself instead of a signed cursor.
- Text output has one line per log line: time, level, `a<attempt>`, `#<seq>`, the message and its
  fields as `key=value`. A multi-line message has its other lines indented. Control characters are
  escaped, so a handler's text can't move the cursor or change colours.
- `--json` prints one JSON object per line (NDJSON), each as the route shows it, also while
  following: stable for scripts, and streamable. Notes, such as lines removed by retention, go to
  stderr in both modes.
- `--attempt`, `--min-level` and `--limit` (the first n lines) work as the route's filters, and are
  parsed by the same function: plain positive numbers (`2`, not `02` or ` 2`), levels exactly.

**Following** (`--follow`) prints what there is, then new lines as they come, and exits 0 by
itself once `complete` is true: the job finished, or, with `--attempt`, that attempt is over. How
it polls:
- **A page that says there is more** (full, or cut by the page's byte budget): ask again at once.
- **A page with lines:** wait 500 ms. A worker writes a run's lines every 250 ms at most (its flush
  delay), so asking more often finds nothing new, and half a second still reads as live.
- **An empty page:** the wait doubles, up to 5 s. A job that sits waiting, or a quiet one, costs
  one small indexed query every 5 s per follower, and the first line after a quiet spell shows up
  at most 5 s late.

Ctrl-C or SIGTERM stops following at once (exit 130, as for any command stopped by Ctrl-C). A job
deleted while followed is an error (exit 1). `conveyor logs-summary <id>` prints the summary,
readable or (`--json`) as the route returns it.


## PostgreSQL: concurrent appends

PostgreSQL runs transactions at the same time, so an append takes two locks, always in this
order, and then decides in a new statement, which sees everything committed before it got them:

1. **The job's row**, `FOR NO KEY UPDATE`, with the lease in the `WHERE` (`state = 'active' AND
   lease_token = $token`). Appends to one job take turns here: their seqs, the attempt's counter
   and the sum of the job's attempts are never read by two at once, and an append's lines get
   consecutive seqs. Everything that ends a lease changes or deletes that row, so it waits too:
   completion, failure, the reaper, cancel, release, a delete (retention, or SQL). If it commits
   first, PostgreSQL re-checks the `WHERE` on the row it waited for, finds the lease gone, and
   the append stores nothing (`undefined`). If the append got the row first, its lines are
   committed before the lease can end. So no line of a lease that ended is ever stored.
   `FOR NO KEY UPDATE` doesn't block the key-share locks that foreign keys take (history rows,
   dependency edges), but it does hold up a heartbeat for as long as an append runs. A refused
   append keeps the row locked until its transaction ends, right away. That is a PostgreSQL
   property: it keeps the lock on a row whose re-check failed. During that instant the promoter
   and claims, which skip locked rows, pass over the job until their next pass.
2. **The tenant's usage row** (`job_log_usage`): created if need be and locked with a no-op
   upsert, together with finding or starting the lease's attempt. The tenant cap is read and
   changed by one append at a time, so two appends to different jobs of one tenant can't both
   take its last room. One tenant's appends take turns here, for the length of one `INSERT`; other
   tenants have their own row.
3. **The `INSERT`** decides every line of the append. A recursive CTE starts from the counters
   (the attempt's bytes, the sum of the job's unpruned attempts, the tenant's usage, the lines the
   job's attempts have stored)
   and walks the lines in order. Each step reads its line from the parameter arrays by index,
   computes its size from its text, and adds it if it fits every cap. The rows it kept are
   inserted, and the dropped ones are added to the attempt's `dropped` in the same statement. The
   trigger then adds the stored lines to the attempt and the tenant, per statement (one `UPDATE`
   each, not one per line).

**Cost.** Three statements and a commit per append, whatever its size (at most 1000 lines, one
step of the walk each, with no join per step). The locks are held from the first statement to
the commit. Reads (`listJobLogs`, `listJobLogAttempts`) take no lock: one existence check and one
indexed query each.

**Deadlocks.** Appends take the job before the tenant's counter, and never a second job, so two
appends can't deadlock. A delete that cascades to several jobs' logs in one statement updates
their tenants' counters in the order it deletes them. Two such deletes (two retention passes at
once, each over several tenants' jobs) can therefore meet in opposite orders. PostgreSQL detects
that, and `Db.transaction` runs the loser again, as for any deadlock.

`test/integration/job-log-races.test.ts` (a real server) races many writers on one job, writers on
one tenant's jobs at its cap, and appends against completion, reap-and-reclaim and deletion. The
caps hold exactly, seqs have no gaps or repeats, one attempt per lease, and no line of an ended
lease is stored. `job-logs.test.ts` does the same in a fixed order: an append paused after each
lock while another connection completes, reaps, cancels or deletes the job, or appends to the
same tenant. Without the job's lock, four of the five races fail and so do the four fixed-order
lease tests. Without the usage lock, the tenant cap is passed (20 lines stored where 10 fit) and
the fixed-order tenant test fails.

## Export and import

`conveyor export` / `import` carry `job_logs`, `job_log_attempts` (with each attempt's dropped
count) and `job_log_usage`. The lines are imported before their counters. Inserting lines fires
the counting trigger, which then finds no counter rows and adds nothing. The counters then arrive
with their exported values (in the other order they would count twice, and the checksums would
fail). After the rows are in, the import checks that the counters add up: every line's size is
what its text makes, every line has its attempt, every attempt counts exactly its lines and bytes
and is of its job's tenant, and every tenant's usage is its attempts' bytes. A file that fails
this is refused and nothing is imported, even with checksums recomputed to match. A pruned
attempt must have no lines left, and its counters aren't checked against lines (there are none);
its bytes don't count in its tenant's usage. No line may be past the seq its job's attempts have
counted, because the next line is numbered from them. The metrics' counters (migration 16) must
fit too: a tenant's kept lines are exactly its unpruned attempts' lines; its lifetime dropped and
pruned totals and capped jobs are at least what its attempts still hold; no attempt has more capped
lines than dropped ones. Caps checked
against wrong counters would be wrong from then on. Dropped counts can't be checked against
anything, and are carried as they are.

**Each line is checked as an append checks it.** As the file is read, every `job_logs` row goes
through `checkJobLogLine`, the check every append makes (a known level, a string message, at most 16
scalar fields with valid names, a time in whole milliseconds), plus what an append never stores: a
message with NUL (appends store U+FFFD), and fields that aren't a JSON object with at least one
field (appends store none as `null`). A file with any other line is refused, naming the line, and
nothing is imported. So an import can't bring in a line that no append, in process or over HTTP,
would have taken. `test/integration/job-log-hostile-inputs.test.ts` feeds the same hostile lines to
the three.

## Writing from a handler

`ctx.log(message, fields?)` writes at `info`, and `ctx.log.debug` / `info` / `warn` / `error` at
their levels. A run's lines go through one `JobLogWriter` (`src/worker/job-log-writer.ts`):

- **`log` only puts the line in memory and returns.** It never waits for the store and never
  throws. Whatever it is given becomes a storable line. A message that isn't a string is turned
  into one. NUL becomes U+FFFD. Of the fields, at most 16 with valid names are kept. A value that
  isn't a scalar becomes its JSON text, and a non-finite number its `String()`. A message too
  long for the line cap is cut at a character boundary and marked ` [truncated]`, rather than
  losing the whole line. A line whose fields alone don't fit is dropped. It prints nothing:
  `ctx.logger` is still the worker's own output, and is not stored.
- **Batches: 100 lines, or 250 ms.** A write starts as soon as 100 lines wait, or once the oldest
  has waited 250 ms. A handler logging now and then sees its lines stored within a quarter of a
  second. A handler logging in a loop makes one write per 100 lines or more: on PostgreSQL, three
  statements holding the job's row and the tenant's counter, instead of three per line. One write
  at a time per run: lines that arrive meanwhile go in the next one, all together (at most 1000).
- **The end of the run.** When the handler returns, throws, or stops after a timeout or a
  shutdown, the worker writes what is left in one last write. Only then does it record the
  result, failure or release. Heartbeats go on during that write, so the lease is kept. The last
  write waits at most 5 s (`closeTimeoutMs`): a slow store delays recording the result by that
  much at most. Lines it didn't get to are lost. After that, `log` does nothing.
- **A lost lease** (the heartbeat, or a write, finds it gone): the writer drops what it holds and
  `log` does nothing from then on. The store would refuse those lines anyway (see "PostgreSQL:
  concurrent appends").
- **Memory: at most 1000 lines and 2 MiB per run**, waiting or being written. Past that, a line is
  dropped (counted) until a write makes room. With the default line cap, a run holds at most 2 MiB.
- **A handler that logs without end.** Once the store drops a line for lack of room (the attempt,
  job or tenant cap; the line cap can't be the reason, since lines are cut to fit it), the writer
  stops writing lines for the rest of the run and only counts them. So after the attempt cap (1 MiB
  by default, at most about 160 writes of 100 lines of 64 bytes and more) such a handler costs the
  database nothing more. It doesn't slow its own job: `log` is then a counter increment. Nor
  other tenants' jobs: each tenant has its own counter row. The price: a smaller line after a
  dropped one, which the store would still have taken, is dropped too.
- **A slow or failing store.** The handler isn't held up (`log` never waits). A write that fails
  is not retried: it may have committed, and a retry would store its lines twice. Its lines are
  counted as dropped. A failure is reported by the worker at `debug` level only, so nothing new
  is printed by default (heartbeats and the result would show a store that is down anyway).
  Lines held when the store is slow wait in memory within the bounds above; past them they are
  dropped and counted.

**Every line the handler wrote and that wasn't stored is in the attempt's `dropped` count**,
whatever the reason: dropped by the writer (memory, fields too large, after the attempt was full,
a failed write) or by the store's caps. The writer sends its own count with its next write
(`appendJobLogs`' `droppedBefore`), in the same transaction. So `stored + dropped` is what the
handler logged, except for lines lost when the lease was lost, or with writes that never
succeeded again. A write that failed after committing makes the count too high by its lines.

The worker's options (`WorkerOptions.jobLogs`: `batchLines`, `flushMs`, `maxLines`, `maxBytes`,
`closeTimeoutMs`, `batchBytes`) change these numbers. `batchBytes` is the most one write carries (at
least one line; by default `maxBytes`, so a write takes everything waiting). Functions run with
`threaded()` get their payload only, and have no log.

## Writing from an HTTP worker

**`POST /v1/jobs/:id/logs`** (scope `workers`, next to heartbeat and complete) stores lines of the
run holding the lease. The body is `{ "leaseToken", "lines": [{ "level", "message", "fields"?,
"at"? }], "droppedBefore"? }`:
- `at` is an ISO-8601 time; without it, the server's time. `droppedBefore` is the worker's own count
  of lines it didn't send (0 by default), added to the attempt's `dropped`, as `appendJobLogs`' is.
- Each line is checked as every append checks it (`checkJobLogLine`); a malformed one is `400`,
  naming it (`lines[3]: ...`), and nothing of the request is stored. At most 1000 lines a request,
  and the request body is held to the server's body limit (4 × `CONVEYOR_MAX_PAYLOAD_BYTES`, 1 MiB by
  default; `413` past it).
- It is `Broker.appendLogs`, the in-process worker's append: the same caps (the tenant's own where
  set), the same statement, the same dropped counts. The answer is `{ "attempt", "stored", "dropped" }`.
- A lost lease (another token, an ended attempt, a cancelled or reaped job) is `409 lease_lost`, and
  nothing is stored. A job that doesn't exist, or another tenant's (even with its lease token), is
  `404` with the same body as a missing one: the append reads the job only when it stored nothing,
  to tell the two apart, as complete does.
- `CONVEYOR_JOB_LOG_APPENDS_PER_SECOND` (200) requests a second per tenant per API process. Past it:
  `429 rate_limited` with `Retry-After`, and nothing is stored, so the same request can be sent again.

The lease (`POST /v1/leases`) now also returns `jobLogCaps` (the caps the job's lines are held to,
the tenant's own where set, so a worker can cut long messages to `maxLineBytes` rather than lose
them) and `tenantId`.

**`HttpLeaseSource`** (`src/worker/http-lease-source.ts`) makes a `Worker` take its jobs from a
server over HTTP: `new Worker(new HttpLeaseSource({ url, token }), { queues, handlers })`. The loop,
heartbeats, timeouts, shutdown and the handler's context are the in-process worker's (a `Worker`
takes a `Broker` or any `LeaseSource`). So is `ctx.log`: the same `JobLogWriter`, with the same
batching, memory bounds, truncation to the lease's line cap and dropped counts, writing with the
route above. What differs:
- a write carries at most `logBatchBytes` (256 KiB as lines are counted, by default), the rest
  follows at once, so a request stays well under a default server's 1 MiB body limit (JSON's
  quoting and escapes included, unless the text is mostly control characters);
- a `409` (or `404`) on a write is a lost lease: the writer drops what it holds, as in process;
- a `429` on a write is sent again after the server's `Retry-After`, at most twice and at most 2 s
  each. Lines logged meanwhile wait in memory (within the writer's bounds) and go in the next write.
  After that the write counts as failed: its lines are counted as dropped;
- dependencies (`ctx.dependencies()`, `ctx.dependency()`) come from `GET
  /v1/jobs/:id/dependencies`, so a token needs `jobs:read` as well as `workers` for handlers that
  read them.

## Reading over HTTP

Both routes need `jobs:read`, the scope that reads a job. Another tenant's job answers `404` with
the same body as a job that doesn't exist: every statement reaches the log through the job's row,
under the tenant condition.

**`GET /v1/jobs/:id/logs`** returns a page of lines by `seq`: `items` (`seq`, `attempt`, `level`,
`message`, `fields`, `at`), `nextCursor`, `complete`, `jobState` and `pruned`.
- `limit` is 100 by default; a larger one is taken as 500, like the other lists. The page also
  stops at `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES` (1 MiB) of lines, at least one line (see "Order").
- `attempt` keeps one attempt's lines. `minLevel` keeps that level and above.
- `attempt` and `limit` are plain positive whole numbers: `2`, not `02`, ` 2`, `2.0`, `1e2` or
  `0x2`; `minLevel` is a level exactly (`warn`, not `WARN`). Anything else is `400`, naming the
  parameter and what it got. The CLI's `--attempt`, `--limit` and `--min-level` go through the same
  parser (`parseJobLogFilters`), so both take and refuse the same text.
- Both routes together are limited to `CONVEYOR_JOB_LOG_READS_PER_SECOND` (50) requests a second
  per tenant per API process. Past it: `429` with `code: "rate_limited"`, `Retry-After` (whole
  seconds) and `retryAfterMs`, and nothing is read. A client following many jobs shares this.
- The cursor is signed like every list's (`src/api/cursor.ts`), and bound to the tenant, the job
  and the filters (`attempt`, `minLevel`; not `limit`). It holds a `seq`. A cursor of another job,
  another tenant or other filters, an edited one, or a bare number is `400`.

**Following a log.** `nextCursor` is always given: after the last line of the page, or, on an
empty page, where the request started. It is never null, because more lines can come while the
job runs, and the same cursor then brings only them. `complete` tells "nothing yet" from "nothing
more ever". It is true when this page is the last one (no line is left after it) and no line can
be added to what the request covers:
- without `attempt`: the job is finished (completed, dead or cancelled);
- with `attempt`: that, or the attempt is over. A later attempt has started, or it is the latest
  and the job isn't running. An attempt that hasn't started yet is not complete.

A client loops. Lines in the page: ask again at once with `nextCursor`. An empty page and
`complete: false` is nothing yet: wait (a second, say) and ask again. `complete: true` means
stop; it can come with the last lines, saving a request. Waiting jobs, delayed retries and blocked
jobs are not complete: they will run. The exception is a manual retry of a dead or cancelled job.
It starts a new attempt after `complete` was said, and its lines come after the same cursor. A
client that wants them follows again.

Why `complete` can't be wrong: a line is stored only while the job is active and holds the
writer's lease, and a run's last line commits before the run's end does (the job's row lock on
PostgreSQL, the single writer on SQLite). The route reads the job's state first and the lines
after it, so a job seen finished has every line committed before the lines are read. With
`attempt`, the attempts are read before the job: an attempt seen then, of a job not running when
read after, is over. (In the other order, a final flush and completion landing between the two
reads would make an empty page say `complete` while lines were missing.)

**Pruned lines** (see "Retention") read as pruned. Both routes have `pruned`: `null`, or `at`,
`lines`, `bytes` and `attempts`, for the whole log or the attempt asked for. A pruned finished job
gives an empty page with `pruned` set and `complete: true`. The summary's `lines`, `levels` and
`bytes` are what is kept, and each attempt has its `prunedAt` and its counts as written.

**`GET /v1/jobs/:id/logs/summary`** returns:
- `jobId`, `jobState`;
- `lines`, `levels` (per level), `dropped`, `bytes`, and `pruned` (as on the page);
- `firstAt` and `lastAt`, the time of the first and last line by `seq`;
- `attempts`, each with its `attempt`, `jobAttempt`, `startedAt`, `lines`, `levels`, `bytes`,
  `dropped` and `prunedAt`;
- `caps`: each cap's `limitBytes`, with the bytes used against it. `attempt` is the latest
  attempt's (each attempt has its own), then the job's total and the tenant's usage. The limits are
  the tenant's own caps where it set them, the server's settings otherwise: what the store's
  append decides with (read through the broker's 2 s cache). `conveyor logs-summary` shows the same.

It reads no line but the first and the last (by key). The per-level counts are counters on the
attempts (migration 14), kept by the same trigger as the others: counting levels from the lines
would read every line of the job.

**The job's own view is unchanged.** `GET /v1/jobs/:id` and the lists don't include log lines or
counts. Nothing in this design asked for that, and a job's log can be up to the job cap (4 MiB),
which doesn't belong in every job listing. The log has its own paged route, and the summary is one
request more.

## Costs and bounds

What job logs cost, and what bounds each cost. "Setting" is an environment variable; "option" is
in code; "fixed" is a constant.

**Storage**
- One line: `CONVEYOR_JOB_LOG_MAX_LINE_BYTES` (8 KiB). One attempt: `_MAX_ATTEMPT_BYTES` (1 MiB). One
  job: `_MAX_JOB_BYTES` (4 MiB). One tenant: `_MAX_TENANT_BYTES` (1 GiB); or the tenant's own caps.
  Decided in the statement that stores the line; past a cap a line is dropped and counted.
- A line's fields: at most 16, names of at most 64 characters (fixed). An append: at most 1000 lines
  (fixed).
- Attempt rows: one per lease that wrote (or reported a dropped line). They are not capped: a job
  has as many as it has runs that logged, which its `maxAttempts` (at most 100 over HTTP; the library
  takes any positive number) and manual retries (each a `jobs:write` request) decide. Pruning keeps them (it removes lines only); deleting the job
  removes them.
- Time: `CONVEYOR_JOB_LOG_RETENTION_MS` (off by default), and the job's own retention.

**Writing**
- A handler's `ctx.log`: memory of at most 1000 lines and 2 MiB per run (options). One write at a
  time per run, at most one per 250 ms unless 100 lines wait (options). After the store refuses a
  line for room, no more writes for the rest of the run. The last write waits at most 5 s.
- One append: three statements on PostgreSQL (two locks: the job's row, the tenant's counter row),
  one transaction on SQLite, whatever its number of lines (at most 1000).
- Over HTTP, per request: at most 1000 lines, at most the server's body limit (4 ×
  `CONVEYOR_MAX_PAYLOAD_BYTES`). Per tenant: `CONVEYOR_JOB_LOG_APPENDS_PER_SECOND` (200) requests a
  second per API process (429 past it). `droppedBefore` at most 2^32 an append (fixed), so the 64-bit
  counters it adds to can't be overflowed by appends (it would take 2^31 of them).
- An HTTP worker: requests of at most 256 KiB of lines (option), a rate-limited one tried again at
  most twice.

**Reading**
- A page: at most 500 lines (fixed; 100 by default) and at most `CONVEYOR_JOB_LOG_PAGE_MAX_BYTES`
  (1 MiB) of lines, at least one line. So a response is at most about the budget or one line cap,
  whichever is larger, plus JSON's overhead. The statement reads the keys and sizes of at most
  `limit + 1` lines, then the lines kept.
- With each page, `Conveyor.jobLogs` reads the job and its attempt rows (for `complete` and
  `pruned`). That is one row per attempt: bounded by the job's runs, as above, not by a setting.
- The summary: the attempt rows, the first and last line by key, and the tenant's counter row; no
  line is scanned. Its response lists every attempt (about 200 bytes each), so it grows with the
  job's runs (see "Not yet").
- Both routes: `CONVEYOR_JOB_LOG_READS_PER_SECOND` (50) requests a second per tenant per API
  process, page and summary together (429 past it). This is what bounds many HTTP followers of a
  tenant's jobs.
- `conveyor logs --follow` reads the database directly (no rate): one page query per 500 ms while
  lines come, backing off to one every 5 s while none do; a page that says there is more is
  followed at once.
- `/metrics`: one counter row per tenant scrape, six series with no labels.

**Pruning** (when `CONVEYOR_JOB_LOG_RETENTION_MS` is set; every `serve` and worker process runs it
on the janitor's 60 s interval)
- A batch: at most 500 finished jobs looked at and 10 000 lines removed, at least one job's (options).
- A run: at most 10 batches a tenant and 50 in all (options), round robin across tenants. One run at a
  time per process; runs of several processes share the work (each costs its own budget).
- A tenant's position is a watermark: a run never rescans what earlier runs looked at.

**Other**
- Tenant caps: read with every append by the statement itself; cached 2 s by a broker for its writer
  and the lease's `jobLogCaps`, and for the summary.
- The rate limits' memory: two token buckets per tenant that made a request, per API process.
- Export and import: streaming, one row at a time; each line is checked as it is read, and the
  counters once, in SQL, after the rows are in.

## Not yet

- Which cap refused a line: `capped` counts them all together.
- The other lists' `limit` (`GET /v1/jobs`, dependencies, dependents, audit...) still takes what
  `Number()` takes (`1e2`, ` 5`); only the log routes use the strict parser.
- The read and append rates are per API process, in memory: with several processes behind a load
  balancer, a tenant gets each one's rate. A shared limit would need the database or another store.
- Attempt rows are not capped per job, and the summary (and each page's `complete`/`pruned`, whose
  `pruned.attempts` lists them) reads them all. A job run thousands of times has thousands. A bound
  would list the latest attempts with totals over the rest.
- Logging from `threaded()` functions (a message port to the writer).
- The SQL audit (`scripts/sql-audit.ts`) doesn't know the three new tables, so
  `docs/sql-audit.md` lists the log statements under `jobs` only. Every one of them is bound to the
  tenant through the job's row, but the audit checks only that part. `job_logs` belongs in its
  `CHILD_TABLES` (parent `jobs`), and the other two in `TENANT_TABLES`.

Open questions:

- **Retries and the job cap.** The job cap counts every unpruned attempt, so a job retried by hand
  many times can find its cap full and drop its newest lines while keeping the oldest, until
  retention prunes the finished runs. Pruning a job's oldest attempts when a new one needs room
  would fix that sooner.
- **Which cap dropped a line** isn't recorded, only how many were dropped, and how many of those a
  cap refused. The attempt's and job's totals, and the tenant's usage against its cap, show which
  one is full.

## Where this stands

**Built.** Lines stored per job and attempt, with four caps decided in the statement that stores
each line (schema versions 13 to 16, SQLite and PostgreSQL, one contract). `ctx.log` in handlers,
in process and in a worker over HTTP (`POST /v1/jobs/:id/logs`, `HttpLeaseSource`). Reading over
HTTP and from the CLI, with following and a summary. Retention, per-tenant caps, metrics, export
and import. The bounds in "Costs and bounds".

**Decided without being asked.** The defaults of the caps and of the new bounds (1 MiB pages, 50
reads and 200 appends a second per tenant per process, 50 pruning batches a run). A line past a
cap is dropped whole and counted, never cut by the store (the writer cuts long messages itself). A
job's log is numbered by `seq`, not ordered by time. Appends over HTTP take `at` as ISO-8601 only.
The strict filter parser is used by the log routes and the CLI only. The rate limits live in each
API process's memory. The summary shows the tenant's effective caps. Pruning is an option of
maintenance, not an environment setting.

**Slow or timing-sensitive.**
- The race files (`job-log-races`, `job-log-prune-races`) and the fixed-order tests in
  `job-logs.test.ts` need a real PostgreSQL server, and take 15 to 45 s a run.
- The tenant contract takes about 3 minutes on PGlite, and the whole suite about 9 minutes.
- Tests with real timers wait for the worker: the handler and HTTP worker tests (`vi.waitFor`, 5 s at
  most), and `conveyor logs --follow` (a real process, 500 ms polls).
- Only SQLite, PGlite and PostgreSQL 16.15 were tried. 16.15 ignored a `row_number() <= n` condition
  that the page statement had, which is why the line limit is applied in code.

**Left open.**
- Attempt rows per job are not capped, and the summary lists them all.
- The read and append rates are per API process, not shared across servers.
- A heartbeat that finds the job deleted (404) is logged as an error, not treated as a lost lease,
  in process and over HTTP.
- `conveyor worker` can't take its jobs over HTTP; only `HttpLeaseSource` in code can.
- And the items of "Not yet" above.
