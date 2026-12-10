# Running Conveyor on PostgreSQL

SQLite is the default and needs nothing installed. PostgreSQL (14 or newer) is the choice when
workers run on several hosts, or when you want workers in other processes woken at once when work
arrives. Both backends pass the same store contract and give the same guarantees
([architecture](architecture.md#postgresql)); what differs is listed under
[Trade-offs](#trade-offs).

## Setup

```bash
npm install pg                       # an optional peer dependency: SQLite users don't need it
export CONVEYOR_DATABASE_URL="postgres://user:password@db.internal:5432/app"
conveyor migrate                     # optional: processes migrate on start (see Migrations)
conveyor serve                       # and `conveyor worker ...` on as many hosts as you like
```

Every process (`serve`, `worker` and the other CLI commands) uses PostgreSQL once
`CONVEYOR_DATABASE_URL` is set, and SQLite exactly as before when it isn't. Without `pg`
installed, startup fails with: `PostgreSQL support needs the "pg" package ... run npm install
pg@^8.23.1`.

Conveyor's tables live in a schema of their own (`conveyor` by default), created by the first
migration. Every table name is qualified with it, so an application's own tables (its own `jobs`,
say) never clash, whatever `search_path` is. The database user needs `CREATE` on the database to
create the schema (or create it beforehand and grant the user its use), and the usual rights on
the tables in it.

When embedding, `createStore(loadConfig())` opens whichever store the configuration selects, and
`connectPostgresStore(url, options)` opens a `PostgresStore` directly.

### Environment variables

| Variable | Default | |
| --- | --- | --- |
| `CONVEYOR_DATABASE_URL` | unset (SQLite) | A `postgres://` or `postgresql://` URL selects PostgreSQL. Anything else is refused at startup rather than ignored, so a typo can't leave you on SQLite. It wins over `CONVEYOR_DB`, with a warning; `--db` together with it is an error. Its password never appears in logs or messages. TLS and other connection settings go in the URL (`?sslmode=...`; node-postgres interprets `sslmode` a little differently from libpq, so test your TLS setup) |
| `CONVEYOR_DATABASE_SCHEMA` | `conveyor` | The schema that holds Conveyor's tables: a lowercase identifier (`a-z`, `0-9`, `_`, not starting with a digit or `pg_`, at most 63 characters). Several installations can share a database with different schemas |
| `CONVEYOR_DATABASE_POOL_SIZE` | `10` | The most connections each process opens (1-1000), not counting the one LISTEN connection. Total connections are about processes x pool size; keep that under the server's `max_connections` |
| `CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS` | `10000` | How long to wait for a connection: to open one, or for one to be free in the pool |
| `CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS` | `30000` | `statement_timeout` of every connection: the longest a statement may run. `0` for no limit. Migrations are not limited |
| `CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS` | `60000` | `idle_in_transaction_session_timeout`, a server-side backstop: a session that sits in an open transaction without sending anything for this long is ended, and its locks released. Conveyor's transactions never wait on anything but the database, so only a stalled process (stopped, paused by a debugger) hits it. `0` for no limit |
| `CONVEYOR_DATABASE_LISTEN` | `true` | Wake idle workers in other processes at once with LISTEN/NOTIFY (see below). `false`: they find new work by polling |
| `CONVEYOR_AUTO_MIGRATE` | `true` | Migrate on start. `false`: a process whose schema is behind refuses to start (see Migrations) |

The other settings (`CONVEYOR_LEASE_MS` and so on, in the README) mean the same on both backends.

## Migrations

Both backends record every applied migration, with the SHA-256 of its SQL, in the schema's
`schema_migrations` table, and share one schema version (42 today).

```bash
conveyor migrate              # apply what is pending
conveyor migrate --status     # applied migrations (version, name, checksum, when) and pending ones
conveyor migrate --dry-run    # the SQL `conveyor migrate` would run; changes nothing
```

- Every process migrates on start by default. Processes that start together take turns (a
  transaction-scoped advisory lock per schema), so all of them succeed and each migration is
  applied once.
- `CONVEYOR_AUTO_MIGRATE=false` makes a process whose schema is behind refuse to start, naming
  both versions; run `conveyor migrate` (say, from a deploy step with a user allowed to change the
  schema) and start it again. `conveyor migrate` itself always migrates.
- A migration that was edited after it was applied (its checksum differs) is an error, naming
  the migration; nothing is run again. A database written by a newer release is refused, so an
  older release can't damage it after a rollback. `--status` and `--dry-run` exit 1 in both cases.
- `--status` and `--dry-run` change nothing: they don't even create the schema.
- A migration's transaction waits at most 30 s for its locks (`lock_timeout`), so it can't queue
  behind a long transaction and block everything behind it.

## Moving from SQLite

```bash
# 1. Stop every worker (and serve) on the SQLite database.
# 2. Export it (a consistent snapshot, streamed):
conveyor export --db ./conveyor.db --out conveyor.jsonl
# 3. Import into an empty schema, in one transaction, verified:
CONVEYOR_DATABASE_URL=postgres://... conveyor import conveyor.jsonl
# 4. Start serve and the workers with CONVEYOR_DATABASE_URL set.
```

What moves: jobs in every state (blocked ones too) with their history, dependencies and flows,
flow verdicts, batches (their counts, state and callback, and each job's batch), queues, schedules,
webhooks, webhook deliveries and API tokens. Ids, timestamps,
attempts, unique keys, leases and schedules' next run times are kept exactly; new history
entries are numbered after the highest imported one. A flow that was half done carries on where
it was, and a schedule fires its next slot. Job deadlines move as stored (`expires_at`,
`expire_after_ms`, expired jobs, queues' `default_expire_after_ms`, audit entries' `details`); a
job whose deadline passed before the import arrives waiting (or delayed) as it was, the claim
refuses it, and the first sweep expires it.

How it checks itself:

- `import` refuses a schema that isn't empty, and an export of another schema version (migrate
  the SQLite database first, then export again).
- It refuses deadline data Conveyor can't have written (an expired job without a deadline or with
  a worker; a relative deadline not after the run time of a waiting or delayed job, missing, or
  already counted on a blocked one; a negative or fractional `expire_after_ms`; a queue default
  below 0; audit details that aren't JSON), naming the row, and imports nothing.
  The one exception is an export of version 41, made before queue hours: it imports, and its queues
  have none.
- Everything is written in one transaction, with every table locked against other writers. Any
  failure part-way (a damaged or truncated file, a row PostgreSQL can't store) rolls it all back:
  the target stays empty.
- Before committing, it reads every table back and compares its row count and a checksum of its
  content with the export's (computed from the source while exporting). It prints the comparison
  and exits 1, rolling back, on any difference. `conveyor import <file> --verify-only` compares
  again later, changing nothing.
- Before committing it also checks the batches: each batch's counts against its jobs in the file
  (exactly for unfinished and dead jobs; a finished batch may count more completed and cancelled
  jobs than remain, as retention removed them), and each tenant's open batches against its batch
  quotas (its own, or this deployment's `CONVEYOR_DEFAULT_MAX_OPEN_BATCHES` /
  `CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH`). Either problem refuses the file, naming the batch or
  tenant, and nothing is imported (exit 1).
- Both steps stream: memory stays nearly flat however big the database is (see Benchmarks).

**Stop the workers first.** A job that was active when exported keeps its lease on PostgreSQL.
Its worker is still connected to the old database and can't complete it on the new one, so when
the lease expires the reaper ends it as it would a crashed worker's: it is retried after its
backoff (the attempt counts), or goes to dead if it has no attempts left. Nothing is lost, but the
attempt is used and the job runs again. `export` and `import` both say how many such jobs there
were.

**Workers and labels.** Jobs keep their required labels, and tenants their worker quotas
(`maxWorkers`, `maxLabelsPerJob`). The worker registry doesn't move: its rows are processes of the
old database, which can't reach the new one. The imported tenants have no worker until the workers,
started against PostgreSQL, register there; until then their waiting jobs that require labels
wait (`conveyor unroutable` lists them), and jobs requiring none are claimed by any worker as
usual. A job's `workerId` (and the audit log's and event log's worker entries) are kept, as
history. The worker retention (`CONVEYOR_WORKER_RETENTION_MS`) is a setting of each deployment,
not data: the export records the old one, and `import` says so if the new deployment's differs.
The import refuses, importing nothing:

- a job whose labels break the rules (more than 32, invalid characters or length, unsorted or
  duplicated, an empty list): a file edited, or a database written by other means;
- a job with more labels than its tenant's `maxLabelsPerJob` (the tenant's own quota, or the new
  deployment's `CONVEYOR_MAX_LABELS_PER_JOB` for a tenant without one): raise the quota and import
  again;
- a tenant quota out of range (`maxLabelsPerJob` above 32, a negative `maxWorkers`);
- a target schema with workers registered (a worker started against it too early): they would
  count against the imported tenants' `maxWorkers`, and could claim jobs mid-import. Stop them,
  drop and recreate the schema, and import again.

**Rows PostgreSQL can't store fail loudly.** SQLite accepts values PostgreSQL doesn't: times with a
fraction of a millisecond (written by releases before times were rounded), text containing NUL
characters (error messages, before they were cleaned). The import stops at the first such row,
naming the table and the rows it was inserting, and rolls back. Fix those rows in the SQLite database
(round the times, replace the NULs) and export again.

## Wake-ups: LISTEN/NOTIFY

On SQLite, a worker notices work that appears in another process only when it next polls (every
250 ms while busy, backing off to 5 s while idle). On PostgreSQL, every change that can make a job
claimable sends a notification with the job's tenant and queue (`<tenant>:<queue>`): an enqueue, a retry, a release, a dependent
unblocked, a delayed job becoming due, a resumed queue, a freed concurrency slot. Every idle loop of
every worker serving that queue wakes at once (6 ms from enqueue to start across processes, against
1.7 s by polling; see Benchmarks).

- The notification is sent in the same transaction as the change, so it goes out when, and only
  if, the change commits.
- Each process listens on one connection of its own, outside the pool (`application_name`
  "conveyor listener"). If it drops, the process reconnects with backoff (100 ms doubling to 5 s)
  and looks for work once, since notifications sent meanwhile were lost.
- A notification is only a hint to look. Workers keep polling as they do on SQLite, so a lost
  notification costs at most a poll interval.
- The channel is per schema, so installations sharing a database don't wake each other.

**PgBouncer.** LISTEN needs a session of its own. With PgBouncer in *session* mode everything
works. In *transaction* mode, LISTEN doesn't (the session changes between transactions): set
`CONVEYOR_DATABASE_LISTEN=false`, or point the listener past the pooler (it uses the same URL, so
that means a URL for the server itself). Everything else works in transaction mode: Conveyor only
uses transaction-scoped advisory locks and `SET LOCAL`, and no named prepared statements.

## Trade-offs

- **Rate limits, group limits and aging hold across every process** (docs/fairness.md). A claim
  on a queue that uses them, or that has grouped jobs waiting, takes that queue's advisory lock
  exclusively: such claims run one at a time.
  Metrics and webhooks come from the event log, so they see every process's changes; every `serve`
  shows the same job metrics (don't `sum()` them across serves).
- **Clocks must be in sync.** Lease expiry, run times and schedule slots compare times taken by
  different processes. With SQLite they are on one machine; with PostgreSQL they can be on several
  hosts, so keep their clocks synchronized (NTP). A host whose clock runs ahead by more than the
  time a lease has left can have its reaper end a live lease, and the job then runs twice.
- **Connections.** Each process holds up to `CONVEYOR_DATABASE_POOL_SIZE` connections plus one
  for LISTEN.
- **Event positions are given after commit.** Events are written with their change, and the
  sequencer that `serve` and every worker run numbers them once committed (see
  docs/architecture.md, "Events and the event log"): one more `UPDATE` per event, done in batches,
  one round at a time (its select, counter and numbering in one statement). A process without
  a sequencer of its own (the CLI, an embedding application) sends a `NOTIFY` with the
  transaction that writes events, to nudge the others; `serve` and workers don't, since their own
  sequencer is nudged in-process and every notifying commit wakes every listening connection. See
  Benchmarks for the measured cost.
- **Throughput per worker is lower.** Every claim and completion is several round trips to the
  server, where SQLite does a local write. On one host, 4 worker processes moved about 300 no-op
  jobs/s on PostgreSQL against about 1200 on SQLite (see Benchmarks). What PostgreSQL buys is
  workers on several hosts, with no database file to share.

## Benchmarks

Machine: 4 CPUs, Node v22.21.0, PostgreSQL 16 on the same host. Numbers depend on the machine;
compare runs made on the same one. The scripts are in `bench/` (see its README).

Throughput (`npm run bench`, 5000 no-op jobs already waiting, 3 runs, median; both backends
measured in the same session, one after the other). The PostgreSQL server is the development one
from `scripts/pg-dev.sh`, which runs with `fsync=off`: a durable server would be slower, not
faster.

| | 4 processes × 1 | 4 processes × 4 | duplicate handler runs |
| --- | --- | --- | --- |
| SQLite (WAL, `synchronous = NORMAL`) | 1248 jobs/s | 1176 jobs/s | 0 |
| PostgreSQL 16, same host | 301 jobs/s | 272 jobs/s | 0 |

PostgreSQL is about 4 times slower here, and more concurrency doesn't help. The time goes to
round trips, not to the server: one uncontended claim takes 7.5 ms and one completion 6 ms
(SQLite: 0.3 ms each), while the server spends under 2 ms per claim on its statements (from
`log_min_duration_statement`). A claim is 8 round trips (the queue's settings, the look outside
a transaction, `BEGIN`, the queue lock, the settings under the lock, the claim, its event,
`COMMIT`), a completion about as many, and a round trip costs 0.4-0.5 ms on this machine. Fewer
round trips (the event written by the claim's statement, the look folded into the transaction)
are the obvious next step; named prepared statements would also help, but not through PgBouncer
in transaction mode (see above). None of this has been done.

The event log (schema version 12; it was measured as version 10, before tenants) costs about a quarter of this throughput: 22-25% on PostgreSQL
and 25-39% on SQLite, measured against the commit before it, alternated in one session (see
`bench/README.md`, "The event log's cost"). On PostgreSQL that is two more statements per job
(16 to 18) and the sequencer's rounds.

Wake-up latency, enqueue to handler start, with the worker in another process and idle gaps of
0.5-6 s (`bench/wakeup-latency.ts`, 20 samples each):

| | p50 | p90 | max |
| --- | --- | --- | --- |
| LISTEN/NOTIFY | 6 ms | 8 ms | 11 ms |
| polling only | 1667 ms | 3905 ms | 4000 ms |

Export and import (`bench/transfer-memory.ts`; a bare `conveyor --help` takes 92 MB):

| jobs (rows with history and dependencies) | export peak memory | export | import peak memory | import |
| --- | --- | --- | --- | --- |
| 10,000 (31,000) | 107 MB | 0.8 s | 155 MB | 2.3 s |
| 100,000 (310,000) | 131 MB | 4.6 s | 175 MB | 36.8 s |
