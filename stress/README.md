# Stress test

Opt-in; not part of `npm test`. Takes about 30 seconds with the defaults.

```sh
npm run stress -- [--seed n] [--workers 4] [--concurrency 4] [--jobs 3000] [--enqueue-ms 15000]
                  [--kill-every-ms 1000] [--restart-after-ms 500] [--lease-ms 2000]
                  [--heartbeat-ms 300] [--deadline-ms 180000] [--keep]
```

What runs, all on one SQLite file, or with `--backend postgres` (and `CONVEYOR_DATABASE_URL`) on
a PostgreSQL schema made for the run (`stress/roles.ts`, one process each):

- `--workers` worker processes, each a real `Worker` with `--concurrency` loops and no reaper of
  its own.
- One reaper process (the reaper and the delayed-job promoter).
- One enqueuer, which adds `--jobs` jobs in random batches (half `enqueueBulk`, half concurrent
  `enqueue` calls) over about `--enqueue-ms` while the workers run.

The job mix:

- Half are plain jobs.
- 20% use one of 10 unique keys and run longer, so their key is often still held when another
  request for it comes in.
- 15% fail on their first 1 to 5 attempts (4 are allowed, so some end dead).
- 15% run past their 150ms timeout on their first 1, 2 or 4 attempts. Half of those honour
  the abort signal; half ignore it.

Each job's behaviour is in its payload, so the checker knows what each job should end as.

Every `--kill-every-ms` (±50%), the orchestrator (`stress/run.ts`) kills a random worker process
with SIGKILL and starts a new one `--restart-after-ms` later. The killed worker's leases really
expire (`--lease-ms`) and are reaped. A run ends when the enqueuer is done and no job is
delayed, waiting or active, or at `--deadline-ms`.

Every handler run logs its start and end, and workers log each job they complete. At the end it
checks:

| Check | How |
| --- | --- |
| No job lost or stuck | Every job the enqueuer created exists, and is completed or dead |
| Enqueue answers are right | Every enqueue got back an existing job with its own unique key |
| No job completed twice | At most one `completed` event per job, in the database and in the workers' logs |
| No duplicate runs | No two runs of the same job with the same attempt number (two workers holding one claim) |
| No overlapping runs | A job's runs don't overlap in time. A run in a killed process ends at the kill. |
| Unique keys hold | No two jobs with the same queue and key were unfinished at the same time: judged by the order history was written (a newer job's `enqueued` event before the older one's terminal event), not by timestamps, which each process takes before its transaction runs |
| Queue concurrency holds (`--queue-concurrency n`) | Never more than n active jobs in the queue (sampled from the database throughout the run), and never more than n handler runs in progress at once |
| Outcomes match the design | A job designed to fail every attempt is dead. A job designed to succeed completed, or died only of expired leases (it was killed on its last attempts). |

It prints the numbers (enqueues, jobs by outcome, runs, kills and restarts, reaped leases,
timed-out attempts, jobs per second) and the result of each check, and exits 1 if any check
fails, keeping the database and logs for inspection (`--keep` keeps them anyway).

The seed (random unless `--seed` is given) decides the job mix and the kill schedule, and is
printed with the full command to repeat the run. Process scheduling still differs from run to
run, so a repeat runs the same jobs and kill schedule but not exactly the same interleaving.

"Jobs per second" here is finished jobs over the whole run, which is bounded by the enqueue
rate, retries and lease expiries after kills. It is not a measure of claim throughput; use
`npm run bench` for that.

## Results

4 CPUs, Node v22.21.0, default options (4 workers × 4 loops, 3000 jobs over ~15s, a kill about
every second, 2s leases).

| Run | Code | Enqueues (created / existing returned) | Completed / dead | Runs (cut short by kills) | Kills / restarts | Reaped | Timed-out attempts | Elapsed | Jobs/s | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| seed 1436829396 | current | 2464 / 536 | 2173 / 291 | 4341 (96) | 25 / 25 | 96 | 817 | 27.2s | 90 | all checks pass |
| seed 1304298515 | current | 2498 / 502 | 2221 / 277 | 4399 (110) | 30 / 29 | 111 | 813 | 28.1s | 89 | all checks pass |
| seed 1555172324 | current | 2476 / 524 | 2186 / 290 | 4384 (85) | 24 / 23 | 85 | 883 | 29.0s | 85 | all checks pass |
| seed 1878187243 | current | 2515 / 485 | 2245 / 270 | 4361 (83) | 22 / 22 | 83 | 829 | 27.3s | 92 | all checks pass |
| seed 1158653485 | current | 2463 / 537 | 2164 / 299 | 4351 (93) | 25 / 25 | 94 | 787 | 27.7s | 89 | all checks pass |
| seed 1573730750 | current | 2492 / 508 | 2200 / 292 | 4433 (100) | 27 / 27 | 101 | 827 | 28.5s | 87 | all checks pass |
| seed 1436829396 | baseline commit | 2497 / 503 | 2221 / 276 | 4498 (94) | 20 / 20 | 74 | 823 | 21.2s | 118 | **fails 4 checks** |

On the current code (six runs) no job was lost, stuck, completed twice, run twice for one
attempt or run in overlap, and no unique key was held twice. 5–14 dead jobs per run died of
expired leases (killed on their last attempts), as designed.

The baseline commit (before the concurrency work) fails:

- duplicate runs: 27 (one job ran its attempt 4 four times)
- overlapping runs: 179 (mostly timed-out handlers overlapping their retries)
- unique key held by two unfinished jobs: 5
- outcomes that don't match the design: 15. Jobs designed to time out on every attempt
  completed, because double claims and the old reaper took them past `maxAttempts`.

Its higher jobs/s comes from recording timeouts at once instead of waiting for the handler,
and from running work twice. "Completed twice" did not show up in that run: the race behind it
(the old reaper reviving a job that completed between its read and its write) has a narrow
window. `test/integration/lifecycle-races.test.ts` forces it deterministically.

### With the event log (measured at schema version 10, before tenants)

Against the commit before the event log (295aa3a, its own stress scripts), same seeds, default
options, one after the other in one session. The current code adds a check: every event has its
position, positions run 1..n without gap or duplicate, and each job's events, projected onto its
history's types, are its `job_events` history in the same order.

| Seed | Backend | Code | Completed / dead | Kills / restarts | Reaped | Elapsed | Jobs/s | Event log | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1436829396 | SQLite | before | 2178 / 295 | 27 / 26 | 100 | 28.5s | 87 | (none) | all checks pass |
| 1436829396 | SQLite | after | 2183 / 292 | 26 / 25 | 95 | 28.8s | 86 | 15288 events | all checks pass |
| 777 | SQLite | before | 2187 / 289 | 24 / 24 | 87 | 31.2s | 79 | (none) | all checks pass |
| 777 | SQLite | after | 2187 / 288 | 24 / 24 | 91 | 29.3s | 84 | 15376 events | all checks pass |
| 777 | PostgreSQL | before | 2199 / 289 | 32 / 32 | 102 | 40.3s | 62 | (none) | all checks pass |
| 777 | PostgreSQL | after | 2200 / 289 | 34 / 34 | 110 | 41.6s | 60 | 15458 events | all checks pass |
| 1436829396 | PostgreSQL | before | 2183 / 294 | 31 / 31 | 108 | 35.6s | 70 | (none) | all checks pass |
| 1436829396 | PostgreSQL | after | 2191 / 294 | 34 / 34 | 110 | 39.8s | 63 | 15379 events | all checks pass |

No job lost, stuck, completed twice, run twice for one attempt or in overlap, before or after;
the event log matched every job's history under SIGKILLs of workers (and of their sequencers).
Jobs per second here is bounded by the enqueue rate, so the event log's cost shows in
`npm run bench`, not here.

### Both backends, with and without a queue concurrency limit

Same machine; PostgreSQL 16 on the same host (`scripts/pg-dev.sh`), each run against a fresh
schema. Run one after the other in one session:

| Run | Backend | Limit | Enqueues (created / existing) | Completed / dead | Runs (cut short) | Kills / restarts | Reaped | Elapsed | Most active at once (DB sample / handler runs) | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| seed 4242 | PostgreSQL | 6 | 2459 / 541 | 2184 / 275 | 4274 (89) | 117 / 116 | 127 | 158.0s | 6 / 6 | all checks pass |
| seed 777 | PostgreSQL | none | 2488 / 512 | 2199 / 289 | 4395 (106) | 50 / 50 | 149 | 62.4s | 19 / 15 | all checks pass |
| seed 4242 | SQLite | 6 | 2455 / 545 | 2180 / 275 | 4251 (83) | 70 / 69 | 84 | 86.0s | 6 / 6 | all checks pass |
| seed 777 | SQLite | none | 2479 / 521 | 2188 / 291 | 4367 (90) | 28 / 28 | 95 | 34.5s | 24 / 16 | all checks pass |

"All checks" includes, with a limit, that no database sample saw more than 6 active jobs in the
queue and no more than 6 handlers ran at once. Runs take longer on PostgreSQL because claims are
slower (see `bench/README.md`), and longer runs see more kills. "Most active" without a limit
can exceed 16 (4 × 4 loops) because a killed worker's jobs stay active until their leases are
reaped.

## Several `serve` processes killed (`stress/kill-serves.ts`)

```sh
npm run build
CONVEYOR_DATABASE_URL=postgres://... npx tsx stress/kill-serves.ts [--rounds 50] [--serves 3] [--jobs-per-round 8] [--seed n] [--keep]
```

Three `serve` processes and one `conveyor worker` on a PostgreSQL schema made for the run, a webhook
for every deliverable event pointing at a receiver in the script (it answers after 0-400 ms and
dedupes on `conveyor-event-id`), and an event-stream client (`GET /v1/events` from position 0)
that reconnects to another live serve with `Last-Event-Id` whenever its serve dies. Each round
enqueues jobs, waits 0.3-1.5 s, kills a random serve with SIGKILL and starts a new one. Once
everything has drained it checks: every deliverable event delivered at least once and nothing
else, each handled once after deduping, one delivery row per event; positions 1..N with no gap;
the stream saw exactly 1..N across its reconnects; the folded metrics equal the log; and it
reports the rounds whose kill cut a request off mid-delivery (overlap).

## Event log retention under load (`stress/soak-retention.ts`)

```sh
npm run build
npx tsx stress/soak-retention.ts [--minutes 4] [--rate 40] [--retention-ms 15000]
CONVEYOR_DATABASE_URL=postgres://... npx tsx stress/soak-retention.ts ...
```

One `serve` (a webhook and the metrics folder consume the log) and two workers, with
`CONVEYOR_EVENT_RETENTION_MS` set low, under a steady enqueue rate. It prints the log's rows every
10 s and checks at the end that no job was lost or run twice, every completion was delivered and
counted once, and the rows stayed below (retention window + the one-minute pruning interval) × the
event rate.
