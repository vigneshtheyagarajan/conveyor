# Benchmarks

Opt-in; not part of `npm test`.

## Throughput

```sh
npm run bench -- [--processes 4] [--jobs 5000] [--concurrency 1] [--runs 3] [--backend sqlite|postgres]
```

Several worker processes (each a real `Worker` with `--concurrency` loops and a no-op handler,
started by `bench/worker.ts`) drain `--jobs` waiting jobs from one SQLite file. The clock starts
when every process is released and stops when every job is `completed`. The script prints jobs
per second for each run and the median, and how many handler runs were duplicates (a job
whose handler ran more than once).

Numbers depend on the machine; compare runs made on the same one.

## Retention cleanup

```sh
npm run bench:retention -- [--jobs 50000] [--batch 1000] [--backend sqlite,pglite,postgres] [--mode delete,archive]
```

Times cleanup passes (`SystemStore.deleteExpiredJobs`, one batch each, as the janitor runs them)
over `--jobs` finished jobs past their limits, beside 2000 waiting ones, until a pass finds nothing.
It prints the rows per second, the per-pass median, p95 and max, and an idle pass. `postgres` needs
`CONVEYOR_DATABASE_URL`, and works in a schema of its own that it drops afterwards. The numbers of
a run at 50,000, and what they mean, are in docs/retention.md §11. PGlite's are not PostgreSQL
server numbers.

## Results

5000 no-op jobs, 3 runs each, median jobs/s. "Duplicates" is the number of extra handler runs
across all 3 runs (15000 jobs in total).

Machine: 4 CPUs, Node v22.21.0.

| Code | 4 processes × 1 | 4 processes × 4 | 1 process × 1 |
| --- | --- | --- | --- |
| Baseline (before the concurrency work) | 1345 jobs/s, 2925 duplicates | 1338 jobs/s, 7198 duplicates | 1893 jobs/s, 0 duplicates |
| Step 1: atomic `claimNext`, lease-token checks | 2174 jobs/s, 0 duplicates | 2369 jobs/s, 0 duplicates | 2640 jobs/s, 0 duplicates |
| Step 2: guarded reaper, cancel and retry | 1356 jobs/s, 0 duplicates | 1527 jobs/s, 0 duplicates | 1499 jobs/s, 0 duplicates |
| Steps 4–5: unique keys, atomic schedule firing, concurrent migrations | 2249 jobs/s, 0 duplicates | 2222 jobs/s, 0 duplicates | 3014 jobs/s, 0 duplicates |
| Step 6: worker timeouts, wake-up, shutdown | 1908 jobs/s, 0 duplicates | 2448 jobs/s, 0 duplicates | 2164 jobs/s, 0 duplicates |

This machine's numbers drift by about ±20% between sessions. To separate the change from
the drift, step 1 was also measured against the baseline commit (checked out in a separate
worktree with the same bench scripts), alternating the two, 3 rounds each. Each figure is the
median of one `--runs 3` invocation:

| Config | Baseline | Step 1 | Change (median of rounds) |
| --- | --- | --- | --- |
| 4 processes × 1 | 1847, 1856, 1947 (≈2150 duplicates per invocation) | 2305, 2591, 2364 (0 duplicates) | 1856 → 2364, +27% |
| 1 process × 1 | 2092, 2165, 1835 | 2824, 2273, 2300 | 2092 → 2300, +10% |

Why step 1 is faster rather than slower, despite serialising claims on the write lock:
the old claim made two separate autocommit writes (activate, then the `claimed` event), each its
own WAL commit, re-prepared the candidate query on every call and re-read the job afterwards.
`claimNext` does one commit, uses cached statements and `RETURNING`. With several processes the
old code also spent part of its time on duplicate runs and their failed completions.

Step 2's absolute numbers are lower only because the machine was slower that session: the
baseline commit, run alternately with step 2 right then, was slower by as much (3 rounds each,
medians of `--runs 3` invocations):

| Config | Baseline | Step 2 | Change (median of rounds) |
| --- | --- | --- | --- |
| 4 processes × 1 | 932, 1003, 1048 (≈2900 duplicates per invocation) | 1355, 1293, 1455 (0 duplicates) | 1003 → 1355, +35% |
| 1 process × 1 | 1428, 1502, 1431 | 1732, 1722, 1633 | 1431 → 1722, +20% |

Against the baseline, step 2 does as well as step 1 (+27% / +10%), or better. That is expected:
step 2 changes the reaper, cancel and retry, none of which is on the benchmark's path (its
workers run no reaper and nothing is cancelled or retried). Throughput did not move.

Steps 4–5, alternated with the baseline commit in the same way (3 rounds each):

| Config | Baseline | Steps 4–5 | Change (median of rounds) |
| --- | --- | --- | --- |
| 4 processes × 1 | 1889, 2126, 1478 (≈2300 duplicates per invocation) | 2397, 2387, 2397 (0 duplicates) | 1889 → 2397, +27% |
| 1 process × 1 | 2007, 1464, 1668 | 1769, 1961, 1875 | 1668 → 1875, +12% |

In line with steps 1 and 2, so throughput did not move. Single-process numbers were noisy in
this session: in round 1 the baseline came out ahead (2007 vs 1769). Nothing in steps 4–5 is on
the benchmark's timed path: its jobs have no unique key (the partial index holds no rows for
them), there are no schedules, and it migrates before the clock starts.

Step 6 changes the worker loop, which is on the benchmark's path. Alternated with the baseline
commit (3 rounds each, now also for 4 × 4):

| Config | Baseline | Step 6 | Change (median of rounds) |
| --- | --- | --- | --- |
| 4 processes × 1 | 1394, 1651, 1623 (≈2500 duplicates per invocation) | 2226, 1897, 2102 (0 duplicates) | 1623 → 2102, +30% |
| 4 processes × 4 | 1283, 1395, 1415 (≈7000 duplicates per invocation) | 2423, 2504, 2227 (0 duplicates) | 1395 → 2423, +74% |
| 1 process × 1 | 2027, 2061, 2191 | 2400, 2188, 2686 | 2061 → 2400, +16% |

The 4 × 1 and 1 × 1 gains are in line with steps 1–5, so step 6 cost nothing measurable. The
wake-up change plays no part here: the jobs are enqueued before the workers start, and
`job.enqueued` is an in-process event. The 4 × 4 gain is the largest because the baseline ran
nearly half of its 15000 handler runs twice.

## Throughput: SQLite and PostgreSQL

```sh
npm run bench -- --backend sqlite
CONVEYOR_DATABASE_URL=postgres://... npm run bench -- --backend postgres
```

With `--backend postgres` the workers share a schema of their own (`bench_...`, dropped
afterwards) instead of a SQLite file.

Machine: 4 CPUs, Node v22.21.0; PostgreSQL 16 on the same host, started by `scripts/pg-dev.sh`
(`fsync=off`, so a durable server would be slower). Both measured in the same session, one after
the other; 5000 no-op jobs, 3 runs, median (individual runs in brackets):

| | 4 processes × 1 | 4 processes × 4 | duplicates |
| --- | --- | --- | --- |
| SQLite | 1248 jobs/s (1285, 1157, 1248) | 1176 jobs/s (1553, 1176, 805) | 0 |
| PostgreSQL | 301 jobs/s (296, 301, 302) | 272 jobs/s (272, 269, 290) | 0 |

This session's SQLite numbers are lower than the tables above (the machine drifts between
sessions); compare within a table. One uncontended claim takes 7.5 ms on PostgreSQL against
0.3 ms on SQLite, and a completion 6 ms against 0.3 ms: a claim is 8 round trips of 0.4-0.5 ms
here, and the server's own time per claim is under 2 ms. See docs/postgres.md, "Benchmarks".

## The event log's cost (measured at schema version 10, before tenants)

Every change now writes its events to the event log in its own transaction, and on PostgreSQL the
workers also run the event sequencer (`bench/worker.ts` starts one, as `conveyor worker` does).
Measured against the commit before the event log (295aa3a, in a separate worktree with its own
bench scripts), alternated in one session, before then after in each round; 4 processes × 1,
5000 no-op jobs, `--runs 3`, median of each invocation (its three runs in brackets). PostgreSQL is
the development server (`scripts/pg-dev.sh`, same host). The machine sped up during the session,
so compare within a round:

| Round | SQLite before | SQLite after | Change | PostgreSQL before | PostgreSQL after | Change |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1632 (1293, 1632, 1839) | 1132 (1132, 1183, 1099) | -31% | 323 (346, 323, 313) | 245 (234, 245, 265) | -24% |
| 2 | 2407 (2407, 2287, 2449) | 1479 (1479, 1639, 1194) | -39% | 393 (358, 393, 414) | 293 (279, 293, 342) | -25% |
| 3 | 2268 (2268, 2279, 2211) | 1706 (1706, 1757, 1610) | -25% | 398 (351, 398, 404) | 309 (309, 330, 266) | -22% |

No duplicate handler runs in any run. On PostgreSQL the cost is mostly round trips: a claim and a
completion went from 16 statements per job to 18 (each writes its events in one more statement;
counted by wrapping the driver in one process). On SQLite it is the rows themselves: each event is
a row of about 700 bytes of JSON, and each commit writes more pages to the WAL, which matters most
with several processes taking turns on the write lock.

Two changes made during this measurement, each a large part of the cost before it:

- Processes that run a sequencer no longer send a NOTIFY with every transaction that writes
  events: PostgreSQL wakes every listening connection for each notifying commit, and with every
  claim and completion doing it, throughput on this 4-CPU machine fell to a quarter. Their own
  sequencer is nudged in-process instead; only processes without one (the CLI) notify.
- The event table has no index on `uid` or `job_id` and no AUTOINCREMENT: nothing queried them,
  and each was one more page written by every commit.

### Bringing the cost down

What changed (docs/architecture.md, "Cost on the write path"):

- PostgreSQL: a transaction's events go in its last statement, with the job's history row and the
  NOTIFY wake-ups (one statement of data-modifying CTEs); enqueueing inserts the job and its history
  in one statement; a completion reads its queue's concurrency in the UPDATE's `RETURNING` and no
  longer re-reads the flows of the jobs it has in hand; `Broker.complete` no longer reads the job
  before its conditional update. Statements per job (enqueue + claim + complete, counted by wrapping
  the driver): 22 before the event log, 25 with it, **19** now.
- SQLite: an event's position is its row id, so the log has no secondary index and the counter row
  isn't written on each commit (a trigger keeps a high-water mark when the newest events are
  deleted). WAL written per job (claim + complete, one process): 81.8 KiB before the event log,
  109.0 KiB with it, **92.3 KiB** now.

Measured in one session, in the same way as above (4 processes × 1, 5000 no-op jobs, `--runs 3`,
median of each invocation with its runs in brackets), alternating three trees: the commit before
the event log ("baseline", 295aa3a), the event log as it was at the start of this change
("before"), and this change ("after"), in the order baseline, before, after, after, before,
baseline for each backend:

| | Baseline | Before | After | After vs baseline | After vs before |
| --- | --- | --- | --- | --- | --- |
| SQLite, round 1 | 1783 (1633, 1783, 1927) | 1528 (1316, 1703, 1528) | 1587 (1587, 1475, 1633) | -11% | +4% |
| SQLite, round 2 | 2078 (1999, 2078, 2332) | 1577 (1577, 1632, 1270) | 1767 (1800, 1767, 1688) | -15% | +12% |
| PostgreSQL, round 1 | 433 (450, 415, 433) | 336 (336, 330, 359) | 423 (402, 423, 432) | -2% | +26% |
| PostgreSQL, round 2 | 492 (442, 492, 539) | 345 (335, 345, 346) | 402 (428, 402, 374) | -18% | +17% |

No duplicate handler runs in any run. Averaging the two rounds: on PostgreSQL the event log's cost
went from 26% to 11% of baseline throughput, on SQLite from 20% to 13%. **The 10% goal is not met
on either backend** by these averages (PostgreSQL's round 1 is within it; its round 2 baseline sped
up from run to run, to 539 jobs/s in its last run, as this machine does within a session). What
is left, by our reading (not measured separately): on PostgreSQL, the sequencer (each event row is written again when it gets its position,
and each worker runs a sequencer) and the larger rows; on SQLite, the event row itself, about 1.3
pages more per commit.

### One more attempt, and a larger measurement

What the rest of the PostgreSQL cost was, measured in one process (1000 jobs claimed and
completed, WAL from `pg_current_wal_insert_lsn()`): 2.45 KiB of WAL per job before the event log;
with it, 4.29 KiB for the jobs' own transactions plus 1.93 KiB when the sequencer gives their
events positions (each event row is written again by that UPDATE). And the event statement itself
was expensive to plan: with unnest() and ORDINALITY, `EXPLAIN ANALYZE` showed about 0.27 ms planning
and 0.46 ms running it, against about 0.1 ms each for the same insert as a `VALUES` list. It runs in
nearly every transaction, three times per job, and PostgreSQL plans every statement (no named
prepared statements, for PgBouncer). So: the event and history inserts are now `VALUES` lists for up
to 50 rows (arrays beyond), and the NOTIFYs are a `VALUES` list too. Statements per job: 18. The
second write by the sequencer stays (see docs/architecture.md, "Cost on the write path"). Nothing
changed on SQLite in this attempt. (Tried and dropped: moving the event JSON out of line with
`toast_tuple_target`, so the sequencer's UPDATE would copy a pointer; PostgreSQL only toasts rows
over about 2 KB whatever that setting says, and these are about 700 bytes.)

Then measured: the commit before the event log ("baseline"), this attempt's starting point
("start") and its result ("end"), alternated in one session (baseline, start, end / end, start,
baseline / baseline, start, end), 3 invocations each of `--runs 3`, 4 processes × 1, 5000 no-op
jobs; PostgreSQL first, then SQLite. Per invocation: median (its three runs).

| | Baseline | Start | End |
| --- | --- | --- | --- |
| PostgreSQL, round 1 | 300 (294, 300, 358) | 283 (283, 222, 320) | 334 (361, 330, 334) |
| PostgreSQL, round 2 | 316 (316, 310, 366) | 254 (245, 254, 265) | 283 (271, 283, 288) |
| PostgreSQL, round 3 | 385 (385, 390, 355) | 352 (360, 352, 290) | 310 (310, 312, 293) |
| SQLite, round 1 | 1727 (1727, 1348, 1886) | 891 (1139, 879, 891) | 1467 (836, 1467, 1501) |
| SQLite, round 2 | 1692 (1492, 1692, 1744) | 1279 (1251, 1537, 1279) | 1511 (1511, 1556, 1066) |
| SQLite, round 3 | 1459 (1498, 1406, 1459) | 1219 (1126, 1390, 1219) | 1110 (1286, 1110, 649) |

Median of all nine runs of each, and the spread (lowest to highest run):

| | Baseline | Start | End | End vs baseline |
| --- | --- | --- | --- | --- |
| PostgreSQL | 355 (294-390) | 283 (222-360) | 310 (271-361) | **-12.7%** (start: -20.3%) |
| SQLite | 1498 (1348-1886) | 1219 (879-1537) | 1286 (649-1556) | **-14.2%** (start: -18.6%) |

No duplicate handler runs in any of the 54 runs. **The 10% goal is still not met**: by about 3 points
on PostgreSQL and 4 on SQLite, by the pooled medians. How much to trust them: "start" and "end"
are the same code on SQLite, and came out 5% apart pooled and up to 65% apart in one round (891 vs
1467 in round 1): this session the machine's noise is larger than the effect being measured. Runs
that look machine-dominated: the whole first SQLite "start" invocation (right after the PostgreSQL
runs, load average 6.8), SQLite "end" run 1 of round 1 (836) and run 3 of round 3 (649), and
PostgreSQL "start" run 2 of round 1 (222). The load average stayed between 3 and 7 throughout (four
worker processes on four CPUs, plus PostgreSQL). Per-round comparisons swing from +11% (PostgreSQL
round 1) to -24% (SQLite round 3); start-to-end on PostgreSQL is up in two rounds of three and +9.5%
pooled, in line with the planning time saved, but within this session's noise.

## Wake-up latency (PostgreSQL)

```sh
CONVEYOR_DATABASE_URL=postgres://... npx tsx bench/wakeup-latency.ts [--samples 20]
```

A real `conveyor worker` process (default polling: 250 ms, backing off to 5 s while idle) serves
one queue; the script, in another process, enqueues one job at a time after a random idle gap of
0.5-6 s and measures from the enqueue's commit to the handler starting. Once with LISTEN/NOTIFY,
once with `CONVEYOR_DATABASE_LISTEN=false`.

Machine: 4 CPUs, Node v22.21.0, PostgreSQL 16 on the same host. 20 samples each, ms:

| | p50 | p90 | max | mean |
| --- | --- | --- | --- | --- |
| with LISTEN/NOTIFY | 6 | 8 | 11 | 6 |
| polling only | 1667 | 3905 | 4000 | 1668 |

## Export and import memory

```sh
CONVEYOR_DATABASE_URL=postgres://... npx tsx bench/transfer-memory.ts [--jobs 10000,100000]
```

Builds a SQLite database of that many jobs (mixed states, a ~300-byte payload and two history
events each, every tenth job blocked on the one before), then runs the real `conveyor export` and
`conveyor import` and reports each process's peak resident memory (`bench/report-maxrss.mjs`).
A bare `conveyor --help` peaks at 92 MB (Node and the TypeScript loader).

| jobs | rows (jobs, events, dependencies) | export file | export peak | export time | import peak | import time |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 31,000 | 6.4 MB | 107 MB | 0.8 s | 155 MB | 2.3 s |
| 100,000 | 310,000 | 63.8 MB | 131 MB | 4.6 s | 175 MB | 36.8 s |

Ten times the data costs about 20 MB more at peak (V8 lets its heap grow before collecting); the
rows are never all in memory.


## Fairness features

```
npm run bench:fairness -- [--sqlite-jobs 3000] [--pglite-jobs 600]
```

Claim throughput of one queue with 100 groups, with a per-group limit, and with priority aging,
each against a plain queue, on SQLite and on PGlite (in process, one connection: not production
PostgreSQL figures, only for comparing the scenarios). Results and what they mean: docs/fairness.md,
"What it costs".
