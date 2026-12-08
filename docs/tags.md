# Job tags (design note)

A job can carry a few short tags, such as a customer id or a campaign name; jobs can be listed by
tag, and an existing job's tags can be changed. This covers:
- the rules;
- where tags come from (enqueue, batches, flows, schedules), and changing them later;
- how they are stored and indexed on SQLite, PGlite and PostgreSQL, and how a tag filter runs;
- what keeping the index up to date costs;
- the HTTP API and the CLI;
- bulk actions: cancel, retry or delete every job a filter matches, with a preview first;
- what watchers see (events, webhooks, the event stream), metrics, and the limits on abuse.

## Rules for a job's tags

Checked by `Conveyor` on every enqueue path (`enqueue`, `enqueueBulk`, each job of a flow), by
the `Scheduler` for a schedule's tags, and by the stores on every insert path and tag change. A
request that breaks them is a `ValidationError` (HTTP 400), and nothing of it is stored: a whole
bulk request or flow is refused.

| | Rule | Why |
| --- | --- | --- |
| Count | At most 10 distinct tags per job (`MAX_TAGS`) | "A few". It also bounds the row, each event's copy of the job, and the index entries (one per tag, below). |
| Length | 1-64 characters (`MAX_TAG_LENGTH`) | Room for ids and names (`customer:cus_8Hq2Lk`, `campaign:spring-2026`), but not for free text. |
| Characters | ASCII letters, digits and `_ . : -`, starting with a letter or digit (`TAG_PATTERN`) | The same alphabet as queue and job names. The bytes are the same on every backend (no Unicode normalisation or collation to disagree on). Tags are safe in URLs and comma-separated lists with no escaping. No NUL, which PostgreSQL can't store. |
| Case | Case-sensitive: stored as given, matched exactly; `Acme` and `acme` are two tags | External ids are often case-sensitive, and folding would merge them. A producer that wants case-insensitive tags lowercases them itself. |
| Duplicates | A repeated tag is kept once (its first occurrence); the order given is otherwise kept. `MAX_TAGS` counts distinct tags. | Tags are a set, and dropping a repeat loses nothing. |

## Where a job's tags come from

- **Enqueue, batches and flows.** `tags` on each request (each job of a batch or a flow has its
  own). Through the API, `tags` in the body of `POST /v1/jobs`, `/v1/jobs/bulk` and `/v1/flows`;
  through the CLI, `conveyor enqueue ... --tags a,b`.
- **Schedules.** A schedule has `tags` (`Scheduler.create`/`update`, `POST`/`PATCH /v1/schedules`,
  `conveyor schedule-add ... --tags a,b`), stored in `schedules.tags` (migration 34). Every job it
  enqueues, on a tick or a manual trigger, gets the schedule's tags as they are at that moment.
  Changing a schedule's tags changes its later jobs, not those it already made.
- **Retry** is the same job, so it keeps its tags.
- **A taken unique key.** An enqueue whose unique key is taken returns the job that holds the key,
  with that job's own tags.
- **Export and import** carry `jobs.tags`, `schedules.tags` and a webhook's tag filter like any
  other column, along with the history rows and events of earlier changes (`transfer.test.ts`). The
  import checks them as the stores check an insert, and refuses a file holding tags no path of
  Conveyor accepts (see "Abuse and limits"). The target's indexes are built by its own migrations,
  so a tag filter finds the same jobs on both sides.

## Changing an existing job's tags

`TenantStore.addJobTags(id, tags, now, audit?)` and `removeJobTags(...)`, on every backend;
`Conveyor.addTags(id, tags, actor?)` and `removeTags(...)` on top.

- **Rules.** The tags given follow the enqueue rules, repeats counted once, at most 10 per call.
  The result may have at most 10 tags; a change that would go over is refused whole, naming how
  many the job has and how many would be added.
- **At most 100 changes per job** (`MAX_TAG_CHANGES_PER_JOB`). Each change keeps a history row
  for as long as the job exists. The 101st change is refused (`LimitExceededError`, nothing
  written), and so is every later one: enqueue a new job instead. A change that changes nothing
  isn't counted.
- **Safe to repeat.** Adding a tag the job has, or removing one it hasn't got, changes nothing and
  is not an error. A change that changes nothing writes nothing: no history row, no event, no
  audit entry (the audit log only records changes).
- **Order.** New tags are appended in the order given; a removal keeps the others in order, so the
  tags after it move down a slot.
- **Any state.** A waiting, blocked, running, finished, dead or cancelled job can be changed. Only
  `tags` is written: not the state, the lease, or `updatedAt`. A blocked job's `updatedAt` is when
  it became blocked, and its time blocked is measured from it.
- **Atomic.** The job's tags are read, the change decided (`planTagChange`) and the new tags
  written in one transaction, in one `UPDATE` of the column. So no reader ever sees half a change,
  and the slot indexes change with the row: a tag filter sees the new tags as soon as the change
  commits.
  - SQLite: a write transaction, which holds the write lock.
  - PostgreSQL: the job's row is locked first (`FOR UPDATE`), so a concurrent change of the same
    job waits and then reads the committed tags. None is lost: the contract test that makes four
    changes at once fails on a real server without the lock.
- **Recorded**, in the same transaction, and rolled back with it (`outbox-contract.ts`):
  - a history row, `tags_changed` with `added` and `removed`;
  - a `job.tags_changed` event: the job with its new tags, its state as before, and `added` and
    `removed`. It is in the event log, on the bus and in `GET /v1/events`, but not sent to
    webhooks, which get job lifecycle events and flow verdicts only.
  - an audit entry, `job.tag` or `job.untag`, with the actor and the job's id. As everywhere in the
    audit log, ids only: the tags are in the event.
- **Tenants.** Another tenant's job is "not found", exactly like a job that doesn't exist, and
  nothing of it changes (`tenant-contract.ts`).

Not in the HTTP API or the CLI yet: they take and show tags, and filter by them, but don't change
an existing job's tags.

A job without tags has `tags: []`, never `null`. Omitting `tags`, passing `[]` and passing `null`
are the same, and every job from before migration 32 has `[]`.

The store checks too (`checkStorable`, on every insert path of both backends). It refuses tags
that break the rules or repeat a tag, whoever calls it. So the stored form is always one the
indexes below can rely on.

## Storage

**The columns (migrations 32 and 34).** `jobs.tags`, `TEXT NOT NULL DEFAULT '[]'`, holds the job's tags as
a JSON array in the form above. Every read of a job returns it (`SELECT *` through the shared
`toJob`), so reads need no join. An event's copy of the job, and a webhook body, carry the tags
only when the job has any (see "Events, webhooks and the event stream"). Export and import carry
the column like any other
(`transfer.test.ts`: the same tags, and the same filter results, on both sides).

**The archive (migration 36).** `job_archive.tags` has the same form. Retention's archive copies a
job's tags with the rest of the row and a restore puts them back, so an archived job comes back
exactly as it was; an archive export line has them in `job.tags`, and a line from before tags
existed imports with none. The archive is not listed by tag (no index).

**The indexes (migration 33): one index per tag slot.** A job's k-th tag (0-based) is its tag in
slot k. Each of the ten slots has an index of its own, the same on both backends:

```sql
-- SQLite
CREATE INDEX idx_jobs_tag_0 ON jobs (tenant_id, json_extract(tags, '$[0]'), id)
  WHERE json_extract(tags, '$[0]') IS NOT NULL;
-- PostgreSQL (PGlite too)
CREATE INDEX idx_jobs_tag_0 ON jobs (tenant_id, ((tags::json) ->> 0), id)
  WHERE ((tags::json) ->> 0) IS NOT NULL;
-- ... and so on up to idx_jobs_tag_9
```

- The key is (tenant, tag, job id). For one tenant and one tag, the index holds that tag's jobs in
  id order, which is the order `listJobs` pages in (ids sort by creation time). So a page is a
  short walk of the index, backwards from the cursor.
- The indexes are partial. Only jobs that have a k-th tag have an entry in index k, so an untagged
  job is in none of them, and a job with n tags has exactly n entries.
- They are indexes on expressions over `jobs.tags`, kept by the database itself. No code on the
  write path maintains them, and they can't disagree with the column.
- A query must write the expression the same way for the index to be used. Both stores do
  (`tagSlot` / `pgTagSlot`), and `schema-parity.test.ts` checks that both backends have the same
  ten indexes with the same keys.
- There is one slot per tag a job can have (`TAG_SLOTS = MAX_TAGS`). Raising `MAX_TAGS` means a
  migration that adds slot indexes.

**Why not a lookup table.** The obvious design is a `job_tags (tenant_id, tag, job_id)` table:
one index, and one row per tag. It isn't used because the SQL audit can't check it without a
change to `scripts/sql-audit.ts`, and this step must not change the script or add exemptions.
- The audit knows tables only from its own lists.
- A statement on `job_tags` alone would be misjudged: an insert binding the tenant would pass as
  a "lock-key".
- A join through `job_tags` would never be checked for its tenant condition.

Keeping the index on `jobs`, a table the audit already checks, means every statement of the
design is audited as it is. The price is in the costs below: ten indexes instead of one, and on
PostgreSQL, index work on every update of a tagged job. If the audit script learns about a
lookup table later, it is a migration away: it can be filled from `jobs.tags`.

## Filtering

`listJobs` (and `Conveyor.listJobs`) take, next to `queue`, `state`, `name` and `scheduleId`:

| Field | Meaning | Refused with a `ValidationError` |
| --- | --- | --- |
| `tags` | Jobs with these tags. At most 5 distinct tags (`MAX_FILTER_TAGS`); repeats count once; omitted or `[]` is no tag condition. | Not an array of strings; a tag that breaks the rules above (no job can have it); more than 5 distinct tags. |
| `tagMatch` | `"all"` (the default): every tag. `"any"`: at least one. | Anything else. |
| `createdFrom` | Created at or after this time. | Not a whole, non-negative number of ms since the epoch. |
| `createdBefore` | Created before this time. | The same; or not after `createdFrom`. |

Every condition given must hold. The same tags in two tenants are two sets of jobs: every part of
the query binds the tenant (`tenant-contract.ts` checks every mode and page, and a cursor taken
from another tenant's page).

**The query.** A tag filter is a union of *arms* (`tagArms` in `src/storage/shared.ts`). Each arm
is one walk of one slot's index, with every other condition of the filter, newest first, and cut
at the page size. The arms are merged by id, and the page's rows are then read by id:

```sql
SELECT * FROM jobs WHERE tenant_id = ? AND id IN (
  SELECT id FROM (SELECT id FROM jobs WHERE tenant_id = ? AND <slot 0> = 'a' AND <the other conditions>
                  ORDER BY id DESC LIMIT 51)
  UNION ALL ...                                   -- one arm per slot (and per tag, for "any")
  ORDER BY id DESC LIMIT 51
) ORDER BY id DESC
```

- **"all"** has 10 arms. Each walks one slot for the first tag, and requires the other tags on the
  rows it reads.
- **"any"** has 10 arms per tag, up to 50. The arm for tag j excludes jobs that have an earlier
  filter tag.
- In both, a job is found by exactly one arm: it holds a tag once, in one slot. So the union has
  no repeats, which would take page slots and break `nextCursor` (`store-shared.test.ts` checks
  this exhaustively over small tag sets).
- The `LIMIT` in each arm is what bounds the cost. Without it, PostgreSQL 16 chose to read every
  match and sort it. With it, both engines walk each slot index backwards and stop at the page:
  - PostgreSQL 16 and PGlite: a `Merge Append` of `Limit → Index Scan Backward`.
  - SQLite: a co-routine per arm doing `SEARCH ... USING INDEX idx_jobs_tag_k (tenant_id=? AND <expr>=? AND id<?)`.
- A page therefore reads at most (arms × page size) index entries **when every row an arm reads
  matches**: one tag, or several in "any" mode, and no other condition. Otherwise an arm reads
  entries until it has a page of rows that also pass the rest of the filter (the other tags in
  "all" mode, a state, a queue, a time range). A filter whose first tag is common and whose other
  conditions are rare reads every job with that tag. See "Abuse and limits".

Measured on 200,000 jobs, 160,000 of them with the tag, for a page of 51:

| | PostgreSQL 16, outer `LIMIT` only | PostgreSQL 16, `LIMIT` per arm | SQLite, `LIMIT` per arm |
| --- | --- | --- | --- |
| Time | 334 ms | 0.7 ms | 2-3 ms |
| Rows read | 106,667 | 51 | at most 51 per arm |

- Planning grows with the arms: about 2 ms for 10 arms and 12 ms for 50 on PostgreSQL 16. 100
  arms (10 tags in "any" mode) took 30 ms, which is why `MAX_FILTER_TAGS` is 5. A cap can be
  raised later without breaking anyone; it can't be lowered.
- "all" walks the first tag's entries and tests the others on each row. It is fastest with the
  rarest tag first.
- The outer query's tenant condition is a second guard: whatever an arm finds, only the tenant's
  rows are returned.
- The contract test "reads the tag slots' indexes" EXPLAINs the statement on each backend and
  checks that every slot's index is searched for the tag.

**Paging.** The cursor is the last id of the previous page, and each arm continues below it. Ids
never change and every new job gets a higher one. So no job is returned twice, and a job that
matches the filter throughout is never skipped, whatever is enqueued, changed or deleted between
pages.
- A job enqueued after the first page is newer than every cursor, so it is on none of the later
  pages.
- A deleted job is missing from the pages read after its deletion.
- A job that stops matching, such as a cancelled job under a `state: "waiting"` filter, isn't
  returned once it stops matching.

`store-contract.ts` pages through each mode while jobs are added, cancelled and deleted by
retention between pages.

## Cost of keeping the index up to date

Writes to the write-ahead log per job, with and without the ten slot indexes. Measured through
`Conveyor` on a file database (SQLite, WAL, no checkpoints) and on PostgreSQL 16
(`pg_current_wal_lsn()`), 300 jobs each.

| Operation | SQLite, no tags | SQLite, 3 tags | PostgreSQL 16, no tags | PostgreSQL 16, 3 tags |
| --- | --- | --- | --- | --- |
| create (enqueue) | no change (57.0 KB) | +13.6 KB, +24% (about one page per tag) | no change (2.3 KB) | +361 B, +15% |
| retry | no change | no change | no change | +327 B, +13% |
| delete (retention) | no change | +178 B | no change | no change at delete; dead entries later, for vacuum |

- **Untagged jobs cost nothing.** They are in none of the partial indexes. On PostgreSQL, each
  write of any job still evaluates the ten index predicates (a JSON read of `'[]'`), which is CPU
  only and doesn't show in these numbers.
- **A tagged job's create** adds one entry per tag. On SQLite each slot is its own B-tree, so that
  is roughly one more page written per tag in the commit.
- **Retry, and any other update of a tagged job.**
  - SQLite updates only the indexes whose columns change, and `tags` never does, so nothing.
  - PostgreSQL writes a new row version for every update that changes an indexed column (state,
    run time, lease), and with it a new entry in every index whose predicate holds. So each
    state change of a tagged job (claim, completion, failure, retry) writes its n tag entries
    again. A lookup table would have avoided that (see above).
- **Delete** (retention) removes the entries with the row. SQLite does it in the same statement;
  on PostgreSQL, vacuum reclaims them later.
- **Migration 14** builds the ten indexes over the existing jobs inside its transaction, which
  blocks writes to `jobs` while it runs (see upgrading.md).

**Adding a tag to an existing job, on PostgreSQL 16.** Measured through `Conveyor.addTags`
(which also writes the history row, the event and the audit entry), over 1,000 jobs, after a
warm-up round so that full-page writes don't dominate. Latency is on the development server of
`scripts/pg-dev.sh`, where a `SELECT 1` round trip took 0.65 ms.

| Job before | WAL per change | Of which the slot indexes | Time per change |
| --- | --- | --- | --- |
| no tags | 2.9 KB | 0.7 KB (its first entry) | 10 ms |
| 3 tags | 3.3 KB | 1.2 KB (all four of its entries, written again with the row) | 11 ms |
| has the tag already (no change) | 98 B (the row lock) | - | 3 ms |

That is the same order as cancelling a job (2.7-2.9 KB, 10-18 ms in the same run). Removing a tag
is the same kind of write (one `UPDATE` of the column), but wasn't measured separately. On SQLite (not measured here), a change writes the row and the
entries of its slot indexes, which are on the `tags` column; the job's other indexes are untouched.

**Deleting a job** (retention) leaves nothing of its tags in any index. SQLite removes the
entries with the row. PostgreSQL removes them at the next vacuum of `jobs`, and they are invisible
to every query before that. `store-contract.ts` deletes tagged jobs, including one whose tags were
changed, and counts each slot index's entries afterwards (on PostgreSQL, as VACUUM counts them).
The event log keeps its copies of the job, with its tags, until event retention deletes them; it is
not an index.

## HTTP API and CLI

- **Enqueue.** `tags` in the body of `POST /v1/jobs`, `/v1/jobs/bulk` and `/v1/flows`, and
  `--tags a,b` on `conveyor enqueue` and `conveyor schedule-add`. Bad tags: 400, or an error and
  exit code 1.
- **Views.** The API's job view has `tags`, and so do schedules (`GET /v1/schedules`). `conveyor
  jobs` has a TAGS column, and `conveyor job` and `--json` show `tags`.
- **Listing.** `GET /v1/jobs?tags=a,b&tagMatch=any&createdFrom=...&createdBefore=...`: a comma list
  (empty: no tag filter), `all` or `any`, and ISO-8601 times. The same on `conveyor jobs` with
  `--tags`, `--tag-match`, `--created-from` and `--created-before`.
- **Paging.** The API's `nextCursor` is signed, and bound to the tenant, the list and every
  filter.
  - The tags are bound as a set (sorted, without repeats), since their order doesn't change what
    matches. `tagMatch` is bound only with tags, with `all` as the default.
  - A cursor used with other tags, another match or another time range is refused (400).
  - A list without these filters is bound exactly as before, so cursors issued before keep
    working.
  - `conveyor jobs --cursor <id>` takes the previous page's `nextCursor` from `--json`. The CLI
    works on the database itself, so its cursor is the store's, the last job id of a page.

## Events, webhooks and the event stream

**What carries a job's tags.** Watchers see a job's tags wherever they see the job, but only when
it has some.
- **The event log.** Every job event's copy of the job (`data.job`: the job without its payload and
  lease token) ends with `tags` when the job has any. `schedule.fired` (`data`: `scheduleId`,
  `jobId`) ends with the tags of the job it enqueued (the schedule's), when there are any. A flow
  verdict has no job of its own, so no tags. The log is what `GET /v1/events` sends, live or
  replayed (`after`, `Last-Event-Id`), and what webhooks are fanned out from, on both backends:
  they all write through `eventRow` and read back through `toStoredEvent`.
- **Webhook bodies.** A job event's `data` (`id`, `queue`, `name`, `state`, `attempts`, `result`,
  `lastError`) ends with `tags` when the job has any. A flow verdict's `jobs` each end with their
  `tags` the same way.
- **The in-process bus** (`conveyor.events`) hands listeners the `Job` itself, whose `tags` is
  always an array (`[]` for none), as it has been since tags were added.

**A job without tags is recorded and sent exactly as before tags existed.** There is no `tags: []`
and no `tags: null`: the field is left out, so no receiver sees a change until a job has tags.
`test/unit/event-tags.test.ts` checks this byte for byte. For one event of every kind, it checks
the stored row, the stream's message and the webhook body against
`test/fixtures/untagged-events.json`, which the code from before tags produced from the same
events. A development build of this release, between migration 32 and this change, recorded
`"tags": []` for jobs without tags. Those events stay as written, and the filters below treat them
like events without the field.

**Filters.** A webhook (`tags` and `tagMatch` on `POST /v1/webhooks`, stored in `webhooks.tags` and
`webhooks.tag_match`, migration 35) and an event stream (`?tags=a,b&tagMatch=any`) can ask for the
events of jobs with some tags.
- **The job list's rules** (`checkTagFilter`):
  - at most 5 tags (`MAX_FILTER_TAGS`), each a valid tag; a repeated tag counts once;
  - `all` (the default) means every one of them, `any` means at least one;
  - matching is exact and case-sensitive (`tagsMatch`, the rule `listJobs` and bulk actions use).

  Bad input is a `ValidationError` (400). The store also refuses, on both backends, a webhook whose
  stored tags break the rules or repeat.
- **Combined with event types and queues**: an event must pass all three. Both webhooks and streams
  go through the same function, `eventMatches` (`src/events/filter.ts`), so a filter means the same
  thing in both.
- **Events without a job of their own:**
  - A flow verdict matches if any one of the flow's jobs is in the queues and has the tags.
  - `queue.paused` and `queue.resumed` never match a tag filter.
  - `schedule.fired` matches on its job's tags.

**When a job's tags change after an event was written.** The filter matches the tags **the event
recorded**: the job as it was when the event was written. It never reads the job's current tags.
- Events written before the change keep matching, or not matching, as they did:
  - A webhook that catches up later sends exactly what it would have sent at once.
  - A replayed stream sends exactly what the live stream sent.
  - Two dispatchers agree.
- Events written after the change match the new tags. The change itself, `job.tags_changed`,
  carries the new tags. A stream with the added tag gets it; webhooks never get it (not a webhook
  event).
- So adding a tag never sends a job's earlier events after the fact, and removing one never takes
  back events already delivered or pending. The events that follow are filtered by the new tags.
- Reading the current tags instead would cost a read per event at fan-out. The result would then
  depend on when a webhook or stream reads the event. A job deleted by retention would match
  nothing at all.
- **The exception is flow verdicts**, which record no tags. As with the queue filter, they are
  matched against the flow's jobs as read when the verdict is fanned out, or reached by the
  stream. A tag change between the verdict and that read changes whether it matches. A flow whose
  jobs retention has deleted matches no tag or queue filter.

Tests: `event-tags.test.ts` (every event kind; the rules, combined filters and flows, and tag
changes), `webhooks.test.ts` and `event-stream.test.ts` on SQLite and PGlite (bodies; all and any;
a tag changed before fan-out; replay and live giving the same events; bad input), and
`migrations.test.ts` (34 to 35).

**Cost.** Tags are matched in the process, after the events are read, like queues. Nothing is
indexed on `events`. A webhook or stream with a narrow tag filter still reads every event of its
tenant, as one with a narrow queue filter does. An event's size grows by its job's tags: at most
10 of 64 characters.

## Bulk actions

Cancel, retry or delete every job that matches a filter: the filters of job listing (`queue`,
`state`, `name`, `scheduleId`, `tags` with `all` or `any`, `createdFrom`/`createdBefore`), checked
the same way. `Conveyor.previewBulk` and `Conveyor.bulk`; `POST /v1/bulk/preview` and
`/v1/bulk/{cancel,retry,delete}`; `conveyor bulk preview|cancel|retry|delete`.

**What each action applies to.** An action only ever matches jobs in the states it applies to (a
`state` in the filter narrows that further).

| Action | Matches | Does, to each job |
| --- | --- | --- |
| `cancel` | unfinished jobs (blocked, delayed, waiting, active) | What `cancelJob` does. The lease ends, so the worker of a running job gets `LeaseLostError` on its next heartbeat or completion and its result is discarded. Dependents follow their policies, flow verdicts are recorded, the unique key is free, and the job no longer counts towards the job quota. |
| `retry` | dead and cancelled jobs | What `retryJob` does: dependents cancelled because of it come back. |
| `delete` | finished jobs (completed, cancelled, dead) | Deletes the job and its history, as retention does. |

- **Retry refusals.** A retry `retryJob` would refuse is skipped and counted: `unique_key` (a
  newer unfinished job holds the key) or `dependency` (a `fail` dependency is dead, cancelled or
  gone).
- **Retry and the job quota.** A retry that would take the tenant past its job quota is undone,
  and the call stops there (`stoppedBy: "quota"`); the rest are left for a later call.
- **Delete follows retention.** There is no single-job delete; retention is the only way a job is
  deleted today, and a bulk delete follows it. A job an unfinished job depends on is kept for it
  (skipped: `dependents`). The job's own edges and history go with it; edges to it stay, as after
  retention.
- **Delete and the rate quota.** If the tenant has an enqueue rate quota, a job created within the
  quota's window (the last minute) is kept (skipped: `rate_window`): deleting it would make room
  under the quota.
- **Deleting unfinished jobs.** Cancel them first, then delete them.
- **Usage and quotas** are counted from the rows, so they follow at once: a cancel frees a job
  quota slot, a retry takes one (and is checked against it), a delete drops the job from "made in
  the last minute".

**Preview.** How many jobs match (for an action: how many it would match), and the newest of them
as a sample (10 by default, at most 100). It changes nothing and records nothing.
- Counting is bounded: it counts at most 10,001 matches (`PREVIEW_COUNT_CAP` + 1), through the same
  index walks as a listing (the slot indexes, each cut at the cap, for tags). Past the cap it says
  "more than 10000" (`count: 10000, more: true`) instead of counting every row. Each arm may
  return up to 10,001 ids, so a preview reads at most arms × 10,001 index entries when every row
  matches, and more when rows must also pass other conditions (see "Abuse and limits").
- The count and the sample are two reads, so a job changing in between can make them disagree by
  that job.

**Execute: matched, then decided one job at a time.** One call is two store steps:
1. `bulkCandidates` reads the next batch: the newest matching jobs below the cursor, as they are
   then.
2. `applyBulk` acts on them in one transaction, deciding each job just before it is changed, on
   the job as it is at that moment (on PostgreSQL, locked). A job is acted on only if all of these
   hold:
   - it is unchanged since it was matched: in the same state and, if it is running, under the same
     lease (heartbeats don't count as a change); otherwise with the same `updatedAt`, which every
     transition moves, so a job claimed and released back to waiting has changed;
   - it still matches the filter (its tags may have changed, which doesn't move `updatedAt`);
   - it is in a state the action applies to.

   Any other job is skipped and counted as `changed`, and left exactly as it is: claimed,
   finished, cancelled or retried by someone else, given other tags, deleted.
- A job changed earlier in the same call is skipped the same way: for example, one cancelled as
  the dependent of another.
- Tests check this on every backend by changing jobs between the two steps, which is where
  another process's changes land.
- A retry runs under a savepoint: one refused, or undone by the quota, is undone alone. A cancel
  or a delete can't fail on its own, so on PostgreSQL it runs without one (SQLite, where a
  savepoint costs next to nothing, uses one for every job). Any other failure (a database error,
  the forced failure of `outbox-contract.ts`) rolls the whole call back, audit entry included.

**Batches.** One call changes at most `limit` jobs (100 by default, at most 500, `MAX_BULK_BATCH`),
counting the dependents changed with them: it doesn't start the next job once that many have
changed (`stoppedBy: "cap"`). A call can go past the limit only by the dependents of its last job,
as a single cancel of that job would. It returns how many it changed, how many dependents changed
with them, how many it skipped by reason, and `more` with a cursor. The cursor is the last job it
decided, so the next call starts below it and no job is decided twice in a pass.
- Skipped jobs that still match are not met again in the same pass. Starting again without a
  cursor meets them again.
- New jobs (newer than the cursor) are not part of a pass that has started.
- On the API, the cursor is signed and bound to the tenant, the action, the filter (tags as a set)
  and `all`. "Start from the newest again", after a call stopped before its first job, is a signed
  cursor too, so a client just passes `nextCursor` back while `more`.

**No filter.** A filter with no condition at all would match every job. It is refused
(`ValidationError`, 400) unless the caller says `all: true` (`--all`). A state on its own counts
as a condition.

**Locks on PostgreSQL.** On SQLite the call holds the write lock, and nothing else is needed. On
PostgreSQL a batch takes every lock it may need up front, in this order, before it changes anything:
1. the tenant's row, for a retry when the tenant has a job quota (`quotaLock`, the first lock of
   every quota-held write);
2. every job row the batch may lock, in one statement, `FOR UPDATE`, in id order (`lockBulkRows`):
   - cancel: the candidates, and every job their cancellation can reach (dependents, and through
     the blocked ones it cancels, theirs);
   - retry: the candidates, the dependents a retry brings back (cancelled because of it, and so
     on), and the candidates' dependencies;
   - delete: the candidates.
3. the unique keys of the jobs a retry brings back, sorted;
4. the flows of the swept jobs, sorted;
5. last, after its audit entry, the rows of its metrics (`metric_samples`, in key order; see
   "Metrics of bulk actions"). Two calls of one tenant and action then wait for each other only
   from that write to commit. Nothing else locks those rows, so this can't close a cycle.

It then decides each job on its locked row (read again only if the batch itself changed it, as
another's dependent), and runs the single action's own code (`cancelLocked`, `retryLocked`).
Those lock the same rows, keys and flows again, which never waits once the batch holds them.

Why up front: the single actions lock as they go (a job, then its dependents, then their flows).
Two batches doing that deadlocked on a real server. For example, one batch cancels A and then B
while the other cancels D and then C, where C depends on A and B on D. Each then waits for a
dependent the other holds. Taking everything in one order, before anything else, leaves no cycle.
A single action still locks as it goes, but in the same order: a job before its dependents (their
ids are greater, since a dependent is created after its dependency), and keys and flows after
rows. The one exception is `retryJob`, which locks the dependencies before the job, like the
batch's step 2.

A job can't join a batch's cascade once the rows are locked: a dependent is added or brought back
only under a lock on its dependency, which the batch holds. Rows the cascade won't touch in the
end (a blocked dependent that its dependency's cancellation releases, say) may be locked too:
more than needed, never less.

**Races on a real PostgreSQL server** (`bulk-races.test.ts`, `bulk-lock-order.test.ts`, sharing
`bulk-race-harness.ts`; run with `CONVEYOR_TEST_DATABASE_URL`, `scripts/pg-dev.sh`). Each
"process" is a store with its own pool. The competing calls of a round start together, and every
statement first waits a random 0-2 ms. Each test counts the rounds in which the calls really
overlapped and fails if fewer than a fifth did (in every run so far, all of them did). Deadlocks
and serialization failures are counted through the pool's retry hook (SQLSTATE 40P01, 40001),
and there must be none.
- `bulk-races.test.ts` (15 tests, 30 rounds each; `CONVEYOR_RACE_ROUNDS`). A bulk call against:
  - workers claiming (and a unique key being enqueued);
  - lease holders completing or failing;
  - single cancels;
  - single retries (and an enqueue of a key);
  - single retries of jobs it deletes;
  - dependents being enqueued on jobs it deletes (the batch starts 0-8 ms late, so that both
    outcomes occur, and the test checks that they did);
  - the filter's tag being removed (each action);
  - another bulk call (the same filter for each action, and overlapping tag filters);
  - single retries and an enqueue for a tenant's last quota slots (two bulk retries over the same
    jobs, or over jobs of their own).

  Every round checks that:
  - no job is acted on twice, or on a stale decision;
  - the counts add up;
  - every job ends as one action could leave it;
  - usage counts exactly the rows;
  - unique keys and quotas hold.
- `bulk-lock-order.test.ts` (8 tests, 60 rounds each). Batches over jobs that overlap: the same
  dead jobs and the dependents they cancelled; dependents of each other's jobs (crossed); jobs
  with dependents that are being cancelled one by one; the same flows, and the same unique keys,
  reached in opposite orders. A retry batch and a delete batch over the same jobs. Batches while
  workers finish their jobs' dependencies, flows and jobs.

Before the locks were taken up front (the file's first run, 60 rounds each):
- the crossed cancel batches deadlocked in all 60 rounds;
- the batches over shared flows deadlocked in all 60 rounds, and so did the batches over shared
  keys;
- the batches while workers finish jobs had no deadlock;
- in all, 181 transactions were aborted as deadlocks. The retry batches over dependents stopped in
  their first round on a wrong expectation in the test, which was later corrected.

The tests added later (single cancels of parents, dependencies completing, retry vs delete) fail
when the matching part of the up-front locking is removed (table below). After the change, no
run of either file has had a deadlock.

**Which lock or check each test depends on.** Each lock or check was removed on its own, and the
race tests that should notice were run (15 rounds):

| Removed | Result |
| --- | --- |
| row lock of the sweep (cancel / retry / delete) | fail: 6 / 3 / 3 tests (acted on twice, or on a stale decision) |
| dependents in the cancel sweep | fail: crossed cancel batches deadlock |
| dependencies in the retry sweep | fail: retry batch vs dependencies completing deadlocks |
| revived dependents in the retry sweep | fail: retry batch vs delete batch deadlocks |
| unique keys up front | fail: retry batches over shared keys deadlock |
| flows up front | fail: cancel batches over shared flows deadlock |
| the sweep in id order (reversed) | fail: cancel batch vs single cancels of the parents (17 deadlocks) |
| the tenant's row (quota lock) | fail: two bulk retries over jobs of their own go over the quota |
| "unchanged since matched" | fail: cancel vs claims, cancel vs completions |
| the filter checked again | fail: the three tag-removal tests |
| the savepoint around a retry | fail: the quota test |
| "delete keeps jobs with unfinished dependents" | fail: delete vs dependents being enqueued |
| the action's states checked again | the races pass; the contract test "never acts on a candidate in a state the action doesn't apply to" fails on every backend |
| reading a job again once the batch changed it | the races pass; the contract test "a job its batch changed earlier ... skipped" fails on every backend |
| the unique key's holder check in a retry | the races pass |

The passing ones:
- **The state check** only matters for candidates that were never in the action's states.
  `bulkCandidates` never hands out such a job, and "unchanged since matched" catches every job
  that moved since.
- **Reading a changed job again** matters only when a job the batch reaches as a dependent comes
  later in the batch. Candidates are decided newest first, and a dependent is newer than its
  dependency, so in a race it has already been decided. The contract test makes it happen with
  ids that don't follow creation order.
- **The holder check** is backed by the unique index. Without the check, the update fails on the
  index (23505), the savepoint undoes it, and the job is skipped as `unique_key`, the same
  outcome. The check gives a single `retryJob` its plain `ConflictError` message, which the
  contract tests check.

Three tests passed these removals at first and were changed so that they fail:
- The quota test ran its two bulk retries over the same jobs, so the row locks already made them
  take turns. It now also runs them over jobs of their own.
- Reversing the sweep's order went unnoticed because both batches in every test used the same
  order. The test "jobs with dependents cancelled one by one" was added, since a single cancel
  locks the dependency and then its dependent.
- The delete test never saw an insert win, because the batch locked its jobs first. The batch now
  starts 0-8 ms late, and the test checks that both outcomes occurred. In the last run, 54 jobs
  were kept for a dependent and 186 deleted.

**Timing-sensitive.** These are races: a run that passes shows the absence of a problem only for
the interleavings it produced. Overlap is measured, but which statement runs first inside the
overlap is up to the scheduler. A deadlock (had one remained) is detected after
`deadlock_timeout` (1 s), and the store runs the aborted side again, so the outcome checks alone
would not notice one. That is why the tests count them.

**Audit and events.**
- **One audit entry per call**, even when nothing matched: `jobs.bulk_cancel`, `jobs.bulk_retry`
  or `jobs.bulk_delete`, with the actor (token, `cli` or `library`) and the request id. Its target
  is the call's own id (returned as `id`). Its `details` (`audit_log.details`, migration 20) hold:
  - what was asked: the filter (as set, tags sorted), `all`, `limit`, `cursor`;
  - what was done: `matched`, `changed`, `dependents`, `skipped` by reason, `processed`,
    `stoppedBy`, `more`.

  Ids and counts only, as everywhere in the audit log.
- **Per-job events.** Each job's events are recorded in the call's transaction exactly as its
  single action records them, and published on the bus after commit (`event-log.test.ts` runs
  bulk calls in its every-path scenario): `job.cancelled` with the dependents' events, and
  `job.enqueued` for a retry and its revived dependents.
- **Delete records no event**, as retention records none.

**Cost, measured** on a table of 200,000 waiting jobs (50,000 with one tag, 500 with another), on
a SQLite file (WAL, no checkpoints) and on PostgreSQL 16 (`scripts/pg-dev.sh`, where a round trip
took 0.65 ms), through `Conveyor`. Previews are the median of 5; each batch ran once, for the
cancel action unless named.

| | SQLite | PostgreSQL 16 |
| --- | --- | --- |
| preview, common tag (more than 10,000 match) | 27 ms | 51 ms |
| preview, rare tag (500 match) | 5 ms | 10 ms |
| preview, queue only (more than 10,000 match) | 9 ms | 9 ms |
| one batch of 100 (cancel) | 20 ms, 2.9 KB of WAL a job | 0.43 s, 2.5 KB of WAL a job |
| one batch of 500 (cancel) | 87 ms, 2.2 KB a job | 1.8 s, 2.6 KB a job |
| one batch of 500 (retry) | 75 ms, 1.9 KB a job | 2.2 s, 2.4 KB a job |
| one batch of 500 (delete) | 41 ms, 1.5 KB a job | 0.95 s, 0.4 KB a job |

- **Previews** read about the cap's worth of index entries when the filter's index walk finds
  only matches, as in the table above, whatever the table's size. A filter that must skip rows
  (an action's states, a rare second tag) reads until it has 10,001 matches or runs out of rows.
  An example on SQLite, with 200,000 jobs with tag `common` and none dead: a retry preview of
  `common` took 266 ms, a retry batch 126 ms. See "Abuse and limits".
- **A batch on PostgreSQL** was about 4 ms a job in the table above, with some seven statements
  a job for a cancel: the read under lock, the savepoint, the update, the dependents, the history,
  the events, and the savepoint's release. That is faster than single cancels (10-18 ms each,
  measured the same way), because it commits once.
- **Statements combined since**, with no change in behaviour:
  - the swept rows are used as they are, and a job is read again only if the batch changed it;
  - only a retry has a savepoint;
  - a job's history row goes in with its events, in one statement (single cancels and retries
    too);
  - a delete is one `DELETE ... WHERE NOT EXISTS (unfinished dependents) RETURNING`.

  A cancel is now three statements a job (more with dependents or flows). On a batch of 100
  cancels, timed statement by statement on the same server: 7 statements a job, 1,681 ms; 3
  statements a job, 759 ms. The table above was not measured again.
- **Workers wait for a batch.** Its jobs are locked from the sweep until it commits, so a worker
  completing one of them waits about the batch's whole time. A probe completed a job of the batch
  as soon as the batch held its lock. The probe's wait, before and after the change above,
  measured alternately, two runs each:
  - batch of 100: 1,252 and 953 ms before; 381 and 206 ms after;
  - batch of 500: 6,227 and 1,874 ms before; 2,388 and 997 ms after.

  Statement latency in this sandbox is noisy (a completion alone took 11-50 ms), hence the spread.
  The default batch of 100 keeps the wait well under a second here. A smaller `limit` shortens it.
- **On SQLite** a batch holds the write lock for its time (90 ms for 500), during which other
  writers, claims included, wait.

**Tenants.** Every read and write binds the tenant. The same tags in two tenants are two sets of
jobs, and jobs of another tenant handed to `applyBulk` are "not found", so they are skipped as
`changed` and left alone. `tenant-contract.ts` checks every method and a whole scenario;
`api-tenants.test.ts` checks the routes and a cursor used by another tenant.

## Metrics of bulk actions

`/metrics` has five families for bulk actions, with the folded metrics (per tenant, the same in
every `serve`):

| Metric | Type | Labels | What |
| --- | --- | --- | --- |
| `conveyor_bulk_calls_total` | counter | `action`, `outcome` | batches (the apply step of a cancel, retry or delete call; previews aren't counted); `outcome` is `done` (nothing more matched), `more` (the batch was full or more matched), `quota` (stopped by the job quota), `failed` (rolled back) |
| `conveyor_bulk_jobs_changed_total` | counter | `action` | matched jobs changed |
| `conveyor_bulk_dependents_changed_total` | counter | `action` | dependents changed with them (cancelled, revived, released) |
| `conveyor_bulk_jobs_skipped_total` | counter | `action`, `reason` | matched jobs left alone, by `reason` (`changed`, `unique_key`, `dependency`, `dependents`, `rate_window`) |
| `conveyor_bulk_apply_seconds` | histogram | `action` | how long the apply step took, lock waits included; buckets 5 ms to 30 s |

**Counted once, when the batch commits.** Bulk calls record no events, so these aren't folded from
the log. `applyBulk` adds its call's samples (`bulkSamples`, `src/metrics/fold.ts`) to
`metric_samples` in its own transaction, right after its audit entry:
- a batch that commits is counted exactly once, and one rolled back not at all;
- a call that fails is counted as `failed`, with its time, in a transaction of its own after the
  rollback. That is best effort: if that write fails too, the call isn't counted, and the caller
  still gets the original error;
- the time runs from the start of `applyBulk` to that write. It includes waiting for the write
  lock (SQLite) or row locks, and a transaction run again after a deadlock (PostgreSQL). It
  excludes the commit and the candidate read (`bulkCandidates`) before the apply step.
- `metrics-fold.test.ts` checks every count on SQLite and PGlite, a forced failure included.

**Bounded series.** Tags are never labels, and neither is anything else a caller chooses:
- The labels are `action` (3 values), `outcome` (4) and `reason` (5 skip reasons), all from fixed
  lists in the code. A value outside them is refused.
- There is no `queue` label: a filter needn't name one, and the queue-label cap shouldn't be spent
  on it.
- So a tenant has at most 3 × 4 call series, 3 changed, 3 dependents, 3 × 5 skipped and 3
  histograms (each 12 buckets, `+Inf`, `_sum` and `_count`), however many tags, filters and calls.
  The total grows only with the number of tenants, as every folded metric does.
- Counts of zero add no sample, so a series appears only once something happened.
- `metrics-fold.test.ts` runs 40 calls with 40 different tags over 7 queues and finds five series.

What a particular call did (its filter with its tags, its counts) is in its audit entry
(`jobs.bulk_*`, `details`), not in metrics.

## Abuse and limits

What a careless or hostile caller can make Conveyor do with tags and bulk actions, and what bounds
it. A tenant's token is the hostile caller's way in: the HTTP API. The library and the CLI are the
application's and the operator's, and get the same checks. Tests: `abuse-limits.test.ts`,
`hostile-tags.test.ts`, `event-stream.test.ts` and `input-limits.test.ts`.

| What | What it costs | What bounds it |
| --- | --- | --- |
| Very many tags on one job | A bigger row, event copies and index entries (one per tag) | At most 10 tags (`MAX_TAGS`) of at most 64 characters, on every path, checked again by the stores; a request body is at most 1 MiB. A tag change can't take a job past 10 either. |
| One job's tags changed again and again | A history row, an event and an audit entry per change; the history row stays as long as the job | **New:** at most 100 changes per job (`MAX_TAG_CHANGES_PER_JOB`), then `LimitExceededError` (no HTTP route changes tags yet). The event log and the audit log have their own retention. |
| Many different tags across a tenant | Index entries: at most 10 per job | Nothing is kept per distinct tag: no tag table, no metric label, no per-tag row. So the number of distinct tags costs nothing by itself; the entries grow with the jobs, which the tenant's quotas bound (`maxUnfinishedJobs`, `maxEnqueuePerMinute`, then retention for finished jobs). A tenant without quotas can store as many jobs as it likes, with or without tags. No new limit. |
| A filter that matches huge numbers of jobs | Each call returns at most a page (at most 500), a batch (at most 500), or a count of 10,000 and a sample of 100; at most 5 tags, so at most 50 index walks | Bounded per call by those caps. |
| A filter that reads many jobs to find few | A common tag first in "all" mode, or a tag with a rare state or queue: the walk reads every job with the tag (measured above: 130-270 ms for 200,000 on SQLite) | On PostgreSQL, `statement_timeout` (`CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS`, 30 s). **New:** the API answers a statement it stopped with 503 `query_timeout`, saying to narrow the filter, instead of a 500. On SQLite nothing stops a statement (`node:sqlite` can't interrupt one). For bulk calls, the rate limit below. `GET /v1/jobs` has no rate limit, as before tags (a `name` filter alone reads the same way). |
| Many bulk calls in a row | Up to 500 jobs changed a call, each under its locks, plus the history, events and audit entry; a retry and cancel loop never ends | **New:** `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` (default 60, `0` no limit): previews and batches together, per tenant, per `Conveyor` (in `serve`, per tenant and process). Over it, 429 `limit_exceeded` with `Retry-After`; refused input doesn't count. The job quota also stops a retry batch. |
| Previews of huge matches | A count of up to 10,001 matches: at most 50 × 10,001 index entries when every row matches, more when rows must pass other conditions | The cap (`PREVIEW_COUNT_CAP`, 10,000), `statement_timeout` on PostgreSQL, and the bulk rate limit (previews count). |
| Tag filters on webhooks | Every event of the tenant is read once per webhook and matched in memory (at most 5 tags against at most 10); a flow verdict reads its flow's jobs once a page | At most 5 tags a filter. Webhooks per tenant: the `maxWebhooks` quota (unlimited unless set). |
| Tag filters on the event stream | The same per stream | At most `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) streams per process. **New:** at most `CONVEYOR_STREAM_MAX_PER_TENANT` (50, half the default per process) of them for one tenant, then 429 `limit_exceeded`, so one tenant can't take every stream. |

**Quotas and suspension: the same as for single calls.**
- A bulk retry is held to `maxUnfinishedJobs` exactly as single retries are: it stops at the quota
  (`stoppedBy: "quota"`), and a single retry after it is refused.
- Neither a bulk retry nor a single retry counts towards `maxEnqueuePerMinute` (no job is created).
  A bulk delete keeps the jobs made within the rate quota's window.
- A tagged enqueue counts like any enqueue. A tag change creates no job, so no quota applies to it,
  as none applies to a cancel.
- A suspended tenant's tokens get 403 on every route. In the library, every method of its store
  view is refused: bulk previews and batches, tag changes, listing by tag, webhooks with tag
  filters. **New:** its event streams end too, whether live or catching up, and its reconnect gets
  403. Before, a stream opened before the suspension kept sending events. Suspended through the
  same process, the streams end at once; through another one, within the tenant check's interval
  (2 s).

**The same tags on every path.** A tag is checked by the same function wherever it comes from.
- **A job's tags:** `enqueue`, batches, flows, tag changes, schedules, over the library, HTTP and
  the CLI.
- **A tag filter:** listing, bulk actions, webhooks and the event stream.
- **An import**, which holds the stored form.

`hostile-tags.test.ts` feeds 7 good tags and 20 hostile ones (spaces at either end, a leading `-`,
`/`, quotes, `%20`, non-ASCII letters, an emoji, NUL, newline, tab, 65 characters, 100,000
characters), and lists that are too long, to 25 paths. Each path accepts exactly the good ones and
stores nothing else. Two things were fixed to get there:
- **The CLI trimmed and dropped empty pieces of `--tags`**, so `--tags "a, b"` and `--tags a,,b`
  were accepted while `?tags=a,%20b` was refused. Both now split a comma list the same way
  (`commaTags`): every piece is a tag as it is, and a list given empty means no tags.
- **The import checked no tags.** An export edited, or written outside Conveyor, could load
  tags that break the rules, more than 10, repeats or non-JSON into PostgreSQL, where the slot
  indexes and filters don't expect them. It now refuses such a row, naming it, and imports
  nothing.

The one difference, on purpose: a caller's repeated tag counts once, but the stored form (a
store's insert, an import) refuses a repeat, since Conveyor never stores one.

The other filter fields agree across paths too. A state, queue or job name no job can have is
refused everywhere (`unknown state`, `invalid queue name`, `invalid job name`), as a tag no job can
have is. Before, an invalid queue or job name gave an empty result on every path, and an unknown
state gave one in the library (the API and the CLI refused it). A time that isn't ISO-8601, or is
before 1970, is refused by the CLI with the API's message (`isoTime`).

## Walkthrough: the feature as a user meets it

Done once for this note, on a fresh database each time: a SQLite file, and a new schema on
PostgreSQL 16 (`scripts/pg-dev.sh`). Everything went through a real `serve` runtime
(`createRuntime`) and its HTTP API with a tenant's admin token. The only exception is tag changes,
which have no route and went through `Conveyor`. `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` was 8.
The two backends gave the same results at every step; only the timings differ.

1. **A webhook and two streams with tag filters**, made first:
   - the webhook with `tags: ["customer:42"]`, events `job.enqueued` and `job.cancelled`
     (201, `tagMatch: "all"` by default);
   - `?tags=customer:42` and `?tags=vip,customer:7&tagMatch=any` (200).
2. **Enqueue.** Jobs a (`customer:42`, `vip`), b (`customer:42`), c (`customer:7`), and d and e
   with no tags (`tags: []` in the job view). `tags: ["no spaces"]` got 400, naming the tag.
3. **Filter.**
   - `?tags=customer:42` returned b, a (newest first).
   - `?tags=customer:42,vip` returned a.
   - `?tags=vip,customer:7&tagMatch=any` returned c, a.
   - An unknown tag returned nothing.
   - `?tags=a,%20b` got 400 (`invalid tag " b"`).
4. **Change tags** (`Conveyor.addTags`/`removeTags`). d got `customer:42`, and a lost `vip`.
   Removing `vip` again changed nothing and recorded nothing. a's history is `enqueued`,
   `tags_changed`. The audit log has `job.tag` and `job.untag`. `?tags=customer:42` now returned
   d, b, a.
5. **Bulk, filter `tags: ["customer:42"]`.**
   - A cancel preview counted 3 (sample d, b).
   - cancel changed 3, retry 3, cancel again 3, delete 3; nothing was skipped.
   - A call without a filter got 400 (`needs a filter ... pass all: true`).
   - e and c were left.
   - Four `jobs.bulk_*` audit entries, each with `details.changed = 3`.
6. **The webhook** received 11 bodies:
   - `job.enqueued` for a and b only (d had no tags when it was enqueued, so its enqueue event
     doesn't match), every one ending with `tags`;
   - `job.cancelled` for d, b and a;
   - `job.enqueued` again for d, b and a (the retry);
   - `job.cancelled` for d, b and a.

   a's bodies after the change carry `["customer:42"]`, without `vip`.
7. **The streams.** The `customer:42` stream got the same events as the webhook, plus the two
   `job.tags_changed` events, each carrying the new tags. The `any` stream got only the
   enqueues of a and c: a's tag change left it without `vip`, so its later events match neither
   tag. This is the rule of "Events, webhooks and the event stream".
8. **Metrics** (`GET /metrics` with the tenant's token):
   - `conveyor_bulk_calls_total`: `cancel`/`done` 2, `retry`/`done` 1, `delete`/`done` 1;
   - `conveyor_bulk_jobs_changed_total`: cancel 6, retry 3, delete 3;
   - `conveyor_bulk_apply_seconds_count`: 2, 1, 1;
   - no dependents series (nothing to count), and no preview in any of them.
9. **The bulk call limit.** Five calls had been made (the refused one without a filter doesn't
   count). Three more previews went through; the next got 429 `limit_exceeded`, with
   `Retry-After: 7`, `retryAfterMs` about 6,500 and the setting's name in the message.
10. **The preview cap.** In a second tenant (its own limit), 10,050 jobs with one tag were
    enqueued: 1.3 s on SQLite, 3.2 s on PostgreSQL. A preview said `count: 10000, more: true,
    cap: 10000`, in 291 ms on SQLite and 76 ms on PostgreSQL.
11. **Suspension while streams are open.** A system token suspended the tenant (`PATCH`, 200).
    - Its three open streams ended within 51 ms (SQLite) and 40 ms (PostgreSQL).
    - A reconnect got 403 `tenant_unavailable`, and so did `GET /v1/jobs`.
    - A library bulk preview was refused with `tenant acme is suspended`.
    - Resumed, it worked again.

**What didn't match, fixed:**
- **Step 11, first run:** the library preview was refused with "too many bulk action calls"
  instead of "tenant acme is suspended". The tenant's calls for the minute had been used up, and
  the limit was checked before the tenant. `Conveyor` now checks the tenant first (the gate's
  cached check), so a suspended tenant is told so, and its refused calls take nothing from the
  limit (`abuse-limits.test.ts`).
- **`conveyor_bulk_calls_total`** was described as counting "bulk action calls", but previews
  aren't counted (step 8). It now says batches.

## Summary

**What was built.**
- **Tags** on jobs and schedules: up to 10, with the same rules on every path. A tag can be added
  to or removed from an existing job, at most 100 times per job.
- **Listing by tag** (all or any, with a time range) through ten partial indexes, one per tag slot,
  on SQLite, PGlite and PostgreSQL.
- **Bulk cancel, retry and delete** by filter, with a preview. Each batch runs in one
  transaction, and a job that changed since it was matched is skipped. There is one audit entry
  per call and metrics per batch.
- **Tags where watchers look:** the tags in events and webhook bodies (only when a job has some),
  and tag filters on webhooks (migration 35) and the event stream.
- **Limits on abuse:** bulk calls per minute, streams per tenant, changes per job, a 503 for
  PostgreSQL's statement timeout, and checks on import. Migrations 13 to 17.

**What was decided, and why.**
- **Tags are stored in one JSON column, with one index per slot**, not in a table of tags:
  reads need no join, and the database keeps the indexes itself.
- **A tag filter is a union of index walks**, each with a `LIMIT`, so the common case reads about
  a page.
- **Bulk actions are decided job by job, on the row as it is under its lock.** On PostgreSQL,
  every lock a batch needs is taken up front, in one order: there were deadlocks before, and none
  since.
- **Event filters match the tags the event recorded**, not the job's tags now, so replay, live
  streams and late webhooks agree. Flow verdicts are the exception: they go through the flow's
  jobs.
- **A job without tags is recorded and sent byte for byte as before.**
- **Bulk metrics have only fixed labels**, so there are never tags in labels.
- **Rate limits count per process**, like queue rate limits.
- **The stored form refuses repeated tags; callers' repeats count once.**

**What is slow or timing-sensitive.**
- **A filter that must skip rows** (a common first tag in "all" mode, an action's states)
  reads every job with the tag: 130-270 ms for 200,000 on SQLite. On PostgreSQL, only the
  statement timeout stops it.
- **A bulk batch on PostgreSQL** holds its jobs' locks for its whole time, so a worker completing
  one of them waits that long. That was 0.2-2.4 s in the measurements, and the sandbox's latency
  was noisy.
- **Migration 14** builds ten indexes and blocks writes to `jobs` on PostgreSQL while it runs.
- **The race tests** (`bulk-races`, `bulk-lock-order`, and the older `postgres-races`, `quota-races`
  and `claim-race`) need a real server, and they only show the interleavings they produced.
  - In the final runs every round overlapped (30/30, 60/60) and there were no deadlocks.
  - Durations varied a lot: `bulk-lock-order` took 115-340 s over four runs on the same code.
  - `postgres-races`' "pause in one tenant" test is timing-based. It failed twice earlier, on this
    code and on the code from before tags. It passed in the final run.
- **Suspension reaches an open stream** within the tenant check's interval (2 s) when it is made
  by another process.

**What is left open.**

- **Changing an existing job's tags through the HTTP API or the CLI** (the store and `Conveyor`
  have it).
- **Changing a webhook's tag filter** (or its queues and events): delete it and create another.
  There is no update of a webhook yet.
- **Indexed event filtering.** Tag (and queue) filters of webhooks and streams read every event
  of the tenant and match in the process.
- **`job.tags_changed` for webhooks**: it stays an event-log and stream event.
- **A single-job delete**, and a `job.deleted` event (a bulk delete, like retention, records none).
- **A bound on rows read to find few matches on SQLite**, and a rate limit on `GET /v1/jobs`
  (see "Abuse and limits"). PostgreSQL has its statement timeout.
- **Rate limits shared across processes.** The bulk call limit and the stream cap are per
  process, like queue rate limits: N `serve` processes allow N times as much.
