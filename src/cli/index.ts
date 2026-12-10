#!/usr/bin/env node
import { closeSync, createReadStream, createWriteStream, existsSync, fchmodSync, openSync, readFileSync, realpathSync, writeFileSync, writeSync, type WriteStream } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { Broker } from "../broker/broker.js";
import { Maintenance } from "../broker/maintenance.js";
import { loadConfig, quotaDefaults } from "../core/config.js";
import { Conveyor } from "../core/conveyor.js";
import { createLogger } from "../core/logger.js";
import { BATCH_STATES, JOB_STATES, type Batch, type BatchState, type FailurePolicy, type Flow, type FlowRequest, type JobState, type PurgeResult, type QueueRetention, type QueueSettings, type ReplayFilter, type ReplayResult, type Page, type Scope, type WorkerStatus } from "../core/types.js";
import type { QueueSettingsImportResult } from "../core/queue-settings-transfer.js";
import type { QueueRetentionPatch } from "../storage/store.js";
import { createRuntime } from "../runtime.js";
import { Scheduler } from "../scheduler/scheduler.js";
import { chooseStore, createStore } from "../storage/create-store.js";
import type { PostgresStore } from "../storage/postgres/postgres-store.js";
import { exportSqlite, ImportMismatch, importPostgres, type ImportReport } from "../storage/transfer.js";
import { SqliteStore } from "../storage/sqlite-store.js";
import type { Store } from "../storage/store.js";
import { createSystemToken, createToken, revokeToken, rotateToken } from "../api/auth.js";
import { breakerBody, withBreaker } from "../api/serialize.js";
import { shown } from "../util/text.js";
import { NotFoundError, ValidationError } from "../core/errors.js";
import { parseInstant } from "../core/hours.js";
import { DEFAULT_TENANT, DEFAULTED_QUOTAS, effectiveQuotas, tenantId, type DefaultedQuota, type QuotaDefaults, type TenantId, type TenantJobLogCaps, type TenantQuotas, type TenantUsage } from "../core/tenant.js";
import { AUDIT_ACTIONS, BULK_ACTIONS, TAG_MATCHES, type AuditAction, type AuditActor, type AuditInput, type BulkAction, type BulkFilter, type TagMatch } from "../core/types.js";
import { HandlerRegistry } from "../worker/handlers.js";
import { Worker } from "../worker/worker.js";
import { EventSequencer } from "../events/sequencer.js";
import { cliJson, print, table } from "./output.js";
import { commaTags, isoTime } from "../util/validate.js";
import { followLogs, printLogs, printSummary, type LogsOutput } from "./logs.js";
import { parseJobLogFilters, type JobLogFilterText } from "../core/job-logs.js";

const HELP = `conveyor - background job queue

Usage: conveyor <command> [options]

Server
  migrate [--status] [--dry-run]        create or upgrade the database; --status shows applied
                                        and pending migrations, --dry-run what would run
  serve                                 run API, scheduler, reaper and webhooks
  worker --handlers <file> --queues a,b [--concurrency n]
         [--name name] [--label l ...] [--worker-version v]
                                        with --name or --label the worker registers, heartbeats,
                                        runs jobs that require its labels, and exits once an
                                        operator has drained it

Jobs
  enqueue <queue> <name> [--payload json] [--delay ms] [--priority n] [--unique key]
          [--depends-on id,id] [--on-failure fail|ignore|continue] [--traceparent value]
          [--group name]                takes turns with the queue's other groups
          [--batch id]                  add the job to an open batch
          [--label l ...]               labels a worker must have to run it (repeat for several)
          [--concurrency-key key]       a concurrency group of the queue (see group-limit-set)
          [--tags a,b]                  at most 10 tags: A-Z a-z 0-9 _ . : -, 1-64 characters
          [--expire-after duration | --expires-at time]
                                        start deadline: from when the job becomes runnable (0:
                                        none, even if the queue has a default), or an ISO time
  jobs [--queue q] [--state s] [--concurrency-key key] [--limit n] [--tags a,b] [--tag-match all|any]
       [--created-from iso] [--created-before iso] [--cursor id]
                                        s: blocked, delayed, waiting, active, completed, dead,
                                        cancelled or expired; newest first; --tags: jobs with all
                                        (or any) of them; --cursor: the nextCursor of the previous
                                        page (--json)
  job <id>                              show a job and its history
  explain <id>                          why a job hasn't started (or what it is doing): what
                                        holds it back, in the order a claim checks it
  bulk preview [filters] [--action cancel|retry|delete] [--sample n]
                                        how many jobs match (up to 10000) and the newest of them
  bulk cancel|retry|delete [filters] [--limit n] [--cursor id] [--all]
                                        one batch (default 100, at most 500); filters: --queue q
                                        --state s --job name --tags a,b --tag-match all|any
                                        --created-from iso --created-before iso; with no filter
                                        at all, --all is required; prints how to go on
  cancel <id>
  retry <id> [--expire-after duration | --expires-at time]
                                        requeue a dead, cancelled or expired job; a new deadline
                                        replaces its own (needed once an --expires-at has passed)

Workers (the registry: workers started with --name or --label)
  workers [--state s] [--label l] [--limit n]
                                        registered workers (default 50), by id; states: active,
                                        draining, stale (missed heartbeats), left
  worker-show <id>                      a worker and the jobs it is running
  worker-drain <id> [--timeout ms]      it takes no new job; jobs still running after --timeout
                                        (default CONVEYOR_DRAIN_TIMEOUT_MS) are handed over
  worker-resume <id>                    put a draining worker back in service
  unroutable [--limit n]                waiting jobs whose labels no active worker has
  labels: 1-63 lower case letters, digits and _ . : = - (e.g. gpu, region=eu); a job requiring
  labels runs only on a registered worker that has all of them; one requiring none runs anywhere
  e.g.  worker --handlers h.js --queues render --name gpu-1 --label gpu --label region=eu
        enqueue render frame --label gpu
        workers --state active --label gpu    (ids: host:pid:random; --name is for display)
        worker-drain <id> --timeout 60000     then worker-show <id> until it has left

Job logs (what handlers wrote with ctx.log)
  logs <id> [--attempt n] [--min-level debug|info|warn|error] [--limit n] [--json]
                                        print a job's log lines (all, or the first --limit);
                                        --json: one JSON object per line
  logs <id> --follow [--attempt n] [--min-level level] [--json]
                                        print them, then new ones as they come, until no more
                                        can (the job finished, or --attempt is over); Ctrl-C stops
  logs-summary <id> [--json]            lines per level, dropped and pruned lines, bytes against
                                        each cap, first and last line's times

Flows
  flow-submit <file.json>               submit a flow ({"jobs": [...]}); - reads stdin
  flow <id>                             show a flow's status and jobs
  flow-cancel <id>                      cancel a flow's unfinished jobs

Batches
  batch-create [--name n] [--metadata json] [--callback-queue q --callback-name n [--callback-data json]]
                                        create an open batch (add jobs with enqueue --batch)
  batch-show <id>                       show a batch's state and counts
  batch-list [--state s] [--limit n]    list batches, newest first
  batch-close <id>                      close a batch: no more jobs; it finishes when they have
  batch-cancel <id>                     cancel every unfinished job of a batch at once
  batch-retry <id>                      retry every dead or cancelled job of a batch at once

Moving to PostgreSQL
  export [--out file]                   write the SQLite database (--db / CONVEYOR_DB) to a file
                                        (default: stdout), streamed
  import <file|->                       load an export into the (empty) PostgreSQL schema of
                                        CONVEYOR_DATABASE_URL, in one transaction, and verify it;
                                        workers aren't imported: they register when started there
  import <file|-> --verify-only         compare an import with its export, changing nothing

Queues
  queues                                list queues with counts
  pause <queue> | resume <queue>
  queue-set <queue> [--concurrency n] [--rate-max n] [--rate-interval ms] [--max-attempts n]
            [--group-concurrency n] [--group-rate-max n] [--group-rate-interval ms]
            [--aging duration]
                                        limits; per group: each group of the queue on its
                                        own (0 clears a limit); --aging 10m: a job ready that
                                        long counts as the highest priority in its group
                                        (0 or none: off)
            [--default-expire-after duration]   deadline of jobs enqueued without one (0 clears it)
  groups <queue> [--limit n] [--cursor c]
                                        a queue's groups: waiting, running, at a limit, last
                                        served (--cursor: the nextCursor of --json)
  queues-export [--out file]            the tenant's fairness settings (rate limits, per-group
                                        limits, aging) as JSON: configuration, no runtime state
  queues-import <file|->                apply such a file to the tenant's queues, all or nothing
  breaker <queue>                       show a queue's circuit breaker: settings and state
  breaker-set <queue> [--failure-rate r] [--min-calls n] [--window ms] [--cooldown ms]
              [--max-cooldown ms] [--probes n]
                                        turn it on, or change these settings (the others are kept)
  breaker-open <queue>                  force it open (nothing is handed out) until it is reset
  breaker-reset <queue>                 close it, with an empty window
  breaker-off <queue>                   turn it off
  (conveyor <command> --help: more on queue-set, groups, queues-export and queues-import;
   docs/fairness.md: the operator's guide)
  dlq <queue> [--retry]                 list (or retry) dead jobs
  queue-hours <queue>                   show a queue's hours and whether it is open now
  queue-hours-set <queue> <file.json|-> set a queue's hours from JSON ({"timezone", "weekly",
                                        "blackouts"}); - reads stdin. Or from flags:
  queue-hours-set <queue> --tz zone [--weekly days@HH:MM-HH:MM]... [--blackout start/end[/label]]...
                                        days: mon,tue or mon-fri; times: to at or before from
                                        ends the next day; start/end: ISO 8601 with Z or an
                                        offset. Either way the hours are replaced as a whole
  queue-hours-clear <queue>             remove a queue's hours (open whenever it isn't paused)
  queue-hours-preview <queue> [--from time] [--count n]
                                        the next n (default 5, at most 20) openings and closings

Retention, archive, replay and purge (docs/retention.md)
  retention <queue>                     a queue's retention: max age and count per state, archive
  retention-usage [queue]               jobs by state, archive size, oldest finished and dead job
                                        (every queue of the tenant without one)
  retention-set <queue> [--completed-age d] [--cancelled-age d] [--dead-age d]
                [--completed-max n] [--cancelled-max n] [--dead-max n] [--archive on|off]
                                        ages: a duration (7d), keep (never by age) or default
                                        (CONVEYOR_RETENTION_MS; dead jobs: kept); counts: a
                                        number or none
  archive <queue> [--limit n] [--cursor c]    archived jobs, newest first
  archive-restore <job-id>              put an archived job back (its finish time: now)
  archive-export <queue> [--out file] [--older-than d] [--limit n]
                                        archived jobs as JSON lines (default: stdout)
  archive-import <file|->               read an export back into this tenant's archive;
                                        jobs that exist already are skipped
  archive-purge <queue> [--older-than d] [--confirm n] [--limit n]
  replay <queue> [--error text] [--min-attempts n] [--died-before t] [--died-after t]
         [--ids id,id] [--dry-run] [--limit n] [--rate n] [--cursor c]
                                        dead jobs back to waiting; --limit: jobs a run looks at
                                        (default 1000), --rate: per second
  purge <queue> [replay's filters] [--confirm n] [--limit n]
                                        delete dead jobs for good
  (purges: without --confirm, only shows how many would go; --confirm must be that number, and
   they go in one transaction, at most --limit of them. times t: an ISO time, or a duration ago,
   e.g. 2h. conveyor <command> --help shows one command's help)
Concurrency groups (a queue's jobs with the same --concurrency-key; see docs/concurrency-groups.md)
  group-limit-set <queue> <key> <limit> at most <limit> of the group's jobs run at once (1 or more)
  group-limit <queue> <key>             show a group's limit
  group-limits [--queue q] [--limit n] [--cursor c]
                                        list limits (every queue's, or one's), in key order
  group-limit-rm <queue> <key>          remove a group's limit (the group is unlimited then)
  held <queue> [--limit n] [--count-cap n]
                                        the queue's full groups and how many waiting jobs each
                                        holds back (at most --limit groups, default 50; counted up
                                        to --count-cap, default 10000)

Schedules
  schedules
  schedule-add <name> --queue q --job name --cron "expr" [--tz zone] [--payload json] [--skip-overlap]
               [--concurrency-key key]
               [--tags a,b]             tags for every job the schedule enqueues
  schedule-rm <id>

Tenants (every job, queue, schedule, webhook and token belongs to one; existing data is "default")
  tenants [list]
  tenants create <id> [--name "Display name"] [--max-jobs n ...]
                                        ids: a-z, 0-9, "_" and "-", at most 63; quota options
                                        as for tenants quota
  tenants suspend <id> | tenants resume <id>    a suspended tenant's tokens get 403
  tenants quota <id> [--max-jobs n] [--max-schedules n] [--max-webhooks n] [--max-tokens n]
                     [--max-enqueue-rate n]    limits (a number, or unlimited); unset: unlimited
                     [--max-open-batches n] [--max-jobs-per-batch n]
                                               (a number, or default: the deployment's)
                     [--max-workers n] [--max-labels-per-job n]
                                        (a number, or default: CONVEYOR_MAX_WORKERS and
                                        CONVEYOR_MAX_LABELS_PER_JOB; unset: the default)
  tenants usage <id>                          counts against the quotas
  tenants log-caps <id> [--line-bytes n] [--attempt-bytes n] [--job-bytes n] [--tenant-bytes n]
                                        the tenant's own job log caps (a number of bytes, or
                                        default: the server's CONVEYOR_JOB_LOG_MAX_* setting);
                                        without options: show them

Audit log
  audit [--tenant id] [--limit n] [--action name]
                                        a tenant's audit log (default: the default tenant),
                                        newest first (default 50); actions: token.create, ...

Tokens (the API refuses every request until a token exists: create the first one here)
  tokens create <name> --scopes jobs:read,jobs:write,workers,metrics,admin [--tenant id] [--expires-in 30d]
  tokens create <name> --system [--expires-in 30d]
                                        a system token: manages tenants and mints their tokens
                                        through /v1/tenants, and can't touch any tenant's jobs
  tokens [list] [--tenant id | --system]
  tokens revoke <id> [--tenant id | --system]
  token-create <name> --scopes ... [--expires-in 30d]   (as tokens create)
  token-rotate <id> [--grace 1h] [--expires-in 30d]
                                        a new secret for the token (same name and scopes); the
                                        old one keeps working for --grace (default: stops now)
  token-revoke <id>
  (durations: a number with s, m, h or d)

Global options
  --db <path>     SQLite database file (default $CONVEYOR_DB or ./conveyor.db)
  --tenant <id>   the tenant a command works in (default: default), for every command that
                  reads or changes a tenant's jobs, queues, schedules or tokens; refused by
                  serve, migrate, export, import and tenants

PostgreSQL: set CONVEYOR_DATABASE_URL=postgres://... (needs the "pg" package; --db is then an
error). CONVEYOR_DATABASE_SCHEMA picks the schema (default conveyor).
  --json          machine-readable output
`;

/** More on the fairness commands: `conveyor <command> --help`. */
const FAIRNESS_HELP: Record<string, string> = {
  "queue-set": `conveyor queue-set <queue> [settings]   change a queue's settings (only those given)

  --concurrency n            jobs of the queue running at once, across all processes (0: no limit)
  --rate-max n               claims per --rate-interval, across all processes (0: no limit)
  --rate-interval ms         the rate limit's window; required with --rate-max
  --max-attempts n           default attempts for new jobs (1 or more)
  --group-concurrency n      jobs of one group running at once, for each group (0: no limit)
  --group-rate-max n         claims of one group per --group-rate-interval, for each group (0: no limit)
  --group-rate-interval ms   the group rate limit's window; required with --group-rate-max
  --aging duration           a job ready this long (30s, 10m, 2h, 1d) counts as the highest
                             priority in its group; 0 or none turns aging off
  --tenant id                the tenant (default: default)
  --json                     only the settings, as JSON

Prints what changed (stderr) and the queue's settings (stdout, JSON). A setting left unset is
absent from the settings. Refused values exit 1 and change nothing. Recorded in the audit log
(queue.update, with old and new values). See docs/fairness.md.
`,
  groups: `conveyor groups <queue> [--limit n] [--cursor c] [--tenant id] [--json]

A queue's groups (jobs without a group are not one here), by name: each with its jobs waiting and
running, whether it is at its group concurrency or rate limit now, and when it was last served.
--limit: at most 500 (default 50). A longer list prints the --cursor of the next page (with --json:
nextCursor). Exits 1 if the tenant is suspended or doesn't exist. See docs/fairness.md.
`,
  "queues-export": `conveyor queues-export [--out file] [--tenant id]

The tenant's fairness settings as JSON (format conveyor-queue-settings, version 1): for each of its
queues, rateLimitMax, rateLimitIntervalMs, groupConcurrency, groupRateLimitMax,
groupRateLimitIntervalMs and agingMs (0: unset). Configuration only: no token bucket, group turn
or running count. Without --out, to stdout. See docs/fairness.md, "Moving settings".
`,
  "queues-import": `conveyor queues-import <file|-> [--tenant id] [--json]

Apply a queues-export file to the tenant's queues (the same tenant or another). The file is checked
first, with the API's rules: an unknown field, an invalid value or a queue listed twice is refused
with a message naming it, exit 1, and nothing changes. Then every queue is written in one
transaction (all of them, or none), with one queue.update audit entry each (old and new values).
Prints, for each queue,
what changed and which settings it overwrote. Queues not in the file are left alone; a setting
missing from a queue in the file is left as it is. See docs/fairness.md, "Moving settings".
`,
};

/** One line on what a queue-set changed: "queue q: agingMs unset → 600000, ..." */
function settingsChange(queue: string, before: QueueSettings, after: QueueSettings, keys: (keyof QueueSettings)[]): string {
  const show = (v: unknown) => (v === undefined || v === null || v === 0 ? "unset" : String(v));
  const changed = keys.filter((k) => show(before[k]) !== show(after[k])).map((k) => `${k} ${show(before[k])} → ${show(after[k])}`);
  return changed.length === 0 ? `queue ${queue}: no change` : `queue ${queue}: ${changed.join(", ")}`;
}

/** queues-import's result for a person: each queue's changes, what was overwritten, then a total. */
function importSummary(r: QueueSettingsImportResult): string {
  const show = (v: unknown) => (v === null ? "unset" : String(v));
  const lines = r.queues.map((q) => {
    const changes = Object.entries(q.changes).map(([k, c]) => `${k} ${show(c.from)} → ${show(c.to)}${q.overwrote.includes(k as never) ? " (overwrote)" : ""}`);
    return `${q.name}: ${q.created ? "created, " : ""}${changes.length === 0 ? "no change" : changes.join(", ")}`;
  });
  const overwritten = r.queues.reduce((n, q) => n + q.overwrote.length, 0);
  lines.push(`imported the settings of ${r.queues.length} queue${r.queues.length === 1 ? "" : "s"} into tenant ${r.tenant}; ${overwritten} setting${overwritten === 1 ? "" : "s"} overwritten`);
  return lines.join("\n");
}

/**
 * `conveyor <command> --help` for the retention commands (docs/retention.md): what each does, its
 * options, and what it prints. Every other command's --help prints HELP.
 */
const RETENTION_NOTE = `
Exit status: 0 when the call did what it said; 1 when it was refused or failed (the error is
on stderr), and for replay, when it stopped at the tenant's job quota. --json prints the result
as JSON. --tenant picks the tenant (default: default). See docs/retention.md.
`;
const RETENTION_HELP: Record<string, string> = {
  retention: `Usage: conveyor retention <queue> [--json]

Shows a queue's retention: for completed, cancelled and dead jobs, the max age and max count, and
whether expired jobs are archived. "(default)" is the global CONVEYOR_RETENTION_MS (dead jobs:
kept). With CONVEYOR_RETENTION_MS=0 nothing is deleted or archived.
${RETENTION_NOTE}`,
  "retention-set": `Usage: conveyor retention-set <queue> [--completed-age d] [--cancelled-age d] [--dead-age d]
                     [--completed-max n] [--cancelled-max n] [--dead-max n] [--archive on|off]

Changes some of a queue's retention settings (the others stay), audited as queue.update, and
prints the result.
  --*-age     a duration (30s, 15m, 12h, 7d), keep (never by age), or default (the global setting)
  --*-max     keep at most this many of the newest; none for no cap
  --archive   on: copy each job into the archive in the transaction that deletes it
${RETENTION_NOTE}`,
  "retention-usage": `Usage: conveyor retention-usage [queue] [--json]

For a queue, or every queue of the tenant: jobs by state, the archive's size, and the age of the
oldest finished (completed or cancelled) and oldest dead job.
${RETENTION_NOTE}`,
  archive: `Usage: conveyor archive <queue> [--limit n] [--cursor c] [--json]

Lists a queue's archived jobs, newest first (default 50), with how many are shown and, when there
are more, the --cursor to see the next ones.
${RETENTION_NOTE}`,
  "archive-restore": `Usage: conveyor archive-restore <job-id> [--json]

Puts an archived job back exactly as it was, with its dependencies, and takes it out of the
archive; its finish time becomes now. Refused while a job has its id or unique key, a job of its
flow has its flow key, its flow's result was deleted, or the tenant is at its job quota.
${RETENTION_NOTE}`,
  "archive-export": `Usage: conveyor archive-export <queue> [--out file] [--older-than d] [--limit n] [--json]

Writes a queue's archived jobs, newest first, one JSON object per line (to stdout, or --out),
and says how many it wrote (on stderr when the lines go to stdout).
${RETENTION_NOTE}`,
  "archive-import": `Usage: conveyor archive-import <file|-> [--json]

Reads an archive-export file back into this tenant's archive. Every line is checked first: one
that isn't an archived job, or is another tenant's, refuses the whole file. Jobs that already
exist (archived, or live) are skipped and listed. Prints how many were imported and skipped.
${RETENTION_NOTE}`,
  "archive-purge": `Usage: conveyor archive-purge <queue> [--older-than d] [--confirm n] [--limit n] [--json]

Deletes archived jobs for good. Without --confirm it only says how many would go. Run it again
with --confirm <that number>: it deletes exactly those in one transaction, or nothing (refused if
the number changed or is more than --limit, default 1000, at most 10000).
${RETENTION_NOTE}`,
  replay: `Usage: conveyor replay <queue> [--error text] [--min-attempts n] [--died-before t] [--died-after t]
                 [--ids id,id] [--dry-run] [--limit n] [--rate n] [--cursor c] [--json]

Puts matching dead jobs back to waiting (as retry does: same id, payload and history). A job
whose unique key a live job holds, or whose dependency is gone, is skipped with the reason.
  --dry-run   do everything, then roll it back: shows exactly what a run would replay and skip
  --limit     jobs one run looks at (default 1000, at most 10000); it prints a --cursor to go on
  --rate      at most this many per second (batches with a pause between)
  t           an ISO time, or a duration ago (2h)
Prints how many were replayed and each one skipped.
${RETENTION_NOTE}`,
  purge: `Usage: conveyor purge <queue> [--error text] [--min-attempts n] [--died-before t] [--died-after t]
                [--ids id,id] [--confirm n] [--limit n] [--json]

Deletes dead jobs for good, with their history (not those an unfinished job depends on). Without
--confirm it only says how many would go. Run it again with --confirm <that number>: it deletes
exactly those in one transaction, or nothing (refused if the number changed, if one of them
changed meanwhile, or if it is more than --limit, default 1000, at most 10000: then narrow the
filter). Prints how many were deleted.
${RETENTION_NOTE}`,
};

/** `conveyor <command> --help` for the fairness and the retention commands. */
const COMMAND_HELP: Record<string, string> = { ...FAIRNESS_HELP, ...RETENTION_HELP };
/** Options of main() for code (and tests) that call it in-process. */
export interface MainOptions {
  /**
   * Work on this store instead of the one the configuration selects (tests run the commands on
   * PGlite this way). The caller owns it: it is not closed.
   */
  store?: Store;
}
/**
 * `--tags a,b`: the tags, checked by Conveyor (undefined: none given). Split as the HTTP API
 * splits `?tags=` (commaTags): nothing trimmed or dropped, so both accept the same tags.
 */
const tagList = commaTags;

/** Run the CLI. Returns the process exit code; errors are reported on stderr. */
export async function main(argv: string[], options: MainOptions = {}): Promise<number> {
  try {
    return await run(argv, options);
  } catch (err) {
    process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`);
    if (err instanceof UsageError) process.stderr.write("run `conveyor --help` for usage\n");
    return 1;
  }
}

async function run(argv: string[], options: MainOptions = {}): Promise<number> {
  const { values, positionals } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: {
      db: { type: "string" },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
      payload: { type: "string" },
      delay: { type: "string" },
      priority: { type: "string" },
      unique: { type: "string" },
      "depends-on": { type: "string" },
      "on-failure": { type: "string" },
      traceparent: { type: "string" },
      tags: { type: "string" },
      "tag-match": { type: "string" },
      "created-from": { type: "string" },
      "created-before": { type: "string" },
      cursor: { type: "string" },
      sample: { type: "string" },
      all: { type: "boolean", default: false },
      queue: { type: "string" },
      queues: { type: "string" },
      state: { type: "string" },
      limit: { type: "string" },
      handlers: { type: "string" },
      concurrency: { type: "string" },
      "rate-max": { type: "string" },
      "rate-interval": { type: "string" },
      "max-attempts": { type: "string" },
      group: { type: "string" },
      "group-concurrency": { type: "string" },
      "group-rate-max": { type: "string" },
      "group-rate-interval": { type: "string" },
      aging: { type: "string" },
      "expire-after": { type: "string" },
      "expires-at": { type: "string" },
      "default-expire-after": { type: "string" },
      "failure-rate": { type: "string" },
      "min-calls": { type: "string" },
      window: { type: "string" },
      cooldown: { type: "string" },
      "max-cooldown": { type: "string" },
      probes: { type: "string" },
      retry: { type: "boolean", default: false },
      status: { type: "boolean", default: false },
      out: { type: "string" },
      "verify-only": { type: "boolean", default: false },
      "dry-run": { type: "boolean", default: false },
      job: { type: "string" },
      cron: { type: "string" },
      tz: { type: "string" },
      "skip-overlap": { type: "boolean", default: false },
      scopes: { type: "string" },
      "expires-in": { type: "string" },
      grace: { type: "string" },
      port: { type: "string" },
      host: { type: "string" },
      tenant: { type: "string" },
      system: { type: "boolean", default: false },
      name: { type: "string" },
      "max-jobs": { type: "string" },
      "max-schedules": { type: "string" },
      "max-webhooks": { type: "string" },
      "max-tokens": { type: "string" },
      "max-enqueue-rate": { type: "string" },
      "max-open-batches": { type: "string" },
      "max-jobs-per-batch": { type: "string" },
      action: { type: "string" },
      "completed-age": { type: "string" },
      "cancelled-age": { type: "string" },
      "dead-age": { type: "string" },
      "completed-max": { type: "string" },
      "cancelled-max": { type: "string" },
      "dead-max": { type: "string" },
      archive: { type: "string" },
      error: { type: "string" },
      "min-attempts": { type: "string" },
      "died-before": { type: "string" },
      "died-after": { type: "string" },
      ids: { type: "string" },
      rate: { type: "string" },
      confirm: { type: "string" },
      "older-than": { type: "string" },
      batch: { type: "string" },
      metadata: { type: "string" },
      "callback-queue": { type: "string" },
      "callback-name": { type: "string" },
      "callback-data": { type: "string" },
      "max-workers": { type: "string" },
      "max-labels-per-job": { type: "string" },
      label: { type: "string", multiple: true },
      timeout: { type: "string" },
      "worker-version": { type: "string" },
      "concurrency-key": { type: "string" },
      "count-cap": { type: "string" },
      "line-bytes": { type: "string" },
      "attempt-bytes": { type: "string" },
      "job-bytes": { type: "string" },
      "tenant-bytes": { type: "string" },
      attempt: { type: "string" },
      "min-level": { type: "string" },
      follow: { type: "boolean", default: false },
      weekly: { type: "string", multiple: true },
      blackout: { type: "string", multiple: true },
      from: { type: "string" },
      count: { type: "string" },
    },
  });

  const [command, ...args] = positionals;
  if (values.help) {
    process.stdout.write(command !== undefined && COMMAND_HELP[command] ? COMMAND_HELP[command] : HELP);
    return 0;
  }
  if (!command) {
    process.stdout.write(HELP);
    return 1;
  }

  const json = values.json!;
  const port = int(values.port, "--port", { min: 0, max: 65535 });
  const overrides = {
    ...(values.db ? { dbPath: values.db } : {}),
    ...(port !== undefined ? { port } : {}),
    ...(values.host ? { host: values.host } : {}),
  };

  if (command === "serve") {
    if (values.tenant !== undefined) throw new UsageError("--tenant doesn't apply to serve: the API serves every tenant, each request in its token's");
    const runtime = await createRuntime(overrides);
    await runtime.start();
    await waitForSignal();
    runtime.logger.info("shutting down");
    await runtime.stop();
    return 0;
  }

  // --tenant: the tenant a command that works on a tenant's rows uses (default: the default
  // tenant). The commands that work on the whole database, or on tenants, don't take it.
  const tokensSub = command === "tokens" ? (args[0] ?? "list") : undefined;
  const systemWide = ["migrate", "export", "import", "tenants"].includes(command) || (command === "tokens" && values.system);
  if (values.tenant !== undefined && systemWide) {
    throw new UsageError(`--tenant doesn't apply to ${command}${values.system ? " --system" : ""}: it works on ${command === "tenants" || values.system ? "tenants, not in one" : "the whole database"}`);
  }
  if (values.system && !(command === "tokens")) throw new UsageError("--system only applies to tokens");
  let tenant: TenantId = DEFAULT_TENANT;
  try {
    if (values.tenant !== undefined) tenant = tenantId(values.tenant);
  } catch (err) {
    throw new UsageError(`--tenant: ${(err as ValidationError).message}`);
  }

  const config = loadConfig(process.env, overrides);
  const logger = createLogger(command === "worker" ? config.logLevel : "warn");
  const dbPathGiven = values.db !== undefined;
  if (command === "migrate" && (values.status || values["dry-run"])) return migrateReport(config, { dbPathGiven, dryRun: values["dry-run"]!, json, logger });
  if (command === "export") return exportCommand(config, { dbPathGiven, out: values.out });
  if (command === "import") return importCommand(config, { file: args[0], verifyOnly: values["verify-only"]!, json, logger });
  const given = options.store;
  const { store, choice } = given
    ? { store: given, choice: { backend: given instanceof SqliteStore ? ("sqlite" as const) : ("postgres" as const), location: "(the given store)", warnings: [] } }
    : await createStore(config, { dbPathGiven, env: process.env, logger });
  // A given store is the caller's: closing it is left to them.
  const closeStore = async () => {
    if (!given) await store.close();
  };
  const conveyor = new Conveyor({ store, config, logger, tenant });
  try {
    // `conveyor migrate` migrates whatever CONVEYOR_AUTO_MIGRATE says: that is what it is for.
    if (command === "migrate") await store.migrate();
    else await conveyor.init();
    // A tenant that doesn't exist (or is suspended) is refused before anything is done.
    // audit reads a tenant's log as the system does: a suspended tenant's too.
    if (!systemWide && command !== "audit") await store.assertTenant(tenant);
  } catch (err) {
    await closeStore();
    throw err;
  }
  const num = (flag: keyof typeof values, opts?: { min?: number; max?: number }) => int(values[flag] as string | undefined, `--${flag}`, opts);
  const need = (v: string | undefined, what: string) => {
    if (!v) throw new UsageError(`${what} is required`);
    return v;
  };

  try {
    switch (command) {
      case "migrate":
        print(json ? { backend: choice.backend, location: choice.location, version: (await store.migrationStatus()).version } : `database ready at ${choice.location}`, json);
        return 0;

      case "worker": {
        const concurrency = num("concurrency", { min: 1 }) ?? 1;
        const handlers = await HandlerRegistry.fromModule(need(values.handlers, "--handlers"));
        const queues = need(values.queues, "--queues").split(",").map((q) => q.trim());
        const broker = new Broker(conveyor);
        const maintenance = new Maintenance(conveyor);
        const sequencer = new EventSequencer(conveyor);
        const labels = values.label;
        const registry = values.name !== undefined || labels !== undefined ? { name: values.name, labels, version: values["worker-version"] } : {};
        const worker = new Worker(broker, { queues, handlers, concurrency, ...registry });
        logger.info("database ready", { backend: choice.backend, location: choice.location });
        maintenance.start();
        sequencer.start();
        worker.start();
        // Until a signal, or (a registered worker) until an operator drained it and it finished.
        await Promise.race([waitForSignal(), worker.done]);
        await worker.stop();
        await maintenance.stop();
        await sequencer.stop();
        return 0;
      }

      case "enqueue": {
        const [queue, name] = args;
        const job = await inFlagTerms(conveyor.enqueue({
          queue: need(queue, "queue"),
          name: need(name, "job name"),
          payload: values.payload ? JSON.parse(values.payload) : null,
          delayMs: num("delay", { min: 0 }),
          priority: num("priority"),
          uniqueKey: values.unique,
          dependsOn: values["depends-on"]
            ?.split(",")
            .map((id) => id.trim())
            .filter(Boolean)
            .map((jobId) => ({ jobId, onFailure: (values["on-failure"] ?? "fail") as FailurePolicy })),
          // W3C trace context for the job; an invalid value is ignored (the job has none).
          ...(values.traceparent !== undefined ? { traceparent: values.traceparent } : {}),
          ...(values.group !== undefined ? { group: values.group } : {}),
          ...(values.batch !== undefined ? { batchId: values.batch } : {}),
          ...(values.label !== undefined ? { requiredLabels: values.label } : {}),
          ...(values["concurrency-key"] !== undefined ? { concurrencyKey: values["concurrency-key"] } : {}),
          tags: tagList(values.tags),
          ...deadlineOptions(values),
        }));
        print(json ? job : `enqueued ${job.id} (${job.state}${job.group !== undefined ? `, group ${job.group}` : ""})${job.batchId ? ` in batch ${job.batchId}` : ""}`, json);
        return 0;
      }

      case "batch-create": {
        const parse = (flag: string, raw: string | undefined) => {
          if (raw === undefined) return undefined;
          try {
            return JSON.parse(raw) as never;
          } catch (err) {
            throw new UsageError(`--${flag} must be JSON: ${(err as Error).message}`);
          }
        };
        const cbQueue = values["callback-queue"];
        const cbName = values["callback-name"];
        if ((cbQueue === undefined) !== (cbName === undefined)) throw new UsageError("--callback-queue and --callback-name go together");
        if (values["callback-data"] !== undefined && cbQueue === undefined) throw new UsageError("--callback-data needs --callback-queue and --callback-name");
        const { batch } = await conveyor.createBatch({
          ...(values.name !== undefined ? { name: values.name } : {}),
          ...(values.metadata !== undefined ? { metadata: parse("metadata", values.metadata) } : {}),
          ...(cbQueue !== undefined ? { callback: { queue: cbQueue, name: cbName!, data: parse("callback-data", values["callback-data"]) } } : {}),
        }, CLI_ACTOR);
        print(json ? batch : `batch ${batch.id} (${batch.state})`, json);
        return 0;
      }

      case "batch-show": {
        const batch = await conveyor.getBatch(need(args[0], "batch id"));
        print(json ? batch : `batch ${batch.id}${batch.name ? ` "${batch.name}"` : ""} (${batch.state}), ${batch.total} job${batch.total === 1 ? "" : "s"}\n${batchTable(batch)}`, json);
        return 0;
      }

      case "batch-list": {
        if (values.state !== undefined && !BATCH_STATES.includes(values.state as BatchState)) {
          throw new UsageError(`--state must be one of ${BATCH_STATES.join(", ")}; got "${values.state}"`);
        }
        const page = await conveyor.listBatches({ state: values.state as BatchState | undefined, limit: num("limit", { min: 1 }) ?? 20 });
        print(json ? page : table(page.items as never, ["id", "name", "state", "total", "createdAt", "finishedAt"]), json);
        return 0;
      }

      case "batch-close": {
        const batch = await conveyor.closeBatch(need(args[0], "batch id"), CLI_ACTOR);
        print(json ? batch : `closed batch ${batch.id} (${batch.state})`, json);
        return 0;
      }

      case "batch-cancel": {
        const id = need(args[0], "batch id");
        const before = await conveyor.getBatch(id);
        const batch = await conveyor.cancelBatch(id, CLI_ACTOR);
        const n = batch.counts.cancelled - before.counts.cancelled;
        print(json ? batch : `cancelled batch ${batch.id}: ${n} job${n === 1 ? "" : "s"} cancelled`, json);
        return 0;
      }

      case "batch-retry": {
        const batch = await conveyor.retryBatch(need(args[0], "batch id"), CLI_ACTOR);
        print(json ? batch : `retried batch ${batch.id} (${batch.state})`, json);
        return 0;
      }

      case "workers": {
        if (values.label !== undefined && values.label.length > 1) throw new UsageError("workers takes one --label");
        const filter = { state: values.state as WorkerStatus | undefined, label: values.label?.[0] };
        const page = await upTo(num("limit", { min: 1 }) ?? 50, (cursor, limit) => conveyor.listWorkers({ ...filter, cursor, limit }));
        print(json ? page : table(page.items as never, ["id", "state", "name", "labels", "queues", "lastHeartbeatAt", "drainDeadline"]), json);
        return 0;
      }

      case "worker-show": {
        const worker = await conveyor.getWorker(need(args[0], "worker id"));
        const running = await conveyor.workerJobs(worker.id);
        if (json) print({ worker, running }, true);
        else {
          print(cliJson(worker), false);
          print(table(running as never, ["id", "queue", "name", "attempts", "startedAt", "leaseExpiresAt"]), false);
        }
        return 0;
      }

      case "worker-drain": {
        const worker = await conveyor.drainWorker(need(args[0], "worker id"), { timeoutMs: num("timeout", { min: 0 }) }, CLI_ACTOR);
        print(json ? worker : `draining; jobs still running at ${new Date(worker.drainDeadline!).toISOString()} are handed over`, json);
        return 0;
      }

      case "worker-resume": {
        const worker = await conveyor.resumeWorker(need(args[0], "worker id"), CLI_ACTOR);
        print(json ? worker : "resumed", json);
        return 0;
      }

      case "unroutable": {
        const page = await upTo(num("limit", { min: 1 }) ?? 50, (cursor, limit) => conveyor.listUnroutableJobs({ cursor, limit }));
        print(json ? page : table(page.items as never, ["id", "queue", "name", "requiredLabels", "runAt"]), json);
        return 0;
      }

      case "jobs": {
        if (values.state !== undefined && !JOB_STATES.includes(values.state as JobState)) {
          throw new UsageError(`--state must be one of ${JOB_STATES.join(", ")}; got "${values.state}"`);
        }
        const tagMatch = values["tag-match"];
        if (tagMatch !== undefined && !TAG_MATCHES.includes(tagMatch as TagMatch)) throw new UsageError(`--tag-match must be all or any; got "${tagMatch}"`);
        const page = await conveyor.listJobs({
          queue: values.queue,
          state: values.state as JobState | undefined,
          concurrencyKey: values["concurrency-key"],
          tags: tagList(values.tags),
          tagMatch: tagMatch as TagMatch | undefined,
          createdFrom: isoTime(values["created-from"], "--created-from"),
          createdBefore: isoTime(values["created-before"], "--created-before"),
          // The CLI works on the database itself: its cursor is the store's (the last job id of a page).
          cursor: values.cursor,
          limit: num("limit", { min: 1 }) ?? 20,
        });
        const rows = page.items.map((j) => ({ ...j, tags: j.tags.length > 0 ? j.tags.join(",") : null }));
        print(json ? page : table(rows as never, ["id", "queue", "name", "state", "attempts", "runAt", "tags", "lastError"]), json);
        return 0;
      }

      case "bulk": {
        const sub = need(args[0], "bulk preview|cancel|retry|delete");
        const tagMatch = values["tag-match"];
        if (tagMatch !== undefined && !TAG_MATCHES.includes(tagMatch as TagMatch)) throw new UsageError(`--tag-match must be all or any; got "${tagMatch}"`);
        if (values.state !== undefined && !JOB_STATES.includes(values.state as JobState)) {
          throw new UsageError(`--state must be one of ${JOB_STATES.join(", ")}; got "${values.state}"`);
        }
        const filter: BulkFilter = {
          queue: values.queue,
          state: values.state as JobState | undefined,
          name: values.job,
          tags: tagList(values.tags),
          tagMatch: tagMatch as TagMatch | undefined,
          createdFrom: isoTime(values["created-from"], "--created-from"),
          createdBefore: isoTime(values["created-before"], "--created-before"),
        };
        if (sub === "preview") {
          const action = values.action;
          if (action !== undefined && !BULK_ACTIONS.includes(action as BulkAction)) throw new UsageError(`--action must be one of ${BULK_ACTIONS.join(", ")}; got "${action}"`);
          const found = await conveyor.previewBulk(filter, { action: action as BulkAction | undefined, sample: num("sample", { min: 0 }) });
          if (json) print(found, true);
          else {
            print(`${found.more ? `more than ${found.cap}` : found.count} ${found.count === 1 && !found.more ? "job matches" : "jobs match"}`, false);
            if (found.sample.length > 0) print(table(found.sample.map((j) => ({ ...j, tags: j.tags.length > 0 ? j.tags.join(",") : null })) as never, ["id", "queue", "name", "state", "createdAt", "tags"]), false);
          }
          return 0;
        }
        if (!BULK_ACTIONS.includes(sub as BulkAction)) throw new UsageError(`bulk takes preview, ${BULK_ACTIONS.join(", ")}; got "${sub}"`);
        const res = await conveyor.bulk(sub as BulkAction, filter, { limit: num("limit", { min: 1 }), cursor: values.cursor, all: values.all }, CLI_ACTOR);
        if (json) print(res, true);
        else {
          const skipped = Object.entries(res.skipped).filter(([, n]) => n > 0);
          const total = skipped.reduce((a, [, n]) => a + n, 0);
          print(
            `${sub}: ${res.changed} changed` +
              (res.dependents > 0 ? ` (and ${res.dependents} dependents)` : "") +
              `, ${total} skipped${total > 0 ? ` (${skipped.map(([r, n]) => `${r} ${n}`).join(", ")})` : ""}` +
              (res.stoppedBy ? `; stopped: ${res.stoppedBy === "cap" ? "the batch is full" : "the tenant's job quota"}` : "") +
              (res.more ? `\nmore may match: run it again${res.cursor ? ` with --cursor ${res.cursor}` : ""}` : ""),
            false,
          );
        }
        return 0;
      }

      case "job": {
        const id = need(args[0], "job id");
        const job = await conveyor.getJob(id);
        const events = await conveyor.jobEvents(id);
        if (json) print({ job, events }, true);
        else {
          print(cliJson(job), false);
          print(table(events as never, ["at", "type", "data"]), false);
        }
        return 0;
      }

      case "explain": {
        const e = await conveyor.explainJob(need(args[0], "job id"));
        const lines = [
          `job ${e.jobId}: ${e.state} in queue ${e.queue}${e.concurrencyKey === null ? "" : `, concurrency key ${JSON.stringify(e.concurrencyKey)}`}${e.state === "waiting" ? (e.claimable ? " (claimable)" : " (held back)") : ""}`,
          // Blocking reasons first (*), then notes (-).
          ...e.reasons.map((r) => `${r.blocking ? "*" : "-"} ${r.message}`),
        ];
        print(json ? e : lines.join("\n"), json);
        return 0;
      }

      case "logs": {
        const id = need(args[0], "job id");
        // The HTTP route's parser: both take and refuse the same filters (plain positive numbers, exact levels).
        const filters = logFilters({ attempt: values.attempt, minLevel: values["min-level"], limit: values.limit });
        const opts = { attempt: filters.attempt, minLevel: filters.minLevel, json };
        const io: LogsOutput = { out: (text) => process.stdout.write(text + "\n"), err: (text) => process.stderr.write(text + "\n") };
        if (!values.follow) {
          await printLogs(conveyor, id, { ...opts, limit: filters.limit }, io);
          return 0;
        }
        if (values.limit !== undefined) throw new UsageError("--limit doesn't apply to --follow: it prints every line until the log is complete");
        // Ctrl-C (or SIGTERM) stops following: the wait in progress ends, the store is closed.
        const stop = new AbortController();
        const onSignal = () => stop.abort();
        process.once("SIGINT", onSignal);
        process.once("SIGTERM", onSignal);
        try {
          const how = await followLogs(conveyor, id, opts, io, { signal: stop.signal });
          // Stopped by a signal: 130, as a shell reports a process ended by Ctrl-C.
          return how === "complete" ? 0 : 130;
        } finally {
          process.off("SIGINT", onSignal);
          process.off("SIGTERM", onSignal);
        }
      }

      case "logs-summary": {
        await printSummary(conveyor, need(args[0], "job id"), json, { out: (text) => process.stdout.write(text + "\n"), err: (text) => process.stderr.write(text + "\n") });
        return 0;
      }

      case "cancel": {
        const job = await conveyor.cancel(need(args[0], "job id"));
        print(json ? job : "cancelled", json);
        return 0;
      }

      case "retry": {
        const job = await inFlagTerms(conveyor.retry(need(args[0], "job id"), deadlineOptions(values), CLI_ACTOR));
        print(json ? job : "requeued", json);
        return 0;
      }

      case "flow-submit": {
        const file = need(args[0], "flow file");
        let parsed: unknown;
        try {
          parsed = JSON.parse(file === "-" ? readFileSync(0, "utf8") : readFileSync(file, "utf8"));
        } catch (err) {
          throw new UsageError(`could not read flow from ${file}: ${(err as Error).message}`);
        }
        const flow = await conveyor.enqueueFlow((Array.isArray(parsed) ? { jobs: parsed } : parsed) as FlowRequest);
        print(json ? flow : `flow ${flow.id} (${flow.status})\n${flowTable(flow)}`, json);
        return 0;
      }

      case "flow": {
        const flow = await conveyor.getFlow(need(args[0], "flow id"));
        print(json ? flow : `flow ${flow.id} (${flow.status})\n${flowTable(flow)}`, json);
        return 0;
      }

      case "flow-cancel": {
        const id = need(args[0], "flow id");
        const before = await conveyor.getFlow(id);
        const flow = await conveyor.cancelFlow(id);
        const cancelled = flow.counts.cancelled - before.counts.cancelled;
        print(json ? flow : `cancelled ${cancelled} job${cancelled === 1 ? "" : "s"}`, json);
        return 0;
      }

      case "queues": {
        const queues = await conveyor.listQueues();
        const rows = queues.map((q) => ({ name: q.name, paused: q.paused, ...q.counts, concurrency: q.concurrency }));
        const items = [];
        if (json) for (const q of queues) items.push(await withBreaker(conveyor, q));
        print(json ? items : table(rows, ["name", "paused", "blocked", "waiting", "delayed", "active", "completed", "dead", "concurrency"]), json);
        return 0;
      }

      case "pause":
        await conveyor.pause(need(args[0], "queue"), CLI_ACTOR);
        print("paused", json);
        return 0;

      case "resume":
        await conveyor.resume(need(args[0], "queue"), CLI_ACTOR);
        print("resumed", json);
        return 0;

      case "queue-set": {
        const patch = Object.fromEntries(
          Object.entries({
            concurrency: num("concurrency", { min: 0 }),
            rateLimitMax: num("rate-max", { min: 0 }),
            rateLimitIntervalMs: num("rate-interval", { min: 0 }),
            defaultMaxAttempts: num("max-attempts", { min: 1 }),
            groupConcurrency: num("group-concurrency", { min: 0 }),
            groupRateLimitMax: num("group-rate-max", { min: 0 }),
            groupRateLimitIntervalMs: num("group-rate-interval", { min: 0 }),
            // A duration (30s, 10m, 2h, 1d); 0 or none turns aging off.
            agingMs: values.aging === undefined ? undefined : ["0", "none"].includes(values.aging.trim()) ? 0 : duration(values.aging, "--aging"),
            defaultExpireAfterMs: deadlineDuration(values["default-expire-after"], "--default-expire-after"),
          }).filter(([, v]) => v !== undefined),
        );
        const queue = need(args[0], "queue");
        if (Object.keys(patch).length === 0) {
          throw new UsageError(
            "queue-set needs at least one setting: --concurrency, --rate-max, --rate-interval, --max-attempts, --group-concurrency, --group-rate-max, --group-rate-interval, --aging or --default-expire-after (conveyor queue-set --help)",
          );
        }
        const before = await conveyor.queueSettings(queue);
        const after = await inFlagTerms(conveyor.updateQueue(queue, patch, CLI_ACTOR));
        // What changed, for a person (stderr); the settings themselves on stdout, as always.
        if (!json) process.stderr.write(`${settingsChange(queue, before, after, Object.keys(patch) as (keyof QueueSettings)[])}\n`);
        print(await withBreaker(conveyor, after), json);
        return 0;
      }

      case "groups": {
        const queue = need(args[0], "queue");
        const page = await conveyor.listGroups(queue, { cursor: values.cursor, limit: num("limit", { min: 1 }) ?? 50 });
        if (json) print(page, true);
        else {
          print(table(page.items as never, ["group", "waiting", "running", "atConcurrencyLimit", "atRateLimit", "lastServedAt"]), false);
          if (page.nextCursor !== null) {
            const tenantFlag = values.tenant !== undefined ? ` --tenant ${shellWord(values.tenant)}` : "";
            print(`more: conveyor groups ${shellWord(queue)} --cursor ${shellWord(page.nextCursor)}${tenantFlag}`, false);
          }
        }
        return 0;
      }

      case "queues-export": {
        const doc = await conveyor.exportQueueSettings();
        const text = `${JSON.stringify(doc, null, 2)}\n`;
        if (values.out) {
          writeFileSync(values.out, text);
          process.stderr.write(`exported the settings of ${doc.queues.length} queue${doc.queues.length === 1 ? "" : "s"} of tenant ${doc.tenant} to ${values.out}\n`);
        } else process.stdout.write(text);
        return 0;
      }

      case "queues-import": {
        const file = need(args[0], "settings file");
        let doc: unknown;
        try {
          doc = JSON.parse(file === "-" ? readFileSync(0, "utf8") : readFileSync(file, "utf8"));
        } catch (err) {
          throw new UsageError(`could not read settings from ${file}: ${(err as Error).message}`);
        }
        const result = await conveyor.importQueueSettings(doc, CLI_ACTOR);
        print(json ? result : importSummary(result), json);
        return 0;
      }

      // A queue's circuit breaker (docs/circuit-breaker.md).
      case "breaker": {
        const queue = need(args[0], "queue");
        const view = await conveyor.breaker(queue);
        print(view ? breakerBody(queue, view) : json ? null : `queue ${queue} has no circuit breaker`, json);
        return 0;
      }

      case "breaker-set": {
        const queue = need(args[0], "queue");
        const settings = Object.fromEntries(
          Object.entries({
            failureRate: fraction(values["failure-rate"], "--failure-rate"),
            minCalls: num("min-calls"),
            windowMs: num("window"),
            cooldownMs: num("cooldown"),
            maxCooldownMs: num("max-cooldown"),
            probes: num("probes"),
          }).filter(([, v]) => v !== undefined),
        );
        print(breakerBody(queue, await conveyor.setBreaker(queue, settings, CLI_ACTOR)), json);
        return 0;
      }

      case "breaker-open": {
        const queue = need(args[0], "queue");
        print(breakerBody(queue, await conveyor.forceOpenBreaker(queue, CLI_ACTOR)), json);
        return 0;
      }

      case "breaker-reset": {
        const queue = need(args[0], "queue");
        print(breakerBody(queue, await conveyor.resetBreaker(queue, CLI_ACTOR)), json);
        return 0;
      }

      case "breaker-off":
        await conveyor.removeBreaker(need(args[0], "queue"), CLI_ACTOR);
        print("breaker off", json);
        return 0;

      case "queue-hours":
        print(await conveyor.queueHours(need(args[0], "queue")), true);
        return 0;

      case "queue-hours-set": {
        const queue = need(args[0], "queue");
        const file = args[1];
        const flagged = values.tz !== undefined || values.weekly !== undefined || values.blackout !== undefined;
        if (file !== undefined && flagged) throw new UsageError("queue-hours-set takes a JSON file or --tz/--weekly/--blackout, not both");
        if (file === undefined && !flagged) throw new UsageError("queue-hours-set needs a JSON file (or -) or --tz with --weekly and/or --blackout");
        let hours: unknown;
        if (file !== undefined) {
          try {
            hours = JSON.parse(file === "-" ? readFileSync(0, "utf8") : readFileSync(file, "utf8"));
          } catch (err) {
            throw new UsageError(`could not read hours from ${file}: ${(err as Error).message}`);
          }
        } else {
          hours = {
            ...(values.tz !== undefined ? { timezone: values.tz } : {}),
            ...(values.weekly !== undefined ? { weekly: values.weekly.map(weeklyFlag) } : {}),
            ...(values.blackout !== undefined ? { blackouts: values.blackout.map(blackoutFlag) } : {}),
          };
        }
        await conveyor.updateQueue(queue, { hours: hours as never }, CLI_ACTOR);
        print(await conveyor.queueHours(queue), true);
        return 0;
      }

      case "queue-hours-clear":
        print(await conveyor.clearQueueHours(need(args[0], "queue"), CLI_ACTOR), true);
        return 0;

      case "queue-hours-preview": {
        const from = values.from === undefined ? undefined : /^\d+$/.test(values.from) ? Number(values.from) : parseInstant(values.from, "--from");
        print(await conveyor.previewQueueHours(need(args[0], "queue"), { from, count: num("count") }), true);
        return 0;
      }

      case "dlq": {
        const queue = need(args[0], "queue");
        if (values.retry) {
          const res = await conveyor.retryDead(queue);
          const lines = [`retried ${res.retried} jobs`, ...res.skipped.map((s) => `skipped ${s.jobId}: ${s.error}`)];
          print(json ? res : lines.join("\n"), json);
          return 0;
        }
        const page = await conveyor.listJobs({ queue, state: "dead", limit: num("limit", { min: 1 }) ?? 50 });
        print(json ? page : table(page.items as never, ["id", "name", "attempts", "finishedAt", "lastError"]), json);
        return 0;
      }

      case "retention": {
        const queue = need(args[0], "queue");
        const r = await conveyor.queueRetention(queue);
        print(json ? r : retentionText(queue, r, config.retentionMs), json);
        return 0;
      }

      case "retention-set": {
        const queue = need(args[0], "queue");
        const patch: QueueRetentionPatch = Object.fromEntries(
          Object.entries({
            completedMaxAgeMs: ageSetting(values["completed-age"], "--completed-age"),
            cancelledMaxAgeMs: ageSetting(values["cancelled-age"], "--cancelled-age"),
            deadMaxAgeMs: ageSetting(values["dead-age"], "--dead-age"),
            completedMaxCount: countSetting(values["completed-max"], "--completed-max"),
            cancelledMaxCount: countSetting(values["cancelled-max"], "--cancelled-max"),
            deadMaxCount: countSetting(values["dead-max"], "--dead-max"),
            archive: values.archive === undefined ? undefined : onOff(values.archive, "--archive"),
          }).filter(([, v]) => v !== undefined),
        );
        if (Object.keys(patch).length === 0) throw new UsageError("retention-set needs at least one setting (see conveyor --help)");
        const r = await conveyor.updateQueueRetention(queue, patch, CLI_ACTOR);
        print(json ? r : retentionText(queue, r, config.retentionMs), json);
        return 0;
      }

      case "retention-usage": {
        const usage = await conveyor.retentionUsage(args[0]);
        const age = (ms: number | null) => (ms === null ? null : showAge(ms));
        const rows = usage.map((u) => ({ queue: u.queue, ...u.counts, archived: u.archived, "oldest finished": age(u.oldestFinishedAgeMs), "oldest dead": age(u.oldestDeadAgeMs) }));
        print(json ? usage : table(rows, ["queue", "waiting", "active", "delayed", "blocked", "completed", "cancelled", "dead", "archived", "oldest finished", "oldest dead"]), json);
        return 0;
      }

      case "archive": {
        const page = await conveyor.listArchivedJobs(need(args[0], "queue"), { limit: num("limit", { min: 1 }) ?? 50, cursor: values.cursor });
        const rows = page.items.map((a) => ({ id: a.job.id, name: a.job.name, state: a.job.state, finishedAt: a.job.finishedAt, archivedAt: a.archivedAt, reason: a.reason, lastError: a.job.lastError }));
        const more = page.nextCursor ? `\nmore: --cursor ${page.nextCursor}` : "";
        const shown = `${rows.length} archived job${rows.length === 1 ? "" : "s"} shown, newest first`;
        print(json ? page : `${table(rows, ["id", "name", "state", "finishedAt", "archivedAt", "reason", "lastError"])}\n${shown}${more}`, json);
        return 0;
      }

      case "archive-restore": {
        const job = await conveyor.restoreArchivedJob(need(args[0], "job id"), CLI_ACTOR);
        print(json ? job : `restored ${job.id} (${job.state})`, json);
        return 0;
      }

      case "archive-export": {
        const queue = need(args[0], "queue");
        const olderThan = duration(values["older-than"], "--older-than");
        const limit = num("limit", { min: 1 });
        const archivedBefore = olderThan === undefined ? undefined : Date.now() - olderThan;
        // One JSON object per line (what listArchivedJobs gives, tenant included), newest first.
        const fd = values.out === undefined ? undefined : openSync(values.out, "w");
        // To a file: written as it goes. To stdout: through process.stdout, waiting when it asks to.
        const write = async (text: string) => {
          if (fd !== undefined) writeSync(fd, text);
          else if (!process.stdout.write(text)) await new Promise<void>((resolve) => process.stdout.once("drain", resolve));
        };
        let written = 0;
        try {
          for (let cursor: string | undefined; limit === undefined || written < limit; ) {
            const page = await conveyor.listArchivedJobs(queue, { cursor, archivedBefore, limit: Math.min(500, limit === undefined ? 500 : limit - written) });
            if (page.items.length > 0) await write(page.items.map((a) => JSON.stringify(a) + "\n").join(""));
            written += page.items.length;
            if (!page.nextCursor) break;
            cursor = page.nextCursor;
          }
        } finally {
          if (fd !== undefined) closeSync(fd);
        }
        if (values.out !== undefined) print(json ? { written, file: values.out } : `wrote ${written} archived job${written === 1 ? "" : "s"} to ${values.out}`, json);
        // To stdout the lines are the output: the count goes to stderr.
        else process.stderr.write(`wrote ${written} archived job${written === 1 ? "" : "s"}\n`);
        return 0;
      }

      case "archive-import": {
        const file = need(args[0], "file");
        const lines = (file === "-" ? readFileSync(0, "utf8") : readFileSync(file, "utf8")).split("\n");
        const items = lines.flatMap((line, i) => {
          if (line.trim() === "") return [];
          try {
            return [JSON.parse(line) as unknown];
          } catch (err) {
            throw new UsageError(`${file} line ${i + 1}: not JSON (${(err as Error).message})`);
          }
        });
        const res = await conveyor.importArchivedJobs(items, CLI_ACTOR);
        const text = [`imported ${res.imported}, skipped ${res.skipped.length}`, ...res.skipped.map((x) => `skipped ${x.jobId}: ${x.reason}`)].join("\n");
        print(json ? res : text, json);
        return 0;
      }

      case "archive-purge": {
        const queue = need(args[0], "queue");
        const olderThan = duration(values["older-than"], "--older-than");
        const res = await conveyor.purgeArchive(queue, {
          archivedBefore: olderThan === undefined ? undefined : Date.now() - olderThan,
          confirm: num("confirm", { min: 0 }),
          max: num("limit", { min: 1, max: 10_000 }),
        }, CLI_ACTOR);
        print(json ? res : purgeText(res, "archived jobs", "archive-purge"), json);
        return 0;
      }

      case "replay": {
        const queue = need(args[0], "queue");
        const res = await conveyor.replayDeadJobs(queue, {
          ...filterOptions(values),
          dryRun: values["dry-run"],
          max: num("limit", { min: 1, max: 10_000 }),
          ratePerSecond: rateOption(values.rate),
          cursor: values.cursor,
        }, CLI_ACTOR);
        print(json ? res : replayText(res), json);
        // Stopped at the tenant's job quota: the run was refused part way (its cursor goes on from there).
        return res.quotaReached ? 1 : 0;
      }

      case "purge": {
        const queue = need(args[0], "queue");
        const res = await conveyor.purgeDeadJobs(queue, { ...filterOptions(values), confirm: num("confirm", { min: 0 }), max: num("limit", { min: 1, max: 10_000 }) }, CLI_ACTOR);
        print(json ? res : purgeText(res, "dead jobs", "purge"), json);
        return 0;
      }

      case "group-limit-set": {
        const [queue, key, given] = args;
        const limit = int(need(given, "limit"), "limit", { min: 1 })!;
        const set = await conveyor.setGroupLimit(need(queue, "queue"), need(key, "concurrency key"), limit, CLI_ACTOR);
        print(json ? set : `${set.queue} ${JSON.stringify(set.concurrencyKey)}: limit ${set.limit} (at most ${set.limit} at once)`, json);
        return 0;
      }

      case "group-limit": {
        const [queue, key] = args;
        const limit = await conveyor.getGroupLimit(need(queue, "queue"), need(key, "concurrency key"));
        if (!limit) throw new NotFoundError(`queue ${queue} has no limit for concurrency key ${JSON.stringify(key)}`);
        print(json ? limit : table([limit] as never, ["queue", "concurrencyKey", "limit", "createdAt", "updatedAt"]), json);
        return 0;
      }

      case "group-limits": {
        const page = await conveyor.listGroupLimits({ queue: values.queue, cursor: values.cursor, limit: num("limit", { min: 1 }) ?? 50 });
        const more = page.nextCursor === null ? "" : `\n(more: --cursor '${page.nextCursor}')`;
        print(json ? page : table(page.items as never, ["queue", "concurrencyKey", "limit", "updatedAt"]) + more, json);
        return 0;
      }

      case "group-limit-rm": {
        const [queue, key] = args;
        const removed = await conveyor.deleteGroupLimit(need(queue, "queue"), need(key, "concurrency key"), CLI_ACTOR);
        if (!removed) throw new NotFoundError(`queue ${queue} has no limit for concurrency key ${JSON.stringify(key)}`);
        print(json ? removed : "removed", json);
        return 0;
      }

      case "held": {
        const held = await conveyor.heldBack(need(args[0], "queue"), { limit: num("limit", { min: 1 }), countCap: num("count-cap", { min: 1 }) });
        const rows = held.groups.map((g) => ({ ...g, waiting: g.waitingCapped ? `${g.waiting}+` : g.waiting }));
        const note = held.truncated ? "\n(more full groups than shown: raise --limit)" : "";
        print(json ? held : held.groups.length === 0 ? "no full groups" : table(rows as never, ["concurrencyKey", "limit", "active", "waiting"]) + note, json);
        return 0;
      }

      case "schedules": {
        const list = await new Scheduler(conveyor).list();
        print(json ? list : table(list as never, ["id", "name", "cron", "timezone", "queue", "jobName", "enabled", "nextRunAt"]), json);
        return 0;
      }

      case "schedule-add": {
        const s = await new Scheduler(conveyor).create({
          name: need(args[0], "schedule name"),
          queue: need(values.queue, "--queue"),
          jobName: need(values.job, "--job"),
          cron: need(values.cron, "--cron"),
          timezone: values.tz,
          payload: values.payload ? JSON.parse(values.payload) : null,
          overlap: values["skip-overlap"] ? "skip" : "allow",
          ...(values["concurrency-key"] !== undefined ? { concurrencyKey: values["concurrency-key"] } : {}),
          tags: tagList(values.tags),
        }, CLI_ACTOR);
        print(json ? s : `created ${s.id}; next run ${new Date(s.nextRunAt).toISOString()}`, json);
        return 0;
      }

      case "schedule-rm":
        await new Scheduler(conveyor).remove(need(args[0], "schedule id"), CLI_ACTOR);
        print("removed", json);
        return 0;

      case "token-create": {
        const scopes = need(values.scopes, "--scopes").split(",") as Scope[];
        const now = Date.now();
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const { token, secret } = await createToken(conveyor.store, need(args[0], "token name"), scopes, now, {
          actor: CLI_ACTOR,
          expiresAt: expiresIn === undefined ? null : now + expiresIn,
        });
        const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
        print(json ? { id: token.id, secret, expiresAt: token.expiresAt } : `token ${token.id}\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`, json);
        return 0;
      }

      case "tokens": {
        // tokens [list] | tokens create <name> ... | tokens revoke <id>; --system for system tokens.
        const sub = tokensSub!;
        const rest = sub === args[0] ? args.slice(1) : args;
        const now = Date.now();
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const expiresAt = expiresIn === undefined ? null : now + expiresIn;
        if (sub === "list") {
          if (values.system) {
            const tokens = (await store.listSystemTokens()).map(({ hash: _h, ...t }) => t);
            print(json ? tokens : table(tokens, ["id", "name", "createdAt", "lastUsedAt", "expiresAt", "revokedAt"]), json);
          } else {
            const tokens = (await conveyor.store.listTokens()).map(({ hash: _h, ...t }) => t);
            print(json ? tokens : table(tokens, ["id", "name", "scopes", "createdAt", "lastUsedAt", "expiresAt", "revokedAt", "replacedBy"]), json);
          }
          return 0;
        }
        if (sub === "create") {
          const name = need(rest[0], "token name");
          if (values.system) {
            if (values.scopes !== undefined) throw new UsageError("a system token has no scopes: it manages tenants and mints their tokens, nothing else");
            const { token, secret } = await createSystemToken(store, name, now, { expiresAt });
            const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
            print(json ? { id: token.id, kind: "system", secret, expiresAt: token.expiresAt } : `system token ${token.id}\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`, json);
            return 0;
          }
          const scopes = need(values.scopes, "--scopes").split(",") as Scope[];
          const { token, secret } = await createToken(conveyor.store, name, scopes, now, { expiresAt, actor: CLI_ACTOR });
          const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
          print(
            json ? { id: token.id, tenantId: token.tenantId, secret, expiresAt: token.expiresAt } : `token ${token.id} (tenant ${token.tenantId})\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`,
            json,
          );
          return 0;
        }
        if (sub === "revoke") {
          const id = need(rest[0], "token id");
          if (values.system) {
            if (!(await store.revokeSystemToken(id, now))) throw new NotFoundError(`system token ${id} not found`);
          } else await revokeToken(conveyor.store, id, now, CLI_ACTOR);
          print("revoked", json);
          return 0;
        }
        throw new UsageError(`unknown tokens command ${sub}: use list, create or revoke`);
      }

      case "audit": {
        // The audit log of one tenant (--tenant, default: the default tenant), newest first, read as
        // the system does (a suspended tenant's too). Ids only: the log holds no secrets.
        if (!(await store.getTenant(tenant))) throw new NotFoundError(`tenant ${tenant} not found`);
        const action = values.action as AuditAction | undefined;
        if (action !== undefined && !AUDIT_ACTIONS.includes(action)) throw new UsageError(`--action must be one of ${AUDIT_ACTIONS.join(", ")}; got "${action}"`);
        const page = await store.listAudit({ tenantId: tenant, action, limit: num("limit", { min: 1 }) ?? 50 });
        // details: what an entry recorded (a group limit's key, its limit before -> after).
        const detailText = (d: unknown): string | undefined =>
          d == null ? undefined : typeof d === "object" && "concurrencyKey" in d ? `${JSON.stringify((d as { concurrencyKey: string }).concurrencyKey)}: limit ${(d as unknown as { before: number | null }).before ?? "none"} -> ${(d as unknown as { after: number | null }).after ?? "none"}` : JSON.stringify(d);
        const rows = page.items.map((e) => ({
          id: e.id,
          at: new Date(e.at).toISOString(),
          actor: e.actor.kind,
          tokenId: e.actor.tokenId,
          action: e.action,
          target: e.targetId,
          requestId: e.requestId,
          // queue.update entries: which settings changed, old and new (null: unset).
          ...(e.changes ? { changes: e.changes } : {}),
          // group_limit entries and the like: what was changed (a group limit: its key, limit before and after).
          ...(e.details != null ? { details: e.details } : {}),
        }));
        // The text table shows the changes column only when a row has some, as `field from->to`.
        const showChanges = rows.some((r) => r.changes);
        const showDetails = rows.some((r) => r.details);
        const textRows = rows.map((r) => ({
          ...r,
          changes: r.changes ? Object.entries(r.changes).map(([k, c]) => `${k} ${c.from ?? "unset"}->${c.to ?? "unset"}`).join(", ") : undefined,
          details: detailText(r.details),
        }));
        const columns = ["id", "at", "actor", "tokenId", "action", "target", "requestId", ...(showChanges ? ["changes"] : []), ...(showDetails ? ["details"] : [])];
        print(json ? rows : table(textRows, columns), json);
        return 0;
      }

      case "tenants": {
        // tenants [list] | create <id> [--name n] [quotas] | suspend <id> | resume <id> | quota <id> ... | usage <id>
        const sub = args[0] ?? "list";
        const now = Date.now();
        if (sub === "list") {
          const tenants = await store.listTenants();
          print(json ? tenants : table(tenants.map((t) => ({ ...t, createdAt: new Date(t.createdAt).toISOString(), updatedAt: new Date(t.updatedAt).toISOString() })), ["id", "name", "status", "createdAt", "updatedAt"]), json);
          return 0;
        }
        const raw = need(args[1], "tenant id");
        let id: TenantId;
        try {
          id = tenantId(raw);
        } catch (err) {
          throw new UsageError((err as ValidationError).message);
        }
        const entry = (action: AuditInput["action"]): AuditInput => ({ actor: CLI_ACTOR, action, targetId: id, at: now });
        if (sub === "create") {
          await store.insertTenant(
            { id, name: values.name ?? id, status: "active", createdAt: now, updatedAt: now, quotas: quotaOptions(values), jobLogCaps: logCapOptions(values) },
            entry("tenant.create"),
          );
          print(json ? await store.getTenant(id) : `created tenant ${id}`, json);
          return 0;
        }
        if (sub === "suspend" || sub === "resume") {
          if (!(await store.setTenantStatus(id, sub === "suspend" ? "suspended" : "active", now, entry(sub === "suspend" ? "tenant.suspend" : "tenant.resume")))) {
            throw new NotFoundError(`tenant ${id} not found`);
          }
          print(json ? await store.getTenant(id) : sub === "suspend" ? `suspended tenant ${id}` : `resumed tenant ${id}`, json);
          return 0;
        }
        if (sub === "quota") {
          const quotas = quotaOptions(values);
          if (Object.keys(quotas).length === 0) {
            throw new UsageError(
              "tenants quota needs at least one of --max-jobs, --max-schedules, --max-webhooks, --max-tokens, --max-enqueue-rate (a number, or unlimited), --max-workers, --max-labels-per-job (a number, or default)",
            );
          }
          const updated = await store.updateTenant(id, { quotas }, now, [entry("tenant.quota")]);
          if (!updated) throw new NotFoundError(`tenant ${id} not found`);
          const show = (v: number | null) => (v === null ? "unlimited" : String(v));
          print(
            json
              ? updated
              : `tenant ${id} quotas: max jobs ${show(updated.quotas.maxUnfinishedJobs)}, max schedules ${show(updated.quotas.maxSchedules)}, max webhooks ${show(updated.quotas.maxWebhooks)}, max tokens ${show(updated.quotas.maxTokens)}, max enqueue rate ${show(updated.quotas.maxEnqueuePerMinute)}/min, max workers ${byDefault(updated.quotas.maxWorkers)}, max labels per job ${byDefault(updated.quotas.maxLabelsPerJob)}`,
            json,
          );
          return 0;
        }
        if (sub === "log-caps") {
          const caps = logCapOptions(values);
          const current = await store.getTenant(id);
          if (!current) throw new NotFoundError(`tenant ${id} not found`);
          // The event goes to the log (other processes see it there); nothing listens in this one.
          const updated = Object.keys(caps).length === 0 ? current : (await store.setTenantJobLogCaps(id, caps, now, entry("tenant.log_caps")))!.tenant;
          const server = { lineBytes: config.jobLogMaxLineBytes, attemptBytes: config.jobLogMaxAttemptBytes, jobBytes: config.jobLogMaxJobBytes, tenantBytes: config.jobLogMaxTenantBytes };
          const show = (name: keyof typeof server) => {
            const own = updated.jobLogCaps[name];
            return own === null ? `${server[name]} (server's setting)` : `${own}`;
          };
          print(
            json
              ? { tenant: id, jobLogCaps: updated.jobLogCaps, server }
              : `tenant ${id} job log caps (bytes): line ${show("lineBytes")}, attempt ${show("attemptBytes")}, job ${show("jobBytes")}, tenant ${show("tenantBytes")}`,
            json,
          );
          return 0;
        }
        if (sub === "usage") {
          const tenant = await store.getTenant(id);
          if (!tenant) throw new NotFoundError(`tenant ${id} not found`);
          const usage = await store.tenantUsage(id, now);
          const defaults = quotaDefaults(config);
          const retention = { workerRetentionMs: config.workerRetentionMs };
          const kept = retention.workerRetentionMs === 0 ? "forever" : `${retention.workerRetentionMs} ms`;
          print(
            json
              ? { tenant: id, quotas: tenant.quotas, limits: effectiveQuotas(tenant.quotas, defaults), usage, retention }
              : `${table(usageRows(tenant.quotas, usage, defaults), ["quota", "used", "limit"])}\nstale and left workers are kept ${kept} (CONVEYOR_WORKER_RETENTION_MS)`,
            json,
          );
          return 0;
        }
        throw new UsageError(`unknown tenants command ${sub}: use list, create, suspend, resume, quota, log-caps or usage`);
      }

      case "token-rotate": {
        const now = Date.now();
        const grace = duration(values.grace, "--grace");
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const { token, secret, previous } = await rotateToken(conveyor.store, need(args[0], "token id"), now, {
          actor: CLI_ACTOR,
          graceSeconds: grace === undefined ? 0 : Math.ceil(grace / 1000),
          ...(expiresIn === undefined ? {} : { expiresAt: now + expiresIn }),
        });
        const until = previous.expiresAt === null ? "" : new Date(previous.expiresAt).toISOString();
        print(
          json
            ? { id: token.id, secret, expiresAt: token.expiresAt, previous: { id: previous.id, expiresAt: previous.expiresAt } }
            : `token ${token.id}\nsecret ${secret}\n(store the secret now; it is not shown again)\nold token ${previous.id} stops working at ${until}`,
          json,
        );
        return 0;
      }

      case "token-revoke": {
        const id = need(args[0], "token id");
        await revokeToken(conveyor.store, id, Date.now(), CLI_ACTOR);
        print("revoked", json);
        return 0;
      }

      default:
        throw new UsageError(`unknown command ${command}`);
    }
  } finally {
    await closeStore();
  }
}

class UsageError extends Error {}

/** A duration as the CLI shows it: the largest of d, h, m, s that divides it, else ms. */
function showDuration(ms: number): string {
  for (const [unit, size] of Object.entries(DURATION_UNITS).reverse()) if (ms % size === 0) return `${ms / size}${unit}`;
  return `${ms}ms`;
}

/** An age as the CLI shows it: its largest whole unit (3d, 5h, 12m, 40s), under a second in ms. */
function showAge(ms: number): string {
  for (const [unit, size] of Object.entries(DURATION_UNITS).reverse()) if (ms >= size) return `${Math.floor(ms / size)}${unit}`;
  return `${ms}ms`;
}

/** --completed-age and the like: a duration, keep (0: never by age), or default (null). */
function ageSetting(value: string | undefined, flag: string): number | null | undefined {
  if (value === undefined) return undefined;
  if (value === "default") return null;
  if (value === "keep" || value === "0") return 0;
  return duration(value, flag);
}

/** --completed-max and the like: a positive number, or none (null). */
function countSetting(value: string | undefined, flag: string): number | null | undefined {
  if (value === "none") return null;
  return int(value, flag, { min: 1 });
}

function onOff(value: string, flag: string): boolean {
  if (value !== "on" && value !== "off") throw new UsageError(`${flag} must be on or off, got "${value}"`);
  return value === "on";
}

/** --died-before / --died-after: an ISO time, or a duration ago (2h). */
function timeOption(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined;
  if (/^\d{1,9}[smhd]$/.test(value.trim())) return Date.now() - duration(value, flag)!;
  const t = Date.parse(value);
  if (!/^\d{4}-\d{2}-\d{2}/.test(value) || Number.isNaN(t)) throw new UsageError(`${flag} must be an ISO time (2026-01-05T12:00:00Z) or a duration ago (2h), got "${value}"`);
  return t;
}

function rateOption(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  if (!/^\d+(\.\d+)?$/.test(value.trim()) || Number(value) <= 0) throw new UsageError(`--rate must be a positive number, got "${value}"`);
  return Number(value);
}

/** Replay's and purge's filter options. */
function filterOptions(values: Record<string, unknown>): ReplayFilter {
  const str = (k: string) => values[k] as string | undefined;
  const out: ReplayFilter = {
    errorContains: str("error"),
    minAttempts: int(str("min-attempts"), "--min-attempts", { min: 0 }),
    diedBefore: timeOption(str("died-before"), "--died-before"),
    diedAfter: timeOption(str("died-after"), "--died-after"),
    jobIds: str("ids")
      ?.split(",")
      .map((id) => id.trim())
      .filter(Boolean),
  };
  return Object.fromEntries(Object.entries(out).filter(([, v]) => v !== undefined)) as ReplayFilter;
}

function retentionText(queue: string, r: QueueRetention, globalMs: number): string {
  const age = (own: number | null, state: "completed" | "cancelled" | "dead") => {
    if (own === 0) return "kept";
    if (own !== null) return showDuration(own);
    const fallback = state === "dead" ? 0 : globalMs;
    return `${fallback === 0 ? "kept" : showDuration(fallback)} (default)`;
  };
  const rows = (["completed", "cancelled", "dead"] as const).map((state) => ({
    state,
    "max age": age(r[`${state}MaxAgeMs`], state),
    "max count": r[`${state}MaxCount`],
  }));
  const off = globalMs === 0 ? "\nretention is off (CONVEYOR_RETENTION_MS=0): nothing is deleted or archived" : "";
  return `queue ${queue} (archive: ${r.archive ? "on" : "off"})\n${table(rows, ["state", "max age", "max count"])}${off}`;
}

function replayText(r: ReplayResult): string {
  const lines = r.dryRun
    ? [`dry run: ${r.matched} dead job${r.matched === 1 ? "" : "s"} match; this run would replay ${r.replayed.length} and skip ${r.skipped.length}`]
    : [`replayed ${r.replayed.length} job${r.replayed.length === 1 ? "" : "s"}`];
  for (const x of r.skipped) lines.push(`${r.dryRun ? "would skip" : "skipped"} ${x.jobId}: ${x.error}`);
  if (r.quotaReached) lines.push("stopped at the tenant's job quota");
  if (r.cursor !== null) lines.push(`more: run again with --cursor ${r.cursor}`);
  return lines.join("\n");
}

function purgeText(r: PurgeResult, what: string, command: string): string {
  const kept = r.kept > 0 ? ` (${r.kept} kept: unfinished jobs depend on them)` : "";
  if (!r.dryRun) return `deleted ${r.deleted} ${what}${kept}`;
  if (r.matched === 0) return `no ${what} to delete${kept}`;
  const lines = [`${r.matched} ${what} would be deleted${kept}`];
  if (r.matched > r.limit) {
    lines.push(`that is more than one ${command} may delete (--limit ${r.limit}, at most 10000): narrow the filter or raise --limit`);
  } else lines.push(`to delete them, run again with --confirm ${r.matched}`);
  return lines.join("\n");
}

const FLAG_DAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/**
 * --weekly days@from-to: days as a list (mon,wed,fri), a range (mon-fri; fri-mon wraps round the
 * weekend) or both (mon-wed,fri), then the times. The range is checked by parseQueueHours.
 */
function weeklyFlag(flag: string): { days: string[]; from: string; to: string } {
  const m = /^([a-z,-]+)@(\d{2}:\d{2})-(\d{2}:\d{2})$/i.exec(flag);
  if (!m) throw new UsageError(`--weekly ${flag}: expected days@HH:MM-HH:MM, such as mon-fri@09:00-17:30`);
  const days: string[] = [];
  for (const part of m[1]!.toLowerCase().split(",")) {
    const [a, b] = part.split("-");
    const start = FLAG_DAYS.indexOf(a!);
    const end = b === undefined ? start : FLAG_DAYS.indexOf(b);
    if (start < 0 || end < 0 || part.split("-").length > 2) throw new UsageError(`--weekly ${flag}: ${part} is not a day or a range of days (sun, mon, ... sat)`);
    for (let d = start; ; d = (d + 1) % 7) {
      days.push(FLAG_DAYS[d]!);
      if (d === end) break;
    }
  }
  return { days, from: m[2]!, to: m[3]! };
}

/** --blackout start/end[/label]: the instants as blackouts take them (checked by parseQueueHours). */
function blackoutFlag(flag: string): { start: string | number; end: string | number; label?: string } {
  const [start, end, ...label] = flag.split("/");
  if (!start || !end) throw new UsageError(`--blackout ${flag}: expected start/end[/label], such as 2026-12-24T00:00Z/2026-12-27T00:00Z/Christmas`);
  const instant = (v: string) => (/^\d+$/.test(v) ? Number(v) : v);
  return { start: instant(start), end: instant(end), ...(label.length > 0 ? { label: label.join("/") } : {}) };
}

/** Changes made from the CLI: an operator with database access, no token. */
const CLI_ACTOR: AuditActor = { kind: "cli", tokenId: null, requestId: null };

/** The job log cap options given (a number of bytes, or "default": the server's setting). */
function logCapOptions(values: Record<string, unknown>): Partial<TenantJobLogCaps> {
  const flags: [string, keyof TenantJobLogCaps][] = [
    ["line-bytes", "lineBytes"],
    ["attempt-bytes", "attemptBytes"],
    ["job-bytes", "jobBytes"],
    ["tenant-bytes", "tenantBytes"],
  ];
  const out: Partial<TenantJobLogCaps> = {};
  for (const [flag, key] of flags) {
    const raw = values[flag] as string | undefined;
    if (raw === undefined) continue;
    out[key] = raw.trim().toLowerCase() === "default" ? null : int(raw, `--${flag}`, { min: 1 })!;
  }
  return out;
}

/** The quota options given (a number, or "unlimited" for none). */
function quotaOptions(values: Record<string, unknown>): Partial<TenantQuotas> {
  const flags: [string, keyof TenantQuotas][] = [
    ["max-jobs", "maxUnfinishedJobs"],
    ["max-schedules", "maxSchedules"],
    ["max-webhooks", "maxWebhooks"],
    ["max-tokens", "maxTokens"],
    ["max-enqueue-rate", "maxEnqueuePerMinute"],
    ["max-open-batches", "maxOpenBatches"],
    ["max-jobs-per-batch", "maxJobsPerBatch"],
  ];
  const out: Partial<TenantQuotas> = {};
  for (const [flag, key] of flags) {
    const raw = values[flag] as string | undefined;
    if (raw === undefined) continue;
    // The batch quotas have a deployment default instead of "unlimited": `default` clears the tenant's own.
    const defaulted = (DEFAULTED_QUOTAS as string[]).includes(key);
    const none = defaulted ? "default" : "unlimited";
    if (defaulted && raw.trim() === "unlimited") throw new UsageError(`--${flag} takes a number, or default (the deployment's: CONVEYOR_DEFAULT_${flag.toUpperCase().replaceAll("-", "_")})`);
    out[key] = raw.trim() === none ? null : int(raw, `--${flag}`, { min: 0 })!;
  }
  // These two default to the deployment's setting (null), which "default" asks for.
  for (const [flag, key] of [
    ["max-workers", "maxWorkers"],
    ["max-labels-per-job", "maxLabelsPerJob"],
  ] as const) {
    const raw = values[flag] as string | undefined;
    if (raw === undefined) continue;
    if (raw.trim() === "unlimited") throw new UsageError(`--${flag} takes a number, or default (the deployment's CONVEYOR_${flag.replaceAll("-", "_").toUpperCase()})`);
    out[key] = raw.trim() === "default" ? null : int(raw, `--${flag}`, { min: 0 })!;
  }
  return out;
}

/** A defaulted quota (maxWorkers, maxLabelsPerJob) as the CLI shows it. */
const byDefault = (v: number | null) => (v === null ? "default" : String(v));

/** A tenant's usage against its quotas, as table rows (a defaulted quota shows the limit it is at). */
function usageRows(q: TenantQuotas, u: TenantUsage, defaults: QuotaDefaults = {}) {
  const limit = (v: number | null) => (v === null ? "unlimited" : v);
  // A defaulted quota the tenant doesn't set: the deployment's default, marked as such.
  const defaulted = (name: DefaultedQuota) => (q[name] !== null ? q[name] : defaults[name] == null ? (name === "maxWorkers" ? "unlimited (default)" : "unlimited") : `${defaults[name]} (default)`);
  return [
    { quota: "unfinished jobs", used: u.unfinishedJobs, limit: limit(q.maxUnfinishedJobs) },
    { quota: "schedules", used: u.schedules, limit: limit(q.maxSchedules) },
    { quota: "webhooks", used: u.webhooks, limit: limit(q.maxWebhooks) },
    { quota: "tokens", used: u.tokens, limit: limit(q.maxTokens) },
    { quota: "enqueues in the last minute", used: u.enqueuesLastMinute, limit: limit(q.maxEnqueuePerMinute) },
    { quota: "open batches", used: u.openBatches, limit: defaulted("maxOpenBatches") },
    { quota: "jobs in the largest open batch", used: u.largestOpenBatch, limit: defaulted("maxJobsPerBatch") },
    { quota: "workers (active or draining)", used: u.workers, limit: defaulted("maxWorkers") },
  ];
}

/**
 * `conveyor migrate --status` and `--dry-run`: where the schema stands, and what `conveyor
 * migrate` would run, changing nothing. A SQLite file is opened read-only, and one that doesn't
 * exist yet isn't created. Exits 1 if migrate would refuse the database.
 */
async function migrateReport(
  config: ReturnType<typeof loadConfig>,
  opts: { dbPathGiven: boolean; dryRun: boolean; json: boolean; logger: ReturnType<typeof createLogger> },
): Promise<number> {
  const choice = chooseStore(config, { dbPathGiven: opts.dbPathGiven, env: process.env });
  for (const w of choice.warnings) opts.logger.warn(w);
  const missing = choice.backend === "sqlite" && !existsSync(config.dbPath);
  const { store } = missing
    ? { store: new SqliteStore(":memory:") }
    : await createStore(config, { dbPathGiven: opts.dbPathGiven, sqlite: { readOnly: true } });
  try {
    const status = await store.migrationStatus();
    // Whether the database (the SQLite file, the PostgreSQL schema) exists yet.
    const exists = !missing && (!("schemaExists" in store) || (await (store as { schemaExists(): Promise<boolean> }).schemaExists()));
    if (opts.json) {
      print({ backend: choice.backend, location: choice.location, exists, ...status }, true);
      return status.error ? 1 : 0;
    }
    const lines = [`${choice.backend} ${choice.location}${exists ? "" : " (does not exist yet)"}: schema version ${status.version}, this release: ${status.latest}`];
    if (!opts.dryRun) {
      lines.push("", "applied:");
      if (status.applied.length === 0) lines.push("  (none)");
      for (const m of status.applied) {
        const when = m.appliedAt === null ? "applied before history was kept" : new Date(m.appliedAt).toISOString();
        lines.push(`  ${String(m.version).padStart(3)}  ${m.name.padEnd(36)} ${m.checksum ?? m.expected ?? "?"}  ${m.status === "ok" ? when : `${m.status.toUpperCase()}: ${describeStatus(m)}`}`);
      }
      lines.push("", "pending:");
      if (status.pending.length === 0) lines.push("  (none)");
      for (const m of status.pending) lines.push(`  ${String(m.version).padStart(3)}  ${m.name.padEnd(36)} ${m.checksum}`);
    } else {
      if (status.pending.length === 0 && !status.error) lines.push("nothing to run: the schema is up to date");
      const unrecorded = status.applied.filter((m) => m.status === "unrecorded");
      if (unrecorded.length > 0) lines.push(`would record ${unrecorded.length} migration(s) applied before history was kept: ${unrecorded.map((m) => m.version).join(", ")}`);
      for (const m of status.pending) lines.push("", `-- migration ${m.version} (${m.name}), sha256 ${m.checksum}`, m.sql.trim());
    }
    if (status.error) lines.push("", `error: migrate would refuse this database: ${status.error}`);
    print(lines.join("\n"), false);
    return status.error ? 1 : 0;
  } finally {
    await store.close();
  }
}

/** What becomes of jobs that were running on the old database. */
const ACTIVE_JOBS_NOTE = (n: number) =>
  `${n} job${n === 1 ? " was" : "s were"} active (leased to a worker of the old database) when exported. ` +
  "They keep their leases; their workers can't reach the new database, so when a lease expires the reaper there ends it like a crashed worker's: " +
  "the job is retried after its backoff (the attempt counts) or, with no attempts left, dead. Stop every worker on the old database before exporting to avoid this.";

/**
 * Up to `limit` items of a list whose pages can be short (each call examines a bounded number of
 * rows: the unroutable jobs, workers by label), following the cursor until there are that many
 * or the list ends. nextCursor: where the rest starts (null: nothing more).
 */
async function upTo<T>(limit: number, fetch: (cursor: string | undefined, limit: number) => Promise<Page<T>>): Promise<Page<T>> {
  const items: T[] = [];
  let cursor: string | undefined;
  for (;;) {
    const page = await fetch(cursor, limit - items.length);
    items.push(...page.items);
    if (page.nextCursor === null || items.length >= limit) return { items, nextCursor: page.nextCursor };
    cursor = page.nextCursor;
  }
}

/** What an import tells about workers: none came along; and the retention setting, if it differs. */
export function workerNotes(report: ImportReport, retentionMs: number): string[] {
  const notes = [
    "workers are not imported (they are processes of the old database): start the workers against the new one and they register there" +
      (report.labelledWaitingJobs > 0
        ? `. Until a worker with their labels registers, ${report.labelledWaitingJobs} waiting job${report.labelledWaitingJobs === 1 ? " requires" : "s require"} labels no worker offers (conveyor unroutable lists them)`
        : ""),
  ];
  const source = report.header.settings?.workerRetentionMs;
  if (source !== undefined && source !== retentionMs) {
    notes.push(`the old deployment kept stale and left workers ${describeRetention(source)}, this one ${describeRetention(retentionMs)}: set CONVEYOR_WORKER_RETENTION_MS to keep the old setting`);
  }
  return notes;
}

const describeRetention = (ms: number) => (ms === 0 ? "forever" : `for ${ms} ms`);

/** `conveyor export`: the SQLite database, streamed as JSON lines (see storage/transfer.ts). */
async function exportCommand(config: ReturnType<typeof loadConfig>, opts: { dbPathGiven: boolean; out?: string }): Promise<number> {
  if (chooseStore(config, { dbPathGiven: opts.dbPathGiven }).backend !== "sqlite") {
    throw new UsageError("export reads a SQLite database: unset CONVEYOR_DATABASE_URL and give the file with --db or CONVEYOR_DB");
  }
  if (!existsSync(config.dbPath)) throw new UsageError(`no SQLite database at ${config.dbPath}`);
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(config.dbPath, { readOnly: true });
  const out = opts.out && opts.out !== "-" ? privateFile(opts.out) : process.stdout;
  try {
    const footer = await exportSqlite(db, out, Date.now(), { settings: { workerRetentionMs: config.workerRetentionMs } });
    if (out !== process.stdout) await new Promise<void>((resolve, reject) => (out as WriteStream).end((err?: Error | null) => (err ? reject(err) : resolve())));
    const total = Object.values(footer.tables).reduce((n, t) => n + t.rows, 0);
    process.stderr.write(`exported ${total} rows from ${config.dbPath}: ${Object.entries(footer.tables).map(([t, s]) => `${t} ${s.rows}`).join(", ")}\n`);
    if (footer.activeJobs > 0) process.stderr.write(`warning: ${ACTIVE_JOBS_NOTE(footer.activeJobs)}\n`);
    return 0;
  } finally {
    db.close();
  }
}

/** `conveyor import`: an export into the PostgreSQL schema, in one transaction, verified. */
async function importCommand(
  config: ReturnType<typeof loadConfig>,
  opts: { file?: string; verifyOnly: boolean; json: boolean; logger: ReturnType<typeof createLogger> },
): Promise<number> {
  if (!opts.file) throw new UsageError("import needs the export file (or - for stdin)");
  if (chooseStore(config).backend !== "postgres") throw new UsageError("import writes to PostgreSQL: set CONVEYOR_DATABASE_URL");
  const input = opts.file === "-" ? process.stdin : createReadStream(opts.file);
  const { store } = await createStore(config, { logger: opts.logger });
  try {
    let report: ImportReport;
    try {
      report = await importPostgres(store as PostgresStore, input, { verifyOnly: opts.verifyOnly, quotaDefaults: quotaDefaults(config) });
    } catch (err) {
      if (!(err instanceof ImportMismatch)) throw err;
      report = err.report;
    }
    if (opts.json) print(report, true);
    else {
      print(
        table(
          report.tables.map((t) => ({
            table: t.table,
            source: t.source.rows,
            target: t.target.rows,
            checksum: t.source.checksum === t.target.checksum ? `${t.target.checksum.slice(0, 16)}… same` : `DIFFERENT (source ${t.source.checksum.slice(0, 12)}…, target ${t.target.checksum.slice(0, 12)}…)`,
            ok: t.ok ? "ok" : "MISMATCH",
          })) as never,
          ["table", "source", "target", "checksum", "ok"],
        ),
        false,
      );
      if (!report.ok) process.stderr.write(`error: ${new ImportMismatch(report).message}\n`);
      else process.stdout.write(opts.verifyOnly ? "the target matches the export\n" : "imported and verified\n");
      if (report.activeJobs > 0 && !opts.verifyOnly) process.stderr.write(`note: ${ACTIVE_JOBS_NOTE(report.activeJobs)}\n`);
      if (report.ok && !opts.verifyOnly) for (const note of workerNotes(report, config.workerRetentionMs)) process.stderr.write(`note: ${note}\n`);
    }
    return report.ok ? 0 : 1;
  } finally {
    await store.close();
  }
}

function describeStatus(m: { status: string; checksum: string | null; expected: string | null }): string {
  if (m.status === "changed") return `this release's SQL has checksum ${m.expected}`;
  if (m.status === "unknown") return "this release doesn't have this migration";
  return "recorded by the next `conveyor migrate`";
}

/** A flow's jobs, with dependencies shown by key (or id, for jobs outside the flow). */
/** A batch's counts by state, as a table (only the states it has jobs in). */
function batchTable(batch: Batch): string {
  return table(JOB_STATES.filter((st) => batch.counts[st] > 0).map((st) => ({ state: st, jobs: batch.counts[st] })) as never, ["state", "jobs"]);
}

function flowTable(flow: Flow): string {
  const keyOf = new Map(flow.jobs.map((j) => [j.id, j.flowKey]));
  const rows = flow.jobs.map((j) => ({
    key: j.flowKey,
    id: j.id,
    queue: j.queue,
    name: j.name,
    state: j.state,
    dependsOn:
      flow.edges
        .filter((e) => e.childId === j.id)
        .map((e) => keyOf.get(e.parentId) ?? e.parentId)
        .join(",") || null,
  }));
  return table(rows, ["key", "id", "queue", "name", "state", "dependsOn"]);
}

/**
 * A file for writing that only its owner can read (mode 0600): an export holds webhook secrets and
 * token hashes. The mode is set on the open descriptor too, because open() only applies it to a
 * file it creates, and an existing file keeps its permissions.
 */
function privateFile(path: string): WriteStream {
  const fd = openSync(path, "w", 0o600);
  try {
    fchmodSync(fd, 0o600);
  } catch (err) {
    createWriteStream(path, { fd }).destroy();
    throw err;
  }
  return createWriteStream(path, { fd });
}

const DURATION_UNITS: Record<string, number> = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

/** A duration option ("90s", "15m", "12h", "30d") in ms. */
function duration(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined;
  const m = /^(\d{1,9})([smhd])$/.exec(value.trim());
  if (!m) throw new UsageError(`${flag} must be a number followed by s, m, h or d (e.g. 30d), got "${value}"`);
  return Number(m[1]) * DURATION_UNITS[m[2]!]!;
}

/**
 * An error of a deadline call with the library's names of the settings replaced by the options'
 * (expiresAt: --expires-at, ...), so that the message says what to change on the command line.
 * Its type is kept (a refusal is still a conflict or a validation error).
 */
async function inFlagTerms<T>(call: Promise<T>): Promise<T> {
  try {
    return await call;
  } catch (err) {
    if (err instanceof Error) {
      err.message = err.message
        .replace(/\bdefaultExpireAfterMs\b/g, "--default-expire-after")
        .replace(/\bexpireAfterMs\b/g, "--expire-after")
        .replace(/\bexpiresAt\b/g, "--expires-at");
    }
    throw err;
  }
}

/** A deadline duration option: a duration ("90s", "15m", "12h", "30d"), or 0 for none. */
function deadlineDuration(value: string | undefined, flag: string): number | undefined {
  if (value?.trim() === "0") return 0;
  const ms = duration(value, flag);
  // The longest deadline Conveyor takes (MAX_DELAY_MS), said in the option's own units.
  if (ms !== undefined && ms > 36_525 * DURATION_UNITS.d!) throw new UsageError(`${flag} must be at most 36525d (100 years), got "${value}"`);
  return ms;
}

/** --expire-after or --expires-at, as enqueue and retry take them (checked: one of them, a time to come). */
function deadlineOptions(values: { "expire-after"?: string; "expires-at"?: string }): { expireAfterMs?: number; expiresAt?: number } {
  const after = values["expire-after"];
  const at = values["expires-at"];
  if (after !== undefined && at !== undefined) throw new UsageError("give --expire-after or --expires-at, not both");
  if (after !== undefined) return { expireAfterMs: deadlineDuration(after, "--expire-after")! };
  if (at === undefined) return {};
  const expiresAt = Date.parse(at);
  if (Number.isNaN(expiresAt)) throw new UsageError(`--expires-at must be an ISO-8601 time (e.g. 2030-01-31T12:00:00Z), got "${at}"`);
  if (expiresAt <= Date.now()) throw new UsageError(`--expires-at must be in the future, got ${new Date(expiresAt).toISOString()}`);
  return { expiresAt };
}

/** Parse an integer option strictly: "abc", "", "1.5" and "1e3" are errors, not NaN or 0. */
/** The logs command's filters, parsed as the HTTP route parses them; an error names the flag. */
function logFilters(text: JobLogFilterText): ReturnType<typeof parseJobLogFilters> {
  try {
    return parseJobLogFilters(text);
  } catch (err) {
    if (!(err instanceof ValidationError)) throw err;
    const flags: Record<string, string> = { attempt: "--attempt", minLevel: "--min-level", limit: "--limit" };
    throw new UsageError(err.message.replace(/^(attempt|minLevel|limit)\b/, (k) => flags[k]!));
  }
}

function int(value: string | undefined, flag: string, opts: { min?: number; max?: number } = {}): number | undefined {
  if (value === undefined) return undefined;
  if (!/^-?\d+$/.test(value.trim())) throw new UsageError(`${flag} must be an integer, got "${shown(value)}"`);
  const n = Number(value);
  if (opts.min !== undefined && n < opts.min) throw new UsageError(`${flag} must be >= ${opts.min}, got ${n}`);
  if (opts.max !== undefined && n > opts.max) throw new UsageError(`${flag} must be <= ${opts.max}, got ${n}`);
  return n;
}

/** A fraction flag (--failure-rate): a plain decimal number; its range is checked with the other settings. */
function fraction(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined;
  if (!/^(\d+(\.\d+)?|\.\d+)$/.test(value.trim())) throw new UsageError(`${flag} must be a number, got "${shown(value)}"`);
  return Number(value);
}

function waitForSignal(): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      process.off("SIGINT", done);
      process.off("SIGTERM", done);
      resolve();
    };
    process.on("SIGINT", done);
    process.on("SIGTERM", done);
  });
}

/** True when this file is the program being run (directly, or through the npm bin symlink). */
function isEntryPoint(): boolean {
  try {
    return process.argv[1] !== undefined && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url);
  } catch {
    return false;
  }
}

if (isEntryPoint()) {
  void main(process.argv.slice(2)).then((code) => process.exit(code));
}

/** A word as a POSIX shell would read it back: as is when it's plain, else single-quoted. */
function shellWord(word: string): string {
  return /^[A-Za-z0-9_.:@%+=,\/-]+$/.test(word) ? word : `'${word.replace(/'/g, `'\\''`)}'`;
}
