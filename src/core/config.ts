import { checkSchemaName } from "../storage/postgres/db.js";
import { MAX_TIMER_MS } from "../util/limits.js";
import { DEFAULT_MAX_QUEUE_LABELS } from "../metrics/fold.js";
import { BREAKER_MAX_QUEUES_RANGE, DEFAULT_BREAKER_MAX_QUEUES } from "./breaker.js";
import type { LogLevel } from "./logger.js";
import type { QuotaDefaults } from "./tenant.js";

export interface ConveyorConfig {
  dbPath: string;
  host: string;
  port: number;
  logLevel: LogLevel;
  /** How long a claimed job is leased to a worker before it can be reclaimed. */
  leaseMs: number;
  /** How often workers extend the lease of running jobs. */
  heartbeatMs: number;
  /**
   * A registered worker that sends no heartbeat for longer than this is stale: the maintenance
   * sweep (every reaperIntervalMs) marks it so and takes its running jobs back at once, without
   * waiting for their leases to expire. Must be longer than heartbeatMs.
   */
  workerTimeoutMs: number;
  /**
   * How long a drained worker gets to finish its running jobs (the drain deadline, unless the
   * drain names one). After it, the worker sweep hands the jobs still running over to other
   * workers, each using an attempt, and the worker has left.
   */
  drainTimeoutMs: number;
  /**
   * The deployment's default of the tenant quota maxWorkers (registered workers active or
   * draining), for a tenant without its own. 0: unlimited.
   */
  maxWorkers: number;
  /**
   * The deployment's default of the tenant quota maxLabelsPerJob (how many labels a job may
   * require), for a tenant without its own: 0 to 32 (a job holds at most 32).
   */
  maxLabelsPerJob: number;
  /**
   * Retention of the worker registry: a stale or left worker (one that isn't coming back without
   * registering again) is removed this long after it went stale or left, unless it still holds a
   * running job. Its jobs are left as they are. 0 keeps them forever.
   */
  workerRetentionMs: number;
  reaperIntervalMs: number;
  schedulerIntervalMs: number;
  webhookTimeoutMs: number;
  /** Attempts per webhook delivery; after the last one fails, the delivery is dead ("failed" in the API). */
  webhookMaxAttempts: number;
  /** First retry delay of a failed webhook delivery; each retry waits twice as long (with jitter), up to webhookRetryMaxMs. */
  webhookRetryBaseMs: number;
  webhookRetryMaxMs: number;
  /**
   * Completed and cancelled jobs older than this are deleted by the janitor (dead jobs are kept). A
   * queue's own limits (QueueRetention, docs/retention.md) take precedence. 0 turns the janitor off,
   * queues' own limits included.
   */
  retentionMs: number;
  /**
   * Jobs one retention pass deletes (or archives) at most, fair between tenants (docs/retention.md:
   * sizing). A pass is one transaction: on SQLite it holds the database's write lock that long.
   */
  retentionBatchSize: number;
  /** How often each process (serve, worker) runs a retention pass. */
  retentionIntervalMs: number;
  /**
   * Events older than this are deleted from the event log once every consumer has processed
   * them (never before). 0: processed events are kept (the row cap still applies).
   */
  eventRetentionMs: number;
  /**
   * Size guard of the event log: above this many rows, processed events are deleted oldest first
   * even within the retention window. Unprocessed events are never deleted: if they alone are
   * over the cap, it is only reported (a warning and a gauge). 0: no cap.
   */
  eventMaxRows: number;
  /** PostgreSQL: how often the sequencer looks for events to give positions to, between nudges. */
  eventPollMs: number;
  /** Warn when an event consumer's oldest unprocessed event is older than this. 0: never. */
  eventBacklogWarnMs: number;
  /** Event streams (GET /v1/events) a serve process keeps open at once; more are refused with 503. */
  streamMaxConnections: number;
  /**
   * Event streams one tenant keeps open at once in a serve process (a share of
   * streamMaxConnections); more are refused with 429 (LimitExceededError). Stops one tenant from
   * taking every stream of a process.
   */
  streamMaxPerTenant: number;
  /** An event stream whose client has not read this many bytes yet is closed (the client is too slow). */
  streamMaxBufferBytes: number;
  /** How often an event stream sends a heartbeat comment. */
  streamHeartbeatMs: number;
  /**
   * The most distinct queue labels the folded metrics (counters and histograms by queue) keep;
   * queues seen after that are counted as queue="other". Bounds the number of series.
   */
  metricsMaxQueues: number;
  /**
   * Concurrency groups with a limit that get series in /metrics (conveyor_group_jobs and
   * conveyor_group_limit), per tenant and scrape: full groups first, then the rest in queue and
   * key order. 0: no group metrics.
   */
  metricsMaxGroups: number;
  /**
   * Bulk action calls (previews and batches together) one tenant may make per minute, through one
   * Conveyor (in serve: per tenant and process); more are refused with 429 (LimitExceededError)
   * and a Retry-After. 0: no limit. See docs/tags.md, "Abuse and limits".
   */
  bulkMaxCallsPerMinute: number;
  maxPayloadBytes: number;
  /**
   * A postgres:// or postgresql:// URL: use PostgreSQL instead of the SQLite file at `dbPath`.
   * Null (not set) keeps SQLite.
   */
  databaseUrl: string | null;
  /** PostgreSQL: the schema that holds Conveyor's tables. */
  databaseSchema: string;
  /** PostgreSQL: the most connections each process opens. */
  databasePoolSize: number;
  /** PostgreSQL: how long to wait for a connection (to open, or to be free in the pool). */
  databaseConnectTimeoutMs: number;
  /** PostgreSQL: the longest a statement may run (statement_timeout); 0 for no limit. */
  databaseStatementTimeoutMs: number;
  /**
   * PostgreSQL: idle_in_transaction_session_timeout, a backstop on the server: a session that
   * sits in an open transaction without sending anything for this long is ended (its locks
   * released). Conveyor's transactions never wait on anything but the database, so only a stalled
   * process (paused, stuck) hits it. 0 for no limit.
   */
  databaseIdleInTransactionTimeoutMs: number;
  /**
   * Bring the schema up to date on start (the default). With false, a process whose database is
   * behind refuses to start instead; run `conveyor migrate` to upgrade it.
   */
  autoMigrate: boolean;
  /**
   * PostgreSQL: wake idle workers in other processes at once with LISTEN/NOTIFY (true). False:
   * they find new work by polling, as with SQLite (needed behind a pooler in transaction mode).
   */
  databaseListen: boolean;
  /** The largest result a job may complete with (bytes of JSON). */
  maxResultBytes: number;
  /** The most jobs one call may create in a batch (createBatch with its jobs, or one addToBatch). */
  batchMaxJobs: number;
  /** The most jobs one whole-batch cancel or retry may change; a batch with more is refused, unchanged. */
  batchOperationMaxJobs: number;
  /** The maxOpenBatches quota of a tenant that sets none of its own; 0: unlimited. */
  defaultMaxOpenBatches: number;
  /** The maxJobsPerBatch quota of a tenant that sets none of its own; 0: unlimited. */
  defaultMaxJobsPerBatch: number;
  /**
   * DEVELOPMENT ONLY: serve the API without authentication. Refused unless `host` is a loopback
   * address, and Host and Origin checks still apply. Authentication is otherwise always on, even
   * before the first token exists (create one with `conveyor token-create`).
   */
  insecureDisableAuth: boolean;
  /**
   * Host names the API answers to (the Host header, without the port). Empty: localhost,
   * 127.0.0.1, ::1 and `host` itself (unless it is a wildcard address). "*" allows any host.
   * Requests for other hosts get 421, which is what defeats DNS rebinding against a local server.
   */
  allowedHosts: string[];
  /** Deliver webhooks to loopback, private, link-local and other internal addresses (development and tests only). */
  webhookAllowPrivate: boolean;
  /** Refuse webhook URLs that are not https. */
  webhookRequireHttps: boolean;
  /** The HTTP server: time to receive a request's headers, and the whole request. */
  httpHeadersTimeoutMs: number;
  httpRequestTimeoutMs: number;
  /** How long an idle keep-alive connection stays open. */
  httpKeepAliveTimeoutMs: number;
  /** Connections the HTTP server holds at once; more are closed as they arrive. */
  httpMaxConnections: number;
  /**
   * The key list cursors are signed with (at least 32 characters). Null: each server process
   * makes its own, and a cursor only works on the process that issued it.
   */
  cursorSecret: string | null;
  /** How long audit log entries are kept (ms); 0 keeps them forever. Default 90 days. */
  auditRetentionMs: number;
  // Job logs (docs/job-logs.md): the size caps, in bytes as a line is counted (its message and
  // fields plus a fixed per-line overhead). A line that would pass any of them is dropped and
  // counted on its attempt. Each cap must be at least the one before it.
  /** Job logs: the largest line. */
  jobLogMaxLineBytes: number;
  /** Job logs: all the lines of one attempt of a job. */
  jobLogMaxAttemptBytes: number;
  /** Job logs: all the lines of one job, every attempt included. */
  jobLogMaxJobBytes: number;
  /** Job logs: all the lines of one tenant's jobs. */
  jobLogMaxTenantBytes: number;
  /**
   * Job logs: how long the lines of a finished job (completed, dead or cancelled) are kept after it
   * finished; older ones are pruned, the job and its log's counters stay (docs/job-logs.md). 0
   * (the default): as long as the job.
   */
  jobLogRetentionMs: number;
  /**
   * Job logs: the most bytes (as lines are counted) one page of a job's log may hold, besides its
   * line limit; a page always has at least one line, whatever its size. Default 1 MiB.
   */
  jobLogPageMaxBytes: number;
  /** Job logs: reads (GET .../logs and .../logs/summary) a tenant may make of one API process, per second. */
  jobLogReadsPerSecond: number;
  /** Job logs: appends (POST .../logs, HTTP workers) a tenant may make to one API process, per second. */
  jobLogAppendsPerSecond: number;
  /**
   * The most queues with a circuit breaker each tenant may have (CONVEYOR_BREAKER_MAX_QUEUES); one
   * more is refused (409). Default DEFAULT_BREAKER_MAX_QUEUES (1000); an integer from 1 to 1,000,000.
   */
  breakerMaxQueues: number;
}

export const DEFAULT_CONFIG: ConveyorConfig = {
  dbPath: "./conveyor.db",
  host: "127.0.0.1",
  port: 7420,
  logLevel: "info",
  leaseMs: 30_000,
  heartbeatMs: 10_000,
  workerTimeoutMs: 30_000,
  drainTimeoutMs: 300_000,
  maxWorkers: 0,
  maxLabelsPerJob: 32,
  workerRetentionMs: 7 * 24 * 60 * 60 * 1000,
  reaperIntervalMs: 5_000,
  schedulerIntervalMs: 1_000,
  webhookTimeoutMs: 5_000,
  webhookMaxAttempts: 5,
  webhookRetryBaseMs: 2_000,
  webhookRetryMaxMs: 300_000,
  retentionMs: 7 * 24 * 60 * 60 * 1000,
  retentionBatchSize: 1000,
  retentionIntervalMs: 60_000,
  eventRetentionMs: 7 * 24 * 60 * 60 * 1000,
  eventMaxRows: 1_000_000,
  eventPollMs: 250,
  eventBacklogWarnMs: 10 * 60 * 1000,
  streamMaxConnections: 100,
  streamMaxPerTenant: 50,
  streamMaxBufferBytes: 1024 * 1024,
  streamHeartbeatMs: 15_000,
  metricsMaxQueues: DEFAULT_MAX_QUEUE_LABELS,
  metricsMaxGroups: 50,
  bulkMaxCallsPerMinute: 60,
  maxPayloadBytes: 256 * 1024,
  databaseUrl: null,
  databaseSchema: "conveyor",
  databasePoolSize: 10,
  databaseConnectTimeoutMs: 10_000,
  databaseStatementTimeoutMs: 30_000,
  databaseIdleInTransactionTimeoutMs: 60_000,
  autoMigrate: true,
  databaseListen: true,
  maxResultBytes: 256 * 1024,
  batchMaxJobs: 10_000,
  batchOperationMaxJobs: 10_000,
  defaultMaxOpenBatches: 1000,
  defaultMaxJobsPerBatch: 100_000,
  insecureDisableAuth: false,
  allowedHosts: [],
  webhookAllowPrivate: false,
  webhookRequireHttps: false,
  httpHeadersTimeoutMs: 10_000,
  httpRequestTimeoutMs: 30_000,
  httpKeepAliveTimeoutMs: 5_000,
  httpMaxConnections: 1000,
  cursorSecret: null,
  auditRetentionMs: 90 * 24 * 60 * 60 * 1000,
  jobLogMaxLineBytes: 8 * 1024,
  jobLogMaxAttemptBytes: 1024 * 1024,
  jobLogMaxJobBytes: 4 * 1024 * 1024,
  jobLogMaxTenantBytes: 1024 * 1024 * 1024,
  jobLogRetentionMs: 0,
  jobLogPageMaxBytes: 1024 * 1024,
  jobLogReadsPerSecond: 50,
  jobLogAppendsPerSecond: 200,
  breakerMaxQueues: DEFAULT_BREAKER_MAX_QUEUES,
};

const LEVELS: LogLevel[] = ["debug", "info", "warn", "error", "silent"];

/** Every numeric setting: its environment variable and the whole numbers it accepts. */
const NUMBER_SETTINGS: { key: NumericKey; env: string; min: number; max: number }[] = [
  // 0 lets the operating system pick a free port.
  { key: "port", env: "CONVEYOR_PORT", min: 0, max: 65_535 },
  // These end up in timers, which can't wait longer than MAX_TIMER_MS.
  { key: "leaseMs", env: "CONVEYOR_LEASE_MS", min: 1, max: MAX_TIMER_MS },
  { key: "heartbeatMs", env: "CONVEYOR_HEARTBEAT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "workerTimeoutMs", env: "CONVEYOR_WORKER_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "drainTimeoutMs", env: "CONVEYOR_DRAIN_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  // 0: unlimited.
  { key: "maxWorkers", env: "CONVEYOR_MAX_WORKERS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "maxLabelsPerJob", env: "CONVEYOR_MAX_LABELS_PER_JOB", min: 0, max: 32 },
  // 0 keeps them forever.
  { key: "workerRetentionMs", env: "CONVEYOR_WORKER_RETENTION_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "reaperIntervalMs", env: "CONVEYOR_REAPER_INTERVAL_MS", min: 1, max: MAX_TIMER_MS },
  { key: "schedulerIntervalMs", env: "CONVEYOR_SCHEDULER_INTERVAL_MS", min: 1, max: MAX_TIMER_MS },
  { key: "webhookTimeoutMs", env: "CONVEYOR_WEBHOOK_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "webhookMaxAttempts", env: "CONVEYOR_WEBHOOK_MAX_ATTEMPTS", min: 1, max: Number.MAX_SAFE_INTEGER },
  { key: "webhookRetryBaseMs", env: "CONVEYOR_WEBHOOK_RETRY_BASE_MS", min: 1, max: MAX_TIMER_MS },
  { key: "webhookRetryMaxMs", env: "CONVEYOR_WEBHOOK_RETRY_MAX_MS", min: 1, max: MAX_TIMER_MS },
  // 0 disables retention.
  { key: "retentionMs", env: "CONVEYOR_RETENTION_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "retentionBatchSize", env: "CONVEYOR_RETENTION_BATCH", min: 1, max: 100_000 },
  { key: "retentionIntervalMs", env: "CONVEYOR_RETENTION_INTERVAL_MS", min: 1_000, max: MAX_TIMER_MS },
  // 0 keeps the audit log forever.
  { key: "auditRetentionMs", env: "CONVEYOR_AUDIT_RETENTION_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "eventRetentionMs", env: "CONVEYOR_EVENT_RETENTION_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "eventMaxRows", env: "CONVEYOR_EVENT_MAX_ROWS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "eventPollMs", env: "CONVEYOR_EVENT_POLL_MS", min: 1, max: MAX_TIMER_MS },
  { key: "eventBacklogWarnMs", env: "CONVEYOR_EVENT_BACKLOG_WARN_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "streamMaxConnections", env: "CONVEYOR_STREAM_MAX_CONNECTIONS", min: 1, max: 100_000 },
  { key: "streamMaxPerTenant", env: "CONVEYOR_STREAM_MAX_PER_TENANT", min: 1, max: 100_000 },
  { key: "streamMaxBufferBytes", env: "CONVEYOR_STREAM_MAX_BUFFER_BYTES", min: 1024, max: Number.MAX_SAFE_INTEGER },
  { key: "streamHeartbeatMs", env: "CONVEYOR_STREAM_HEARTBEAT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "metricsMaxQueues", env: "CONVEYOR_METRICS_MAX_QUEUES", min: 1, max: 100_000 },
  { key: "metricsMaxGroups", env: "CONVEYOR_METRICS_MAX_GROUPS", min: 0, max: 1000 },
  // 0: no limit.
  { key: "bulkMaxCallsPerMinute", env: "CONVEYOR_BULK_MAX_CALLS_PER_MINUTE", min: 0, max: 1_000_000 },
  { key: "maxPayloadBytes", env: "CONVEYOR_MAX_PAYLOAD_BYTES", min: 1, max: Number.MAX_SAFE_INTEGER },
  { key: "databasePoolSize", env: "CONVEYOR_DATABASE_POOL_SIZE", min: 1, max: 1000 },
  { key: "databaseConnectTimeoutMs", env: "CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  // 0: no limit.
  { key: "databaseStatementTimeoutMs", env: "CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS", min: 0, max: MAX_TIMER_MS },
  { key: "databaseIdleInTransactionTimeoutMs", env: "CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS", min: 0, max: MAX_TIMER_MS },
  { key: "maxResultBytes", env: "CONVEYOR_MAX_RESULT_BYTES", min: 1, max: Number.MAX_SAFE_INTEGER },
  // Each call is one transaction: 100,000 jobs is already a long one on PostgreSQL.
  { key: "batchMaxJobs", env: "CONVEYOR_BATCH_MAX_JOBS", min: 1, max: 100_000 },
  { key: "batchOperationMaxJobs", env: "CONVEYOR_BATCH_OPERATION_MAX_JOBS", min: 1, max: 100_000 },
  // 0: unlimited (a tenant's own quota, set in its settings, overrides either way).
  { key: "defaultMaxOpenBatches", env: "CONVEYOR_DEFAULT_MAX_OPEN_BATCHES", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "defaultMaxJobsPerBatch", env: "CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH", min: 0, max: Number.MAX_SAFE_INTEGER },
  { key: "httpHeadersTimeoutMs", env: "CONVEYOR_HTTP_HEADERS_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "httpRequestTimeoutMs", env: "CONVEYOR_HTTP_REQUEST_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "httpKeepAliveTimeoutMs", env: "CONVEYOR_HTTP_KEEP_ALIVE_TIMEOUT_MS", min: 1, max: MAX_TIMER_MS },
  { key: "httpMaxConnections", env: "CONVEYOR_HTTP_MAX_CONNECTIONS", min: 1, max: 1_000_000 },
  // Job logs. A line must have room for its overhead (JOB_LOG_LINE_OVERHEAD_BYTES) and some text,
  // and a log line is not a place for megabytes. None can be turned off: logs stay bounded. The
  // others are at least the line cap (validateConfig checks the order), so at least 256 too.
  { key: "jobLogMaxLineBytes", env: "CONVEYOR_JOB_LOG_MAX_LINE_BYTES", min: 256, max: 1024 * 1024 },
  { key: "jobLogMaxAttemptBytes", env: "CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES", min: 1, max: Number.MAX_SAFE_INTEGER },
  { key: "jobLogMaxJobBytes", env: "CONVEYOR_JOB_LOG_MAX_JOB_BYTES", min: 1, max: Number.MAX_SAFE_INTEGER },
  { key: "jobLogMaxTenantBytes", env: "CONVEYOR_JOB_LOG_MAX_TENANT_BYTES", min: 1, max: Number.MAX_SAFE_INTEGER },
  // 0: lines are kept as long as their job.
  { key: "jobLogRetentionMs", env: "CONVEYOR_JOB_LOG_RETENTION_MS", min: 0, max: Number.MAX_SAFE_INTEGER },
  // Bounds on reading and (over HTTP) writing logs; none can be turned off either.
  { key: "jobLogPageMaxBytes", env: "CONVEYOR_JOB_LOG_PAGE_MAX_BYTES", min: 1024, max: Number.MAX_SAFE_INTEGER },
  { key: "jobLogReadsPerSecond", env: "CONVEYOR_JOB_LOG_READS_PER_SECOND", min: 1, max: 1_000_000 },
  { key: "jobLogAppendsPerSecond", env: "CONVEYOR_JOB_LOG_APPENDS_PER_SECOND", min: 1, max: 1_000_000 },
  { key: "breakerMaxQueues", env: "CONVEYOR_BREAKER_MAX_QUEUES", min: BREAKER_MAX_QUEUES_RANGE.min, max: BREAKER_MAX_QUEUES_RANGE.max },
];

/** The boolean settings and their environment variables. */
const BOOLEAN_SETTINGS: { key: BooleanKey; env: string }[] = [
  { key: "autoMigrate", env: "CONVEYOR_AUTO_MIGRATE" },
  { key: "databaseListen", env: "CONVEYOR_DATABASE_LISTEN" },
  { key: "insecureDisableAuth", env: "CONVEYOR_INSECURE_DISABLE_AUTH" },
  { key: "webhookAllowPrivate", env: "CONVEYOR_WEBHOOK_ALLOW_PRIVATE" },
  { key: "webhookRequireHttps", env: "CONVEYOR_WEBHOOK_REQUIRE_HTTPS" },
];

type BooleanKey = { [K in keyof ConveyorConfig]-?: ConveyorConfig[K] extends boolean ? K : never }[keyof ConveyorConfig];

/** Whether `host` (an address or name to listen on) is loopback only: localhost, 127.0.0.0/8 or ::1. */
export function isLoopbackHost(host: string): boolean {
  const h = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  return h === "localhost" || h === "::1" || /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(h);
}

/** A host name as the allowlist compares it: lowercase, no brackets, no trailing dot. */
export function normalizeHostName(host: string): string {
  return host.trim().toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
}

type NumericKey = { [K in keyof ConveyorConfig]-?: ConveyorConfig[K] extends number ? K : never }[keyof ConveyorConfig];

/** What a setting accepts, for error messages. */
function accepted(min: number, max: number): string {
  if (max !== Number.MAX_SAFE_INTEGER) return `an integer from ${min} to ${max}`;
  if (min > 1) return `an integer of at least ${min}`;
  return min === 0 ? "a non-negative integer" : "a positive integer";
}

function numEnv(env: NodeJS.ProcessEnv, setting: { env: string; min: number; max: number }): number | undefined {
  const raw = env[setting.env];
  if (raw === undefined || raw === "") return undefined;
  // Digits only: "1.5", "1e3", "-1", "0x10" and " " are all refused, not read as numbers.
  const n = /^\d+$/.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!(n >= setting.min && n <= setting.max)) {
    throw new Error(`${setting.env} must be ${accepted(setting.min, setting.max)}, got ${raw}`);
  }
  return n;
}

/**
 * Check every numeric setting of a complete configuration (however it was given: environment,
 * overrides or code). Every one is a whole number in its range: the values end up in timers and
 * in database columns that hold whole numbers only. Throws an Error naming the setting.
 */
export function validateConfig(config: ConveyorConfig): void {
  for (const { key, min, max } of NUMBER_SETTINGS) {
    const value = config[key];
    if (!(Number.isInteger(value) && value >= min && value <= max)) {
      throw new Error(`${key} must be ${accepted(min, max)}, got ${String(value)}`);
    }
  }
  checkSchemaName(config.databaseSchema);
  if (config.databaseUrl !== null) checkDatabaseUrl(config.databaseUrl);
  for (const { key } of BOOLEAN_SETTINGS) {
    if (typeof config[key] !== "boolean") throw new Error(`${key} must be true or false, got ${String(config[key])}`);
  }
  if (config.insecureDisableAuth && !isLoopbackHost(config.host)) {
    throw new Error(
      `CONVEYOR_INSECURE_DISABLE_AUTH is only allowed when listening on a loopback address (localhost, 127.0.0.1, ::1), not ${config.host}; ` +
        "create an API token with `conveyor token-create` instead",
    );
  }
  if (config.httpHeadersTimeoutMs > config.httpRequestTimeoutMs) {
    throw new Error(`httpHeadersTimeoutMs (${config.httpHeadersTimeoutMs}) must not be longer than httpRequestTimeoutMs (${config.httpRequestTimeoutMs})`);
  }
  // Each job log cap holds the one before it: a line that fits its own cap can fit an empty
  // attempt, an attempt an empty job, a job an empty tenant.
  const logCaps = ["jobLogMaxLineBytes", "jobLogMaxAttemptBytes", "jobLogMaxJobBytes", "jobLogMaxTenantBytes"] as const;
  for (let i = 1; i < logCaps.length; i++) {
    const [smaller, larger] = [logCaps[i - 1]!, logCaps[i]!];
    if (config[smaller] > config[larger]) throw new Error(`${smaller} (${config[smaller]}) must not be larger than ${larger} (${config[larger]})`);
  }
  if (!Array.isArray(config.allowedHosts) || config.allowedHosts.some((h) => typeof h !== "string" || h.trim() === "")) {
    throw new Error("allowedHosts must be a list of host names");
  }
  if (config.cursorSecret !== null && (typeof config.cursorSecret !== "string" || config.cursorSecret.length < 32)) {
    throw new Error("CONVEYOR_CURSOR_SECRET must be at least 32 characters");
  }
}

/**
 * Only a PostgreSQL URL selects PostgreSQL. Anything else set here is refused rather than
 * ignored: a typo ("postgress://") must not leave a deployment on SQLite without anyone noticing.
 */
export function checkDatabaseUrl(url: string): void {
  if (!/^postgres(ql)?:\/\//i.test(url)) {
    throw new Error(`CONVEYOR_DATABASE_URL must be a postgres:// or postgresql:// URL, got ${JSON.stringify(redactUrl(url))}; unset it to use SQLite`);
  }
}

/** A URL with its password (if any) replaced by "***", for logs and messages. */
export function redactUrl(url: string): string {
  try {
    const u = new URL(url);
    if (u.password) u.password = "***";
    return u.toString();
  } catch {
    return url.replace(/\/\/([^:/@]*):[^@/]*@/, "//$1:***@");
  }
}

function booleanEnv(name: string, raw: string): boolean {
  const v = raw.trim().toLowerCase();
  if (v === "true" || v === "1") return true;
  if (v === "false" || v === "0") return false;
  throw new Error(`${name} must be true or false, got ${raw}`);
}

/** CONVEYOR_ALLOWED_HOSTS: comma-separated host names (no ports), or "*". */
function hostsEnv(raw: string): string[] {
  const hosts = raw.split(",").map((h) => h.trim()).filter((h) => h !== "");
  if (hosts.length === 0) throw new Error(`CONVEYOR_ALLOWED_HOSTS must list host names, got ${JSON.stringify(raw)}`);
  return hosts;
}

function schemaEnv(raw: string): string {
  try {
    return checkSchemaName(raw);
  } catch (err) {
    throw new Error(`CONVEYOR_DATABASE_SCHEMA: ${(err as Error).message}`);
  }
}

/**
 * The deployment's defaults of the tenant quotas that have one (maxOpenBatches, maxJobsPerBatch,
 * maxWorkers, maxLabelsPerJob), from this configuration: 0 is none (unlimited), except for
 * maxLabelsPerJob, which is capped by MAX_LABELS anyway.
 */
export function quotaDefaults(
  config: Pick<ConveyorConfig, "defaultMaxOpenBatches" | "defaultMaxJobsPerBatch"> &
    Partial<Pick<ConveyorConfig, "maxWorkers" | "maxLabelsPerJob">>,
): QuotaDefaults {
  const out: QuotaDefaults = {
    maxOpenBatches: config.defaultMaxOpenBatches > 0 ? config.defaultMaxOpenBatches : null,
    maxJobsPerBatch: config.defaultMaxJobsPerBatch > 0 ? config.defaultMaxJobsPerBatch : null,
  };
  if (config.maxWorkers !== undefined) out.maxWorkers = config.maxWorkers === 0 ? null : config.maxWorkers;
  if (config.maxLabelsPerJob !== undefined) out.maxLabelsPerJob = config.maxLabelsPerJob;
  return out;
}

export function loadConfig(
  env: NodeJS.ProcessEnv = process.env,
  overrides: Partial<ConveyorConfig> = {},
): ConveyorConfig {
  const level = (env.CONVEYOR_LOG_LEVEL || DEFAULT_CONFIG.logLevel) as LogLevel;
  if (!LEVELS.includes(level)) throw new Error(`invalid CONVEYOR_LOG_LEVEL: ${level}`);
  const fromEnv: Partial<ConveyorConfig> = {};
  for (const setting of NUMBER_SETTINGS) {
    const value = numEnv(env, setting);
    if (value !== undefined) fromEnv[setting.key] = value;
  }
  for (const { key, env: name } of BOOLEAN_SETTINGS) {
    const raw = env[name];
    if (raw) fromEnv[key] = booleanEnv(name, raw);
  }
  const config: ConveyorConfig = {
    ...DEFAULT_CONFIG,
    // || not ??: an empty value means "unset". "" would open a temporary database or
    // listen on every interface.
    dbPath: env.CONVEYOR_DB || DEFAULT_CONFIG.dbPath,
    host: env.CONVEYOR_HOST || DEFAULT_CONFIG.host,
    logLevel: level,
    ...(env.CONVEYOR_DATABASE_SCHEMA ? { databaseSchema: schemaEnv(env.CONVEYOR_DATABASE_SCHEMA) } : {}),
    ...(env.CONVEYOR_DATABASE_URL ? { databaseUrl: env.CONVEYOR_DATABASE_URL } : {}),
    ...(env.CONVEYOR_ALLOWED_HOSTS ? { allowedHosts: hostsEnv(env.CONVEYOR_ALLOWED_HOSTS) } : {}),
    ...(env.CONVEYOR_CURSOR_SECRET ? { cursorSecret: env.CONVEYOR_CURSOR_SECRET } : {}),
    ...fromEnv,
    ...overrides,
  };
  validateConfig(config);
  if (config.heartbeatMs >= config.leaseMs) {
    throw new Error("heartbeatMs must be smaller than leaseMs");
  }
  // A worker heartbeating on time must never look stale between two heartbeats.
  if (config.heartbeatMs >= config.workerTimeoutMs) {
    throw new Error("heartbeatMs must be smaller than workerTimeoutMs");
  }
  return config;
}
