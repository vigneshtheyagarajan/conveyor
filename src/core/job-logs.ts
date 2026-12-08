// Per-job logs: what a handler writes while its job runs, stored against the job and the attempt
// that wrote it (docs/job-logs.md). This module has the types, the caps and the checks every
// backend shares; the stores decide, inside their own statements, whether a line fits its caps.
import { ValidationError } from "./errors.js";
import { JOB_LOG_CAP_NAMES, type TenantJobLogCaps } from "./tenant.js";

export type JobLogLevel = "debug" | "info" | "warn" | "error";

/** Every level, lowest first: a `minLevel` filter keeps its own level and those after it. */
export const JOB_LOG_LEVELS: readonly JobLogLevel[] = ["debug", "info", "warn", "error"];

/** A field's value: a scalar. Nested objects and arrays are refused (the message is for prose). */
export type JobLogFieldValue = string | number | boolean | null;
export type JobLogFields = Record<string, JobLogFieldValue>;

/** The most fields a line may have. */
export const JOB_LOG_MAX_FIELDS = 16;
/** A field name: a letter or `_`, then letters, digits, `_`, `.` or `-`; 64 characters at most. */
const FIELD_NAME = /^[A-Za-z_][A-Za-z0-9_.-]{0,63}$/;

/** The most lines one append may carry. */
export const JOB_LOG_MAX_BATCH = 1000;

/**
 * The most lines one append may report as dropped before it (droppedBefore): 2^32. A writer with
 * more to report sends the rest with its next write. Small enough that the 64-bit counters it adds
 * to (the attempt's `dropped`, the tenant's lifetime total) can't be overflowed by appends: that
 * would take 2^31 of them, which the append rate (per tenant) puts out of reach.
 */
export const JOB_LOG_MAX_DROPPED_BEFORE = 2 ** 32;

/**
 * What a line costs besides its text: the row's keys, level, time and counters. Counted in every
 * line's size, so that a flood of empty lines fills the caps too.
 */
export const JOB_LOG_LINE_OVERHEAD_BYTES = 64;

/** A line as a handler writes it. */
export interface JobLogInput {
  level: JobLogLevel;
  message: string;
  fields?: JobLogFields;
  /** When it was written (ms since the epoch). */
  at: number;
}

/** A stored line. */
export interface JobLogLine {
  jobId: string;
  /** Its place in the job's log: 1, 2, 3... across every attempt, in the order lines were stored. */
  seq: number;
  /** The log attempt that wrote it (see JobLogAttempt.attempt). */
  attempt: number;
  level: JobLogLevel;
  message: string;
  fields: JobLogFields | null;
  at: number;
  /** Its size as counted against the caps (jobLogSize). */
  bytes: number;
}

/**
 * One attempt of a job that wrote to its log (an attempt is one lease: from a claim to its end),
 * with what it stored and what it dropped.
 */
export interface JobLogAttempt {
  jobId: string;
  /**
   * The log's number for the attempt: the job's attempt count (job.attempts) while that only goes
   * up, and one past the highest so far after a retry restarted the job's count. So a retried
   * job's lines never mix with the earlier ones; `jobAttempt` is the job's own count.
   */
  attempt: number;
  /** job.attempts when the attempt first wrote (what the `claimed` history entry says). */
  jobAttempt: number;
  /** When the attempt's lease was taken (job.startedAt then). */
  startedAt: number | null;
  /** Lines stored. */
  lines: number;
  /** Their total size. */
  bytes: number;
  /** Lines the handler wrote that weren't stored (past a cap, or dropped by its writer). */
  dropped: number;
  /** Lines stored, per level (kept as counters: reading them reads no line). */
  levels: Record<JobLogLevel, number>;
  /**
   * When retention removed this attempt's lines (null: they are kept). The counters above still
   * say what the attempt wrote; its bytes no longer count against the job and tenant caps.
   */
  prunedAt: number | null;
}

/** What retention removed of a job's log (or of one attempt's): see prunedOf. */
export interface JobLogPruned {
  /** When, the latest time if several attempts were pruned at different times. */
  at: number;
  /** The lines removed. */
  lines: number;
  /** Bytes removed. */
  bytes: number;
  /** The attempts whose lines were removed. */
  attempts: number[];
}

/** What retention removed of these attempts' lines, or null if none were pruned. */
export function prunedOf(attempts: JobLogAttempt[]): JobLogPruned | null {
  const pruned = attempts.filter((a) => a.prunedAt !== null);
  if (pruned.length === 0) return null;
  return {
    at: Math.max(...pruned.map((a) => a.prunedAt!)),
    lines: pruned.reduce((n, a) => n + a.lines, 0),
    bytes: pruned.reduce((n, a) => n + a.bytes, 0),
    attempts: pruned.map((a) => a.attempt),
  };
}

/** What one pruning batch of a tenant's job logs did (TenantStore.pruneJobLogs). */
export interface JobLogPruneResult {
  /** Jobs whose attempts this batch pruned (not those another batch got to first). */
  jobs: number;
  attempts: number;
  lines: number;
  /** Bytes given back to the tenant. */
  bytes: number;
  /** The batch stopped at a limit: there may be more to prune now. */
  more: boolean;
}

/** How much one pruning batch may take: finished jobs looked at, and lines removed (at least one job's). */
export interface JobLogPruneLimits {
  jobs: number;
  lines: number;
}

/** A job's log at a glance, from its counters and two index lookups (never reading every line). */
export interface JobLogSummary {
  jobId: string;
  /** The attempts that wrote, in order, with their counts (`bytes` is what each used of its cap). */
  attempts: JobLogAttempt[];
  /** When the first and the last stored line (by seq) were written; null without lines. */
  firstAt: number | null;
  lastAt: number | null;
  /** The bytes of the job's tenant's lines (what the tenant cap counts). */
  tenantBytes: number;
}

/** The size caps (bytes, as jobLogSize counts them). */
export interface JobLogCaps {
  /** The largest line. */
  maxLineBytes: number;
  /** All the lines of one attempt. */
  maxAttemptBytes: number;
  /** All the lines of one job, every attempt included. */
  maxJobBytes: number;
  /** All the lines of one tenant's jobs. */
  maxTenantBytes: number;
}

/** What one append did. */
export interface JobLogAppendResult {
  /** The log attempt the lines were written to. */
  attempt: number;
  stored: number;
  /** Lines refused by a cap (counted on the attempt: JobLogAttempt.dropped). */
  dropped: number;
}

/** A page of a job's lines, by seq. */
export interface JobLogQuery {
  /** Lines after this seq (default 0: from the start). */
  after?: number;
  /** Default 100, at most MAX_PAGE. */
  limit?: number;
  /** Only this log attempt's lines. */
  attempt?: number;
  /** Only lines at this level or above. */
  minLevel?: JobLogLevel;
  /**
   * The most bytes (as lines are counted) the page may hold; it always has at least one line.
   * Default DEFAULT_JOB_LOG_PAGE_BYTES (Conveyor passes the jobLogPageMaxBytes setting).
   */
  maxBytes?: number;
}

export interface JobLogPage {
  items: JobLogLine[];
  /** Pass as `after` for the next page; null on the last one. */
  nextCursor: number | null;
}

export const DEFAULT_JOB_LOG_PAGE = 100;

/** A page's byte budget when none is given: 1 MiB, as the jobLogPageMaxBytes setting's default. */
export const DEFAULT_JOB_LOG_PAGE_BYTES = 1024 * 1024;

/** The read filters as text (a query string's or command line's), before parsing. Absent: null or undefined. */
export interface JobLogFilterText {
  attempt?: string | null;
  minLevel?: string | null;
  limit?: string | null;
}

/** A positive whole number written plainly: digits, no sign, no leading zero, no space, at most 15 digits. */
const POSITIVE = /^[1-9][0-9]{0,14}$/;

/**
 * The read filters from text, the one parser the HTTP route and the CLI share, so both accept
 * and refuse the same: `attempt` and `limit` are plain positive whole numbers ("2", not "02",
 * " 2", "2.0", "1e2" or "0x2"), `minLevel` one of the levels exactly. Throws a ValidationError
 * naming the filter. A limit past the page's maximum is not an error (the store takes its maximum).
 */
export function parseJobLogFilters(text: JobLogFilterText): { attempt?: number; minLevel?: JobLogLevel; limit?: number } {
  const out: { attempt?: number; minLevel?: JobLogLevel; limit?: number } = {};
  for (const key of ["attempt", "limit"] as const) {
    const raw = text[key];
    if (raw === null || raw === undefined) continue;
    if (!POSITIVE.test(raw)) throw new ValidationError(`${key} must be a positive integer, got ${JSON.stringify(raw)}`);
    out[key] = Number(raw);
  }
  const level = text.minLevel;
  if (level !== null && level !== undefined) {
    if (!isJobLogLevel(level)) throw new ValidationError(`minLevel must be one of ${JOB_LOG_LEVELS.join(", ")}, got ${JSON.stringify(level)}`);
    out.minLevel = level;
  }
  return out;
}

/**
 * A line as an HTTP worker sends it (POST /v1/jobs/:id/logs): `level`, `message`, `fields` (optional)
 * and `at` (optional: an ISO-8601 time; `now` if absent), turned into a JobLogInput and checked
 * with checkJobLogLine, the check every append makes. Throws a ValidationError naming the line.
 */
export function parseJobLogLineJson(raw: unknown, index: number, now: number): JobLogInput {
  const where = `lines[${index}]`;
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) throw new ValidationError(`${where} must be an object`);
  const o = raw as Record<string, unknown>;
  let at = now;
  if (o.at !== undefined) {
    if (typeof o.at !== "string") throw new ValidationError(`${where}.at must be an ISO-8601 time`);
    at = Date.parse(o.at);
    if (Number.isNaN(at)) throw new ValidationError(`${where}.at must be an ISO-8601 time`);
  }
  const line = { level: o.level, message: o.message, at, ...(o.fields === undefined ? {} : { fields: o.fields }) } as JobLogInput;
  try {
    checkJobLogLine(line);
  } catch (err) {
    throw new ValidationError(`${where}: ${(err as Error).message}`);
  }
  return line;
}

/**
 * A line's size: its message and its fields (as JSON), in UTF-8 bytes, plus the per-line overhead.
 * The stores compute the same in SQL, from the text they store.
 */
export function jobLogSize(line: { message: string; fields?: JobLogFields | null }): number {
  const fields = line.fields && Object.keys(line.fields).length > 0 ? JSON.stringify(line.fields) : "";
  return JOB_LOG_LINE_OVERHEAD_BYTES + Buffer.byteLength(line.message) + Buffer.byteLength(fields);
}

export function isJobLogFieldName(name: string): boolean {
  return FIELD_NAME.test(name);
}

export function isJobLogLevel(value: unknown): value is JobLogLevel {
  return typeof value === "string" && (JOB_LOG_LEVELS as readonly string[]).includes(value);
}

/** The levels at `min` or above. */
export function levelsFrom(min: JobLogLevel): JobLogLevel[] {
  return JOB_LOG_LEVELS.slice(JOB_LOG_LEVELS.indexOf(min));
}

/**
 * Throws a ValidationError unless `line` is well formed: a known level, a string message, at most
 * JOB_LOG_MAX_FIELDS scalar fields with valid names, and a time. Size is not checked here: a line
 * over a cap is not an error, it is dropped and counted by the store.
 */
export function checkJobLogLine(line: JobLogInput): void {
  if (typeof line !== "object" || line === null) throw new ValidationError("a log line must be an object");
  if (!isJobLogLevel(line.level)) throw new ValidationError(`log level must be one of ${JOB_LOG_LEVELS.join(", ")}, got ${JSON.stringify(line.level)}`);
  if (typeof line.message !== "string") throw new ValidationError("a log line's message must be a string");
  if (!Number.isSafeInteger(line.at) || line.at < 0) throw new ValidationError(`a log line's time must be a non-negative integer (ms), got ${String(line.at)}`);
  if (line.fields === undefined || line.fields === null) return;
  if (typeof line.fields !== "object" || Array.isArray(line.fields)) throw new ValidationError("a log line's fields must be an object");
  const names = Object.keys(line.fields);
  if (names.length > JOB_LOG_MAX_FIELDS) throw new ValidationError(`a log line has at most ${JOB_LOG_MAX_FIELDS} fields, got ${names.length}`);
  for (const name of names) {
    if (!FIELD_NAME.test(name)) throw new ValidationError(`invalid log field name ${JSON.stringify(name)}`);
    const v = line.fields[name];
    const scalar = v === null || typeof v === "string" || typeof v === "boolean" || (typeof v === "number" && Number.isFinite(v));
    if (!scalar) throw new ValidationError(`log field ${name} must be a string, a finite number, a boolean or null`);
  }
}

/** Throws a ValidationError unless every cap is a positive whole number. */
export function checkJobLogCaps(caps: JobLogCaps): void {
  for (const key of ["maxLineBytes", "maxAttemptBytes", "maxJobBytes", "maxTenantBytes"] as const) {
    const v = caps?.[key];
    if (!Number.isSafeInteger(v) || v < 1) throw new ValidationError(`${key} must be a positive integer, got ${String(v)}`);
  }
}

/**
 * A tenant's own caps, checked: each null (the server's setting) or a whole number, the line cap
 * from 256 to 1 MiB (as CONVEYOR_JOB_LOG_MAX_LINE_BYTES), the others from 1; and among those set,
 * each at least the one before it (line, attempt, job, tenant), as the settings are. Throws a
 * ValidationError naming the cap.
 */
export function checkTenantJobLogCaps(caps: TenantJobLogCaps): void {
  for (const name of JOB_LOG_CAP_NAMES) {
    const v = caps[name];
    if (v === null) continue;
    const [min, max] = name === "lineBytes" ? [256, 1024 * 1024] : [1, Number.MAX_SAFE_INTEGER];
    if (!(typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max)) {
      throw new ValidationError(`jobLogCaps.${name} must be ${name === "lineBytes" ? "a whole number from 256 to 1048576" : "a whole number from 1"}, or null (the server's setting)`);
    }
  }
  const set = JOB_LOG_CAP_NAMES.filter((n) => caps[n] !== null);
  for (let i = 1; i < set.length; i++) {
    const [smaller, larger] = [set[i - 1]!, set[i]!];
    if (caps[smaller]! > caps[larger]!) throw new ValidationError(`jobLogCaps.${smaller} (${caps[smaller]}) must not be larger than jobLogCaps.${larger} (${caps[larger]})`);
  }
}

/** The caps a tenant's lines are held to: its own where set, the server's otherwise. */
export function effectiveJobLogCaps(server: JobLogCaps, own: TenantJobLogCaps): JobLogCaps {
  return {
    maxLineBytes: own.lineBytes ?? server.maxLineBytes,
    maxAttemptBytes: own.attemptBytes ?? server.maxAttemptBytes,
    maxJobBytes: own.jobBytes ?? server.maxJobBytes,
    maxTenantBytes: own.tenantBytes ?? server.maxTenantBytes,
  };
}

/** A tenant's job log counters, for /metrics (TenantStore.jobLogUsage): one row, no line read. */
export interface JobLogUsage {
  /** Lines kept (stored and not pruned), and their bytes (what the tenant cap counts). */
  lines: number;
  bytes: number;
  /** Over the tenant's whole life (never down, not even when jobs are deleted). */
  droppedTotal: number;
  prunedTotal: number;
  /** Jobs that had a line refused for a cap, once per job. */
  cappedJobs: number;
}

/** The caps as configured (ConveyorConfig's jobLogMax* settings). */
export function jobLogCaps(config: { jobLogMaxLineBytes: number; jobLogMaxAttemptBytes: number; jobLogMaxJobBytes: number; jobLogMaxTenantBytes: number }): JobLogCaps {
  return {
    maxLineBytes: config.jobLogMaxLineBytes,
    maxAttemptBytes: config.jobLogMaxAttemptBytes,
    maxJobBytes: config.jobLogMaxJobBytes,
    maxTenantBytes: config.jobLogMaxTenantBytes,
  };
}
