// What a handler's ctx.log writes to (docs/job-logs.md, "Writing from a handler"): one writer per
// run of a job. ctx.log only puts the line in memory and returns; lines go to the store in the
// background, a batch at a time, and whatever is left is written when the run ends, before its
// result is recorded. The handler never waits for the store, and ctx.log never throws.
//
// Bounded, whatever the handler does:
// - memory: at most maxLines lines and maxBytes bytes held (waiting or being written); a line
//   past that is dropped and counted;
// - writes: one at a time per run, of whatever is waiting (at most JOB_LOG_MAX_BATCH lines); and
//   once the store refuses a line for lack of room (the attempt, job or tenant cap), the writer
//   stops writing lines for the rest of the run and only counts them, so a handler that logs
//   without end costs the database nothing more once its room is used up;
// - the end of the run: the last write waits at most closeTimeoutMs.
//
// Every line the handler wrote and that wasn't stored (dropped here, refused by the store's caps,
// or in a write that failed) is counted in the attempt's `dropped`: the writer passes its own
// count with its next write (appendJobLogs' droppedBefore). Lines are never written twice: a
// failed write is not retried (it may have committed), its lines are counted as dropped.
import { LeaseLostError, NotFoundError } from "../core/errors.js";
import { isJobLogFieldName, JOB_LOG_LINE_OVERHEAD_BYTES, JOB_LOG_MAX_BATCH, JOB_LOG_MAX_DROPPED_BEFORE, JOB_LOG_MAX_FIELDS, type JobLogAppendResult, type JobLogCaps, type JobLogFields, type JobLogFieldValue, type JobLogInput, type JobLogLevel } from "../core/job-logs.js";
import { truncateUtf8, withoutNul } from "../util/text.js";

/** The handler's log: `ctx.log(message, fields?)` (info), or `ctx.log.warn(message, fields?)` etc. */
export interface JobLog {
  (message: string, fields?: JobLogFields): void;
  debug(message: string, fields?: JobLogFields): void;
  info(message: string, fields?: JobLogFields): void;
  warn(message: string, fields?: JobLogFields): void;
  error(message: string, fields?: JobLogFields): void;
}

export interface JobLogWriterOptions {
  /** Start a write as soon as this many lines are waiting. */
  batchLines: number;
  /** ...or once the oldest waiting line has waited this long (ms). */
  flushMs: number;
  /** The most lines held in memory, waiting or being written. */
  maxLines: number;
  /** The most bytes (as the caps count them) held in memory. */
  maxBytes: number;
  /** How long close() waits for the last writes (ms); what isn't written by then is lost. */
  closeTimeoutMs: number;
  /**
   * The most bytes one write carries (at least one line, whatever its size); the rest waits for
   * the next. By default maxBytes, so a write takes everything waiting; an HTTP worker's source
   * lowers it to fit a request body.
   */
  batchBytes: number;
}

/**
 * 100 lines or 250 ms, whichever comes first: a handler logging a few lines a second gets them
 * stored within a quarter of a second, and one logging in a loop makes one write per 100 lines
 * (three statements on PostgreSQL), not one per line. 1000 lines (one store batch) and 2 MiB in
 * memory per run. 5 s for the last write: well within a lease (30 s by default; heartbeats go on
 * meanwhile), so a slow store holds up recording the result by that much at most.
 */
export const DEFAULT_JOB_LOG_WRITER: JobLogWriterOptions = {
  batchLines: 100,
  flushMs: 250,
  maxLines: JOB_LOG_MAX_BATCH,
  maxBytes: 2 * 1024 * 1024,
  closeTimeoutMs: 5000,
  batchBytes: 2 * 1024 * 1024,
};

/** Throws unless every option is a positive whole number, and maxLines at most one store batch. */
export function checkJobLogWriterOptions(opts: JobLogWriterOptions): void {
  for (const key of ["batchLines", "flushMs", "maxLines", "maxBytes", "closeTimeoutMs", "batchBytes"] as const) {
    if (!Number.isSafeInteger(opts[key]) || opts[key] < 1) throw new Error(`jobLogs.${key} must be a positive integer, got ${String(opts[key])}`);
  }
  if (opts.maxLines > JOB_LOG_MAX_BATCH) throw new Error(`jobLogs.maxLines must be at most ${JOB_LOG_MAX_BATCH}, got ${opts.maxLines}`);
  if (opts.batchLines > opts.maxLines) throw new Error(`jobLogs.batchLines (${opts.batchLines}) must not be more than jobLogs.maxLines (${opts.maxLines})`);
}

/** Stores a batch; throws LeaseLostError (or NotFoundError: the job is gone) when the run's lease is no longer held. */
export type AppendLines = (lines: JobLogInput[], droppedBefore: number) => Promise<JobLogAppendResult>;

const TRUNCATED = " [truncated]";

/** A line ready for the store, with its size as the caps count it. */
export interface HeldLine {
  line: JobLogInput;
  bytes: number;
}

export class JobLogWriter {
  /**
   * open: lines are kept and written. full: the store refused a line for lack of room; lines are
   * only counted now. closing: the run ended and the last write is under way; new lines are
   * ignored. closed: nothing more happens (the run ended, or its lease was lost).
   */
  private state: "open" | "full" | "closing" | "closed" = "open";
  private waiting: HeldLine[] = [];
  private waitingBytes = 0;
  private inFlight = { lines: 0, bytes: 0 };
  /** Lines not stored and not yet reported to the store (droppedBefore of the next write). */
  private lost = 0;
  private writing?: Promise<void>;
  /** Writes that failed (not for a lost lease). */
  private failures = 0;
  private timer?: NodeJS.Timeout;
  private closed?: Promise<void>;
  readonly log: JobLog;

  constructor(
    private readonly append: AppendLines,
    private readonly caps: JobLogCaps,
    private readonly now: () => number,
    private readonly opts: JobLogWriterOptions = DEFAULT_JOB_LOG_WRITER,
    /** A write failed (not for a lost lease): `lines` of it were lost. Never throws. */
    private readonly onError: (err: unknown, lines: number) => void = () => {},
  ) {
    const at = (level: JobLogLevel) => (message: string, fields?: JobLogFields) => this.write(level, message, fields);
    this.log = Object.assign(at("info"), { debug: at("debug"), info: at("info"), warn: at("warn"), error: at("error") });
  }

  /** Lines held in memory right now (waiting or being written). */
  get held(): { lines: number; bytes: number } {
    return { lines: this.waiting.length + this.inFlight.lines, bytes: this.waitingBytes + this.inFlight.bytes };
  }

  /** Never throws, whatever it is given. */
  private write(level: JobLogLevel, message: unknown, fields: unknown): void {
    try {
      if (this.state === "closing" || this.state === "closed") return;
      if (this.state === "full") {
        this.lost++;
        return;
      }
      const held = lineOf(level, message, fields, this.now(), this.caps.maxLineBytes);
      const { lines, bytes } = this.held;
      if (!held || lines >= this.opts.maxLines || bytes + held.bytes > this.opts.maxBytes) {
        this.lost++;
        return;
      }
      this.waiting.push(held);
      this.waitingBytes += held.bytes;
      if (this.waiting.length >= this.opts.batchLines) this.kick();
      else this.timer ??= setTimeout(() => this.kick(), this.opts.flushMs).unref();
    } catch {
      // A line that can't even be looked at (a throwing getter in its fields, say) is dropped.
      this.lost++;
    }
  }

  /** Start a write of what is waiting, unless one is under way (it starts the next itself). */
  private kick(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    if (this.writing || this.state !== "open") return;
    this.writing = this.drain().finally(() => (this.writing = undefined));
  }

  /** Write batches while a full one is waiting; leave a smaller rest to the timer. */
  private async drain(): Promise<void> {
    do await this.send();
    while (this.state === "open" && (this.waiting.length >= this.opts.batchLines || this.waitingBytes >= this.opts.batchBytes));
    if (this.state === "open" && this.waiting.length > 0) this.timer ??= setTimeout(() => this.kick(), this.opts.flushMs).unref();
  }

  /** One write: what is waiting (at most a store batch and batchBytes), with the lines lost since the last one. */
  private async send(): Promise<void> {
    // At most a store batch of lines and batchBytes of them, and at least one line.
    let take = 0;
    let takeBytes = 0;
    while (take < this.waiting.length && take < JOB_LOG_MAX_BATCH && (take === 0 || takeBytes + this.waiting[take]!.bytes <= this.opts.batchBytes)) {
      takeBytes += this.waiting[take]!.bytes;
      take++;
    }
    const batch = this.waiting.splice(0, take);
    this.waitingBytes -= takeBytes;
    // The count goes with this write, as much of it as one append may report (the rest with the next).
    const lost = Math.min(this.lost, JOB_LOG_MAX_DROPPED_BEFORE);
    if (batch.length === 0 && lost === 0) return;
    this.lost -= lost;
    this.inFlight = { lines: batch.length, bytes: batch.reduce((n, h) => n + h.bytes, 0) };
    try {
      const res = await this.append(
        batch.map((h) => h.line),
        lost,
      );
      if (res.dropped > 0 && this.state === "open") {
        // No room left (the line cap can't be why: lines are cut to fit it). Stop writing: what
        // is waiting, and every later line, is only counted, and reported by the last write.
        this.state = "full";
        this.lost += this.waiting.length;
        this.waiting = [];
        this.waitingBytes = 0;
      }
    } catch (err) {
      if (err instanceof LeaseLostError || err instanceof NotFoundError) {
        this.abandon();
        return;
      }
      this.lost += batch.length + lost;
      this.failures++;
      try {
        this.onError(err, batch.length);
      } catch {
        // The writer never throws.
      }
    } finally {
      this.inFlight = { lines: 0, bytes: 0 };
    }
  }

  /**
   * The run is over (its handler returned, failed or stopped, its lease still held): write what
   * is left, and what was lost, in one last write, waiting at most closeTimeoutMs. Lines written
   * after this are ignored. Every call returns the same promise; it never rejects.
   */
  close(): Promise<void> {
    this.closed ??= this.finish();
    return this.closed;
  }

  private async finish(): Promise<void> {
    if (this.state === "closed") return;
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    this.state = "closing";
    const last = (async () => {
      await this.writing;
      // Everything left, in as many writes as batchBytes (and the dropped count's limit per
      // append) make it: one, almost always. A failed write ends it (its lines are lost, not
      // retried).
      while (this.state === "closing") {
        const failures = this.failures;
        await this.send();
        if ((this.waiting.length === 0 && this.lost === 0) || this.failures !== failures) break;
      }
    })();
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<void>((resolve) => (timer = setTimeout(resolve, this.opts.closeTimeoutMs)));
    await Promise.race([last, timeout]);
    clearTimeout(timer);
    this.drop();
  }

  /** The lease is lost: nothing more is written (the store would refuse it anyway), and nothing is kept. */
  abandon(): void {
    this.drop();
  }

  private drop(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    this.state = "closed";
    this.waiting = [];
    this.waitingBytes = 0;
    this.lost = 0;
  }
}

/**
 * A line as the store takes it, with its size, or undefined if it can't be stored. Whatever the
 * handler passed: a message that isn't a string is turned into one, and one too long for the line
 * cap is cut (at a character boundary, marked " [truncated]"). Fields: at most JOB_LOG_MAX_FIELDS
 * with valid names, in order; values that aren't scalars become their JSON text (or String()),
 * non-finite numbers their String(); undefined values are left out. A line whose fields alone
 * don't fit the line cap is dropped.
 */
export function lineOf(level: JobLogLevel, message: unknown, fields: unknown, at: number, maxLineBytes: number): HeldLine | undefined {
  const f = fieldsOf(fields);
  const fieldBytes = f ? Buffer.byteLength(JSON.stringify(f)) : 0;
  const room = maxLineBytes - JOB_LOG_LINE_OVERHEAD_BYTES - fieldBytes;
  let text = withoutNul(textOf(message));
  if (Buffer.byteLength(text) > room) {
    if (room < Buffer.byteLength(TRUNCATED)) return undefined;
    text = truncateUtf8(text, room, TRUNCATED);
  }
  const line: JobLogInput = f ? { level, message: text, fields: f, at } : { level, message: text, at };
  return { line, bytes: JOB_LOG_LINE_OVERHEAD_BYTES + Buffer.byteLength(text) + fieldBytes };
}

function textOf(value: unknown): string {
  if (typeof value === "string") return value;
  try {
    return String(value);
  } catch {
    return "[unprintable]";
  }
}

function fieldsOf(fields: unknown): JobLogFields | undefined {
  if (fields === null || typeof fields !== "object" || Array.isArray(fields)) return undefined;
  // No prototype: a field named "__proto__" is a field like any other (as the store takes it), not
  // a change of the object's prototype.
  const out: JobLogFields = Object.create(null);
  let n = 0;
  for (const [name, value] of Object.entries(fields)) {
    if (n >= JOB_LOG_MAX_FIELDS) break;
    if (value === undefined || !isJobLogFieldName(name)) continue;
    out[name] = scalarOf(value);
    n++;
  }
  return n > 0 ? out : undefined;
}

function scalarOf(value: unknown): JobLogFieldValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : String(value);
  if (typeof value === "bigint" || typeof value === "symbol" || typeof value === "function") return textOf(value);
  try {
    return JSON.stringify(value) ?? textOf(value);
  } catch {
    return textOf(value);
  }
}
