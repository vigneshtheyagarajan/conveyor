// `conveyor logs <id> [--follow]` and `conveyor logs-summary <id>` (docs/job-logs.md, "From the
// command line"). The CLI works on the database directly, through Conveyor.jobLogs: the same
// reads as GET /v1/jobs/:id/logs, with the cursor's position (a seq) kept here instead of signed,
// and the same `complete` (nothing more can come) and `pruned` (removed by retention).
//
// Text output is for a terminal: one line per log line, control characters escaped so a
// handler's text can't move the cursor or change colours. --json is for scripts: one JSON object
// per line (NDJSON), each as GET /v1/jobs/:id/logs shows a line, also while following; the
// summary as GET /v1/jobs/:id/logs/summary shows it. Notes (lines removed by retention) go to
// stderr, in both modes.
import type { Conveyor } from "../core/conveyor.js";
import { type JobLogFields, type JobLogLevel, type JobLogLine, type JobLogPruned } from "../core/job-logs.js";
import { jobLogLineView, jobLogSummaryView } from "../api/serialize.js";
import { table } from "./output.js";

export interface LogsOptions {
  attempt?: number;
  minLevel?: JobLogLevel;
  /** Print at most this many lines (the first ones). Not with follow. */
  limit?: number;
  json: boolean;
}

/** Where the output goes: lines for stdout, notes for stderr. */
export interface LogsOutput {
  out(text: string): void;
  err(text: string): void;
}

/**
 * How following polls. 500 ms after a page that had lines but wasn't full: the worker writes a
 * run's lines every 250 ms at most (its flush delay), so asking more often finds nothing new, and
 * half a second still reads as live. A full page: at once, there is more. An empty page: the
 * wait doubles, up to 5 s, so a job that sits waiting (or a quiet one) costs one small query
 * every 5 s per follower; the first line after a quiet spell shows up at most 5 s late.
 */
export const FOLLOW_POLL = { firstMs: 500, maxMs: 5000 };

/** Lines asked for per read. */
const PAGE = 500;

export interface FollowOptions {
  /** Stops following (Ctrl-C): the current wait ends at once. */
  signal?: AbortSignal;
  poll?: { firstMs: number; maxMs: number };
  /** Waits (tests pass their own); must resolve early when `signal` aborts. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
}

/** Print a job's lines (every page, or the first `limit` lines). */
export async function printLogs(conveyor: Conveyor, id: string, opts: LogsOptions, io: LogsOutput): Promise<void> {
  let after = 0;
  let left = opts.limit ?? Number.POSITIVE_INFINITY;
  let notedPruned = false;
  while (left > 0) {
    const { page, pruned } = await conveyor.jobLogs(id, { after, limit: Math.min(PAGE, left), attempt: opts.attempt, minLevel: opts.minLevel });
    if (!notedPruned) notedPruned = notePruned(pruned, io);
    for (const line of page.items) io.out(render(line, opts.json));
    left -= page.items.length;
    if (page.nextCursor === null || page.items.length === 0) return;
    after = page.items.at(-1)!.seq;
  }
}

/**
 * Print a job's lines, then new ones as they come, until the log is complete (the job finished,
 * or with --attempt that attempt is over): "complete". Or until `signal` aborts: "stopped".
 */
export async function followLogs(conveyor: Conveyor, id: string, opts: Omit<LogsOptions, "limit">, io: LogsOutput, follow: FollowOptions = {}): Promise<"complete" | "stopped"> {
  const poll = follow.poll ?? FOLLOW_POLL;
  const sleep = follow.sleep ?? abortableSleep;
  let after = 0;
  let wait = poll.firstMs;
  let notedPruned = false;
  for (;;) {
    if (follow.signal?.aborted) return "stopped";
    const { page, complete, pruned } = await conveyor.jobLogs(id, { after, limit: PAGE, attempt: opts.attempt, minLevel: opts.minLevel });
    if (!notedPruned) notedPruned = notePruned(pruned, io);
    for (const line of page.items) io.out(render(line, opts.json));
    if (page.items.length > 0) after = page.items.at(-1)!.seq;
    if (complete) return "complete";
    if (page.nextCursor !== null) {
      // A full page: there is more already.
      wait = poll.firstMs;
      continue;
    }
    if (page.items.length > 0) wait = poll.firstMs;
    await sleep(wait, follow.signal);
    if (page.items.length === 0) wait = Math.min(wait * 2, poll.maxMs);
  }
}

/** The summary: a readable block, or (--json) what GET /v1/jobs/:id/logs/summary returns. */
export async function printSummary(conveyor: Conveyor, id: string, json: boolean, io: LogsOutput): Promise<void> {
  const { job, summary } = await conveyor.jobLogSummary(id);
  // The tenant's own caps where it set them, as the route shows them.
  const view = jobLogSummaryView(job, summary, await conveyor.jobLogCaps());
  if (json) {
    io.out(JSON.stringify(view, null, 2));
    return;
  }
  const l = view.levels;
  const out = [
    `job ${view.jobId} (${view.jobState})`,
    `lines: ${view.lines} kept (debug ${l.debug}, info ${l.info}, warn ${l.warn}, error ${l.error}), ${bytes(view.bytes)}; ${view.dropped} dropped`,
  ];
  if (view.pruned) out.push(`pruned: ${view.pruned.lines} lines (${bytes(view.pruned.bytes)}) of attempt${view.pruned.attempts.length === 1 ? "" : "s"} ${view.pruned.attempts.join(", ")}, at ${view.pruned.at}`);
  out.push(`first line: ${view.firstAt ?? "-"}   last line: ${view.lastAt ?? "-"}`);
  const c = view.caps;
  out.push(
    `caps: line ${bytes(c.line.limitBytes)}; attempt ${bytes(c.attempt.usedBytes)} of ${bytes(c.attempt.limitBytes)}; ` +
      `job ${bytes(c.job.usedBytes)} of ${bytes(c.job.limitBytes)}; tenant ${bytes(c.tenant.usedBytes)} of ${bytes(c.tenant.limitBytes)}`,
  );
  out.push(
    table(
      view.attempts.map((a) => ({ ...a, levels: `${a.levels.debug}/${a.levels.info}/${a.levels.warn}/${a.levels.error}`, bytes: bytes(a.bytes) })) as never,
      ["attempt", "jobAttempt", "startedAt", "lines", "levels", "bytes", "dropped", "prunedAt"],
    ),
  );
  io.out(out.join("\n"));
}

/** One log line for a terminal, or (json) as the HTTP route shows it. */
export function render(line: JobLogLine, json: boolean): string {
  if (json) return JSON.stringify(jobLogLineView(line));
  const head = `${new Date(line.at).toISOString()}  ${line.level.toUpperCase().padEnd(5)}  a${line.attempt} #${line.seq}  `;
  // A message of several lines: the others indented, so each log line's start stands out.
  const message = printable(line.message).replaceAll("\n", "\n    ");
  return head + message + fieldsText(line.fields);
}

function fieldsText(fields: JobLogFields | null): string {
  if (!fields) return "";
  const parts = Object.entries(fields).map(([k, v]) => {
    if (typeof v === "string") return `${k}=${v === "" || /[\s"=\\]/.test(v) ? JSON.stringify(v) : printable(v)}`;
    return `${k}=${String(v)}`;
  });
  return parts.length === 0 ? "" : "  " + parts.join(" ");
}

/** Control characters other than newline and tab, escaped (\x1b, \u009b...). */
function printable(text: string): string {
  // eslint-disable-next-line no-control-regex
  return text.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/g, (c) => `\\x${c.charCodeAt(0).toString(16).padStart(2, "0")}`);
}

/** Tell, once, that lines were removed by retention: a note on stderr (stdout stays lines only, --json too). */
function notePruned(pruned: JobLogPruned | null, io: LogsOutput): boolean {
  if (pruned) {
    io.err(`(${pruned.lines} line${pruned.lines === 1 ? "" : "s"} of attempt${pruned.attempts.length === 1 ? "" : "s"} ${pruned.attempts.join(", ")} removed by retention at ${new Date(pruned.at).toISOString()})`);
  }
  return true;
}

function bytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MiB`;
  return `${(n / 1024 / 1024 / 1024).toFixed(1)} GiB`;
}

function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(t);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const t = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}
