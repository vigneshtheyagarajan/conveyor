// Queue hours: when a queue hands out jobs. See docs/queue-hours.md for the design.
//
// A queue with hours is open during its weekly ranges (wall-clock times in an IANA time zone),
// except during its blackouts (one-off closures, absolute instants). Outside them its jobs stay
// where they are (waiting, delayed, blocked); nothing fails and nothing moves. A queue without
// hours (null) is always open, as every queue was before.
//
// Wall-clock times and daylight saving. A weekly range is a span of wall-clock time starting on
// one of its days; each occurrence becomes one span of real time [opens, closes). Each boundary
// is the FIRST INSTANT AT WHICH THE LOCAL CLOCK READS THAT TIME OR LATER, on that date:
//  - clocks go forward (01:00 -> 02:00): a boundary in the skipped hour (01:30) is the moment the
//    clocks jump. A range wholly inside the skipped hour doesn't open that day.
//  - clocks go back (02:00 -> 01:00): a boundary in the repeated hour (01:30) is its first
//    occurrence. A range that ends at 01:30 closes at the first 01:30 and does not open again
//    when the clock reads 01:00-01:30 the second time.
// So an occurrence is always one unbroken span, and its length in real time is its wall-clock
// length plus or minus the hour the clocks moved. This is the rule cron's fixed-time schedules
// follow ("runs once, at the first occurrence; a skipped time runs at the jump").
//
// Everything here is pure: the same hours and instant give the same answer in every process.
import { ValidationError } from "./errors.js";
import { isValidTimezone, tzOffsetMs } from "../scheduler/cron.js";

// ---------------------------------------------------------------------------------------------
// Types

/** Days of the week, as JavaScript numbers them (getUTCDay): sun = 0. */
export const WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"] as const;
export type Weekday = (typeof WEEKDAYS)[number];

/**
 * One weekly range: on each of `days`, open from `from` to `to`, wall-clock time in the hours'
 * time zone. `from` is "HH:MM" (00:00-23:59); `to` is "HH:MM" (00:00-23:59) or "24:00". A `to` at
 * or before `from` ends on the next day: {days: ["fri"], from: "22:00", to: "06:00"} is Friday
 * 22:00 to Saturday 06:00. `from` equal to `to` is refused (empty, or a whole day? say 00:00-24:00).
 */
export interface WeeklyRange {
  days: Weekday[];
  from: string;
  to: string;
}

/** A one-off closure, [start, end) in ms since the epoch. */
export interface Blackout {
  start: number;
  end: number;
  /** For people: why (at most MAX_HOURS_LABEL characters). */
  label: string | null;
}

/** A queue's hours, as stored (normalized by parseQueueHours). */
export interface QueueHours {
  /** IANA time zone of the weekly ranges, as given ("Europe/London"). Null only without weekly ranges. */
  timezone: string | null;
  /** Open only during these (their union). Null: open all week, and only blackouts close the queue. */
  weekly: WeeklyRange[] | null;
  /** Closed during these (their union), whatever `weekly` says. Sorted by start. */
  blackouts: Blackout[];
}

/**
 * Hours as a caller gives them. Blackout instants may be ms since the epoch or ISO 8601 strings
 * with an explicit offset ("2026-12-24T18:00:00Z", "2026-12-24T18:00+01:00").
 */
export interface QueueHoursInput {
  timezone?: string | null;
  weekly?: WeeklyRange[] | null;
  blackouts?: { start: number | string; end: number | string; label?: string | null }[] | null;
}

/**
 * Whether a queue is open at a moment, and until when that holds.
 * - open: `closesAt` is when it next closes (a weekly range ends or a blackout starts); null if
 *   it doesn't within the search horizon (a week of weekly ranges, and every blackout).
 * - closed: `reason` is "blackout" if a blackout covers the moment, otherwise "hours" (outside
 *   every weekly range). `opensAt` is when it next opens; null only if no weekly range opens
 *   within HORIZON_DAYS after the last blackout that could delay it (ranges that the
 *   daylight-saving rule empties every time; can't happen with real time zones).
 */
export type HoursState = { open: true; closesAt: number | null } | { open: false; reason: "hours" | "blackout"; opensAt: number | null };

// ---------------------------------------------------------------------------------------------
// Limits

/** At most this many weekly ranges (each can list several days). */
export const MAX_WEEKLY_RANGES = 50;
/** At most this many blackouts that haven't ended yet (ended ones are dropped when hours are set). */
export const MAX_BLACKOUTS = 100;
/** Longest blackout label, in characters (UTF-16 code units, as String.length counts). */
export const MAX_HOURS_LABEL = 100;
/** Longest time zone name (the longest IANA name is about 30 characters). */
export const MAX_TIMEZONE_LENGTH = 64;
/** Blackout instants are within the range run times are: 1970-01-01 to 9999-12-31T23:59:59.999Z (MAX_RUN_AT). */
export const MAX_HOURS_INSTANT = Date.UTC(9999, 11, 31, 23, 59, 59, 999);
/**
 * Largest hours as stored (bytes of queueHoursText). The limits above keep real hours far below
 * it; this bounds the row whatever characters the labels use (JSON writes some as 6-byte escapes).
 */
export const MAX_HOURS_BYTES = 64 * 1024;

// ---------------------------------------------------------------------------------------------
// Validation

const FROM_PATTERN = /^([01]\d|2[0-3]):([0-5]\d)$/;
const TO_PATTERN = /^(?:([01]\d|2[0-3]):([0-5]\d)|24:00)$/;
/** A time zone written as a UTC offset ("+01:00", "-0500"): Intl takes these, but they aren't IANA zones and have no DST. */
const OFFSET_ZONE = /^[+-]\d/;
/** C0 controls and DEL. */
const CONTROL = /[\u0000-\u001f\u007f]/;
const ISO_INSTANT = /^(\d{4})-(\d{2})-(\d{2})T([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d)(?:\.(\d{1,3}))?)?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;

/**
 * Check hours given by a caller and return them normalized, or null if they leave the queue open
 * all the time (no weekly ranges and no blackout that hasn't ended by `now`). Throws a
 * ValidationError naming the first problem.
 *
 * Normalized: days deduplicated in week order; blackouts as ms, sorted by start, those that ended
 * at or before `now` dropped (so re-sending what was read back never fails on a past blackout).
 */
export function parseQueueHours(input: unknown, now: number): QueueHours | null {
  const o = object(input, "hours");
  for (const key of Object.keys(o)) {
    if (!["timezone", "weekly", "blackouts"].includes(key)) throw new ValidationError(`hours: unknown field ${key}`);
  }
  const timezone = o.timezone === undefined || o.timezone === null ? null : checkTimezone(o.timezone);
  let weekly: WeeklyRange[] | null = null;
  if (o.weekly !== undefined && o.weekly !== null) {
    if (!Array.isArray(o.weekly)) throw new ValidationError("hours.weekly must be an array of ranges");
    if (o.weekly.length === 0) throw new ValidationError("hours.weekly must not be empty: leave it out to be open all week, or pause the queue to close it");
    if (o.weekly.length > MAX_WEEKLY_RANGES) throw new ValidationError(`hours.weekly can have at most ${MAX_WEEKLY_RANGES} ranges, got ${o.weekly.length}`);
    weekly = o.weekly.map((r, i) => checkRange(r, `hours.weekly[${i}]`));
    if (timezone === null) throw new ValidationError("hours.timezone is required with weekly ranges (an IANA time zone such as Europe/London)");
  }
  let blackouts: Blackout[] = [];
  if (o.blackouts !== undefined && o.blackouts !== null) {
    if (!Array.isArray(o.blackouts)) throw new ValidationError("hours.blackouts must be an array");
    blackouts = o.blackouts
      .map((b, i) => checkBlackout(b, `hours.blackouts[${i}]`))
      .filter((b) => b.end > now)
      .sort((a, b) => a.start - b.start || a.end - b.end);
    if (blackouts.length > MAX_BLACKOUTS) throw new ValidationError(`hours can have at most ${MAX_BLACKOUTS} blackouts that haven't ended, got ${blackouts.length}`);
  }
  if (weekly === null && blackouts.length === 0) return null;
  const hours = { timezone, weekly, blackouts };
  const bytes = Buffer.byteLength(queueHoursText(hours)!);
  if (bytes > MAX_HOURS_BYTES) throw new ValidationError(`hours are ${bytes} bytes as stored; limit is ${MAX_HOURS_BYTES}`);
  return hours;
}

/**
 * Hours as read back from the database: the same checks as parseQueueHours except that nothing
 * is dropped for having ended (the row is returned as it was written). Throws a StoredHoursError
 * (a server-side fault, not a bad request) if the stored text is not hours this version wrote.
 */
export function storedQueueHours(text: string): QueueHours {
  let hours: QueueHours | null;
  try {
    hours = parseQueueHours(JSON.parse(text), -Infinity);
  } catch (err) {
    // Not the caller's mistake: the row was written by something other than this version.
    throw new StoredHoursError((err as Error).message);
  }
  if (hours === null) throw new StoredHoursError("empty");
  return hours;
}

/**
 * Stored hours that don't read back (see storedQueueHours). A claim treats such a queue as
 * closed (fail closed) and goes on with the others.
 */
export class StoredHoursError extends Error {
  constructor(problem: string) {
    super(`stored queue hours are invalid: ${problem}`);
    this.name = "StoredHoursError";
  }
}

/** The text stored for hours (null: none). Field order is fixed, so equal hours store equal text. */
export function queueHoursText(hours: QueueHours | null): string | null {
  if (hours === null) return null;
  return JSON.stringify({
    timezone: hours.timezone,
    weekly: hours.weekly === null ? null : hours.weekly.map((r) => ({ days: r.days, from: r.from, to: r.to })),
    blackouts: hours.blackouts.map((b) => ({ start: b.start, end: b.end, label: b.label })),
  });
}

function object(value: unknown, what: string): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) throw new ValidationError(`${what} must be an object`);
  return value as Record<string, unknown>;
}

function checkTimezone(value: unknown): string {
  if (typeof value !== "string" || value.length === 0) throw new ValidationError("hours.timezone must be a non-empty string");
  if (value.length > MAX_TIMEZONE_LENGTH) throw new ValidationError(`hours.timezone must be at most ${MAX_TIMEZONE_LENGTH} characters`);
  if (OFFSET_ZONE.test(value) || !isValidTimezone(value)) {
    throw new ValidationError(`hours.timezone ${JSON.stringify(value)} is not an IANA time zone (such as Europe/London or UTC)`);
  }
  return value;
}

function checkRange(value: unknown, at: string): WeeklyRange {
  const r = object(value, at);
  for (const key of Object.keys(r)) {
    if (!["days", "from", "to"].includes(key)) throw new ValidationError(`${at}: unknown field ${key}`);
  }
  if (!Array.isArray(r.days) || r.days.length === 0) throw new ValidationError(`${at}.days must be a non-empty array of days (sun, mon, ... sat)`);
  const days = new Set<number>();
  for (const d of r.days) {
    const i = typeof d === "string" ? WEEKDAYS.indexOf(d.toLowerCase() as Weekday) : -1;
    if (i < 0) throw new ValidationError(`${at}.days: ${JSON.stringify(d)} is not a day (sun, mon, tue, wed, thu, fri, sat)`);
    days.add(i);
  }
  if (typeof r.from !== "string" || !FROM_PATTERN.test(r.from)) throw new ValidationError(`${at}.from must be a time "HH:MM" from 00:00 to 23:59`);
  if (typeof r.to !== "string" || !TO_PATTERN.test(r.to)) throw new ValidationError(`${at}.to must be a time "HH:MM" from 00:00 to 24:00`);
  if (r.from === r.to) throw new ValidationError(`${at}: from and to are both ${r.from}; for a whole day use 00:00 to 24:00`);
  return { days: [...days].sort((a, b) => a - b).map((i) => WEEKDAYS[i]!), from: r.from, to: r.to };
}

function checkBlackout(value: unknown, at: string): Blackout {
  const b = object(value, at);
  for (const key of Object.keys(b)) {
    if (!["start", "end", "label"].includes(key)) throw new ValidationError(`${at}: unknown field ${key}`);
  }
  const start = instant(b.start, `${at}.start`);
  const end = instant(b.end, `${at}.end`);
  if (end <= start) throw new ValidationError(`${at}: end must be after start`);
  let label: string | null = null;
  if (b.label !== undefined && b.label !== null) {
    if (typeof b.label !== "string") throw new ValidationError(`${at}.label must be a string`);
    if (b.label.length > MAX_HOURS_LABEL) throw new ValidationError(`${at}.label must be at most ${MAX_HOURS_LABEL} characters`);
    // For people to read. (NUL in particular: PostgreSQL can't store it in text.)
    if (CONTROL.test(b.label)) throw new ValidationError(`${at}.label must not contain control characters`);
    label = b.label;
  }
  return { start, end, label };
}

/**
 * An instant, as blackouts take it: whole ms since the epoch, or an ISO 8601 date-time with Z or
 * an offset, from 1970 to 9999. `at` names it in the ValidationError.
 */
export function parseInstant(value: unknown, at: string): number {
  return instant(value, at);
}

function instant(value: unknown, at: string): number {
  let ms: number;
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) throw new ValidationError(`${at} must be whole milliseconds since the epoch`);
    ms = value;
  } else if (typeof value === "string") {
    const m = ISO_INSTANT.exec(value);
    if (!m) throw new ValidationError(`${at} must be an ISO 8601 date-time with Z or an offset, such as 2026-12-24T18:00:00Z`);
    const [, y, mo, d, h, mi, s, frac, zone] = m;
    const local = Date.UTC(Number(y), Number(mo) - 1, Number(d), Number(h), Number(mi), Number(s ?? 0), Number((frac ?? "0").padEnd(3, "0")));
    // Date.UTC rolls 2026-02-30 over to March 2: refuse dates that don't exist.
    const check = new Date(local);
    if (check.getUTCFullYear() !== Number(y) || check.getUTCMonth() !== Number(mo) - 1 || check.getUTCDate() !== Number(d)) {
      throw new ValidationError(`${at}: ${value} is not a real date`);
    }
    const offset = zone === "Z" ? 0 : (zone!.startsWith("-") ? -1 : 1) * (Number(zone!.slice(1, 3)) * 60 + Number(zone!.slice(4, 6))) * MINUTE;
    ms = local - offset;
  } else {
    throw new ValidationError(`${at} must be ms since the epoch or an ISO 8601 date-time`);
  }
  if (ms < 0 || ms > MAX_HOURS_INSTANT) throw new ValidationError(`${at} must be between 1970-01-01 and 9999-12-31T23:59:59.999Z`);
  return ms;
}

// ---------------------------------------------------------------------------------------------
// Open or closed

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
/** How far ahead (in local days) a weekly opening or closing is looked for. */
export const HORIZON_DAYS = 15;
/** UTC offsets are between -12h and +14h, so the instants showing a local date lie within this of it. */
const MAX_OFFSET = 14 * HOUR;

/** Whether a queue with these hours is open at `at` (see hoursAt). */
export function isOpen(hours: QueueHours | null, at: number): boolean {
  return hoursAt(hours, at).open;
}

/** Whether a queue with these hours is open at `at`, and when that changes (see HoursState). */
export function hoursAt(hours: QueueHours | null, at: number): HoursState {
  if (hours === null) return { open: true, closesAt: null };
  const e = new Evaluation(hours);
  const blackout = e.blackoutAt(at);
  const weeklyEnd = e.weeklyOpenAt(at);
  if (blackout === undefined && weeklyEnd !== undefined) {
    const nextBlackout = e.nextBlackoutStart(at);
    return { open: true, closesAt: minOf(weeklyEnd, nextBlackout) };
  }
  return { open: false, reason: blackout !== undefined ? "blackout" : "hours", opensAt: e.nextOpening(at) };
}

/** How many openings and closings a preview lists by default, and at most. */
export const DEFAULT_PREVIEW_CHANGES = 5;
export const MAX_PREVIEW_CHANGES = 20;

/** One opening (`open: true`) or closing (`open: false`) of a queue, at `at`. */
export interface HoursChange {
  at: number;
  open: boolean;
}

/**
 * The next `count` openings and closings after `from`, in order, worked out with hoursAt (each
 * one from the state the one before it leaves). Fewer when the hours stop changing (a queue
 * without hours, or open for good after its last blackout).
 */
export function hoursChanges(hours: QueueHours | null, from: number, count: number): HoursChange[] {
  const out: HoursChange[] = [];
  let state = hoursAt(hours, from);
  while (out.length < count) {
    const at = state.open ? state.closesAt : state.opensAt;
    if (at === null) break;
    out.push({ at, open: !state.open });
    state = hoursAt(hours, at);
  }
  return out;
}

function minOf(a: number | null, b: number | null): number | null {
  if (a === null) return b;
  if (b === null) return a;
  return Math.min(a, b);
}

interface Range {
  days: Set<number>;
  /** Minutes after the start day's midnight (wall clock). */
  from: number;
  /** Minutes after the start day's midnight; past 1440 for a range that ends the next day. */
  to: number;
}

interface Span {
  start: number;
  end: number;
}

/** One evaluation of one set of hours (memoizes the local days it has worked out). */
class Evaluation {
  private readonly ranges: Range[] | null;
  private readonly blackouts: Span[];
  private readonly tz: string;
  private readonly days = new Map<number, Span[]>();

  constructor(hours: QueueHours) {
    this.tz = hours.timezone ?? "UTC";
    this.ranges =
      hours.weekly === null
        ? null
        : hours.weekly.map((r) => {
            const from = minutes(r.from);
            const to = r.to === "24:00" ? 1440 : minutes(r.to);
            return { days: new Set(r.days.map((d) => WEEKDAYS.indexOf(d))), from, to: to > from ? to : to + 1440 };
          });
    this.blackouts = merge(hours.blackouts.map((b) => ({ start: b.start, end: b.end })));
  }

  /** The merged blackout covering `t`, if any. */
  blackoutAt(t: number): Span | undefined {
    return this.blackouts.find((b) => b.start <= t && t < b.end);
  }

  /** The start of the first blackout after `t`; null if there is none. */
  nextBlackoutStart(t: number): number | null {
    return this.blackouts.find((b) => b.start > t)?.start ?? null;
  }

  /**
   * If a weekly range covers `t`: when the weekly ranges stop covering it (adjacent and
   * overlapping occurrences joined), or null if they cover the next week without a break, or
   * there are no weekly ranges (open all week). Undefined if no weekly range covers `t`.
   */
  weeklyOpenAt(t: number): number | null | undefined {
    if (this.ranges === null) return null;
    const today = this.localDay(t);
    let covering: number | undefined;
    // An occurrence covering t started on t's local date or the one before (a range is at most a
    // day long), or, where the clocks go back across midnight, the one after.
    for (let d = today - 1; d <= today + 1; d++) {
      for (const s of this.spansOn(d)) if (s.start <= t && t < s.end) covering = Math.max(covering ?? s.end, s.end);
    }
    if (covering === undefined) return undefined;
    // Join the occurrences that overlap or touch the end, until none does (or a week is covered).
    let end: number = covering;
    const limit = t + 8 * DAY;
    for (let extended = true; extended && end < limit; ) {
      extended = false;
      const endDay = this.localDay(end);
      for (let d = endDay - 1; d <= endDay + 1; d++) {
        for (const s of this.spansOn(d)) {
          if (s.start <= end && s.end > end) {
            end = s.end;
            extended = true;
          }
        }
      }
    }
    return end >= limit ? null : end;
  }

  /** The first instant at or after `t` that a weekly range covers; null if none within the horizon. */
  private nextWeeklyOpening(t: number): number | null {
    if (this.ranges === null) return t;
    const today = this.localDay(t);
    let best: number | null = null;
    for (let d = today - 1; d <= today + HORIZON_DAYS; d++) {
      for (const s of this.spansOn(d)) if (s.end > t) best = Math.min(best ?? Infinity, Math.max(s.start, t));
      // Occurrences of later dates start no earlier than this date's (a boundary never moves back
      // as its wall-clock time moves forward), so nothing later can beat one found by now.
      if (best !== null) return best;
    }
    return best;
  }

  /** The first instant after `t` (t itself if open) that a weekly range covers and no blackout does. */
  nextOpening(t: number): number | null {
    let cursor = t;
    // Each round either finds the opening or moves past one (merged) blackout: at most one more
    // round than there are blackouts.
    for (let round = 0; round <= this.blackouts.length; round++) {
      const w = this.nextWeeklyOpening(cursor);
      if (w === null) return null;
      const b = this.blackoutAt(w);
      if (b === undefined) return w;
      cursor = b.end;
    }
    return null;
  }

  /** The local date of an instant, as days since 1970-01-01 on the wall calendar. */
  private localDay(t: number): number {
    // On a quiet UTC day every instant has the day's offset (no Intl call once it is memoized).
    const offset = quietOffset(this.tz, Math.floor(t / DAY)) ?? tzOffsetMs(this.tz, t);
    return Math.floor((t + offset) / DAY);
  }

  /** The real-time spans of the weekly ranges that start on local date `d`. */
  private spansOn(d: number): Span[] {
    let spans = this.days.get(d);
    if (spans) return spans;
    spans = [];
    const weekday = (((d + 4) % 7) + 7) % 7; // 1970-01-01 was a Thursday
    for (const r of this.ranges ?? []) {
      if (!r.days.has(weekday)) continue;
      const start = this.resolve(d * DAY + r.from * MINUTE);
      const end = this.resolve(d * DAY + r.to * MINUTE);
      // Empty when both ends fall in the same skipped hour.
      if (end > start) spans.push({ start, end });
    }
    this.days.set(d, spans);
    return spans;
  }

  /**
   * The first instant at which the local clock reads wall-clock time `local` (written as if it
   * were UTC) or later: the one instant that shows it; the first of two when the clocks go back;
   * the moment the clocks jump when they skip it.
   */
  private resolve(local: number): number {
    const offset = quietOffset(this.tz, Math.floor(local / DAY));
    if (offset !== null) return local - offset;
    // A day the offset changes: worked out once per process (a few days a year per zone).
    const key = `${this.tz}\u0001${local}`;
    let instant = aroundChange.get(key);
    if (instant === undefined) {
      instant = resolveAroundChange(this.tz, local);
      remember(aroundChange, key, instant);
    }
    return instant;
  }
}

/** resolve() on a day the offset changes: the first instant showing `local`, or the jump that skips it. */
function resolveAroundChange(tz: string, local: number): number {
  const at = (u: number) => tzOffsetMs(tz, u);
  const offsets = [...new Set([at(local - MAX_OFFSET), at(local), at(local + MAX_OFFSET)])];
  const shown = offsets.map((o) => local - o).filter((u) => at(u) === local - u);
  if (shown.length > 0) return Math.min(...shown);
  // Skipped: search for the jump, on whole seconds (offsets change on whole seconds). Before it
  // the clock reads less than `local`, from it on more.
  let lo = Math.floor((local - Math.max(...offsets)) / 1000);
  let hi = Math.ceil((local - Math.min(...offsets)) / 1000);
  while (hi - lo > 1) {
    const mid = Math.floor((lo + hi) / 2);
    if (mid * 1000 + at(mid * 1000) >= local) hi = mid;
    else lo = mid;
  }
  return hi * 1000;
}

/**
 * The UTC offset in `tz` if it is the same at every instant from 14 hours before day `day`
 * (days since 1970-01-01) to 14 hours after it; null if it changes in between. Read as a local
 * date, that span holds every instant that can show a time of that date, so each of its times is
 * shown exactly once, at local - offset. Read as a UTC date, it is the offset of every instant of
 * the day.
 *
 * Checked at both ends only. That assumes no zone changes its offset twice within 52 hours. A scan
 * of all 418 zones of tz 2025b from 1970 to 2040, reading the offset every 6 hours, found no two
 * changes within 72 hours (it could only miss a change undone within 6 hours).
 *
 * Memoized for the process (the tz data doesn't change while it runs), so once warm an answer
 * costs no Intl calls except on the few days a year a zone changes its offset.
 */
function quietOffset(tz: string, day: number): number | null {
  const key = `${tz}\u0001${day}`;
  let offset = quietOffsets.get(key);
  if (offset === undefined) {
    const before = tzOffsetMs(tz, day * DAY - MAX_OFFSET);
    const after = tzOffsetMs(tz, (day + 1) * DAY + MAX_OFFSET);
    offset = before === after ? before : null;
    remember(quietOffsets, key, offset);
  }
  return offset;
}

/** Memos of what a zone's offsets give, keyed `<zone>\u0001<day, or local time>`. */
const quietOffsets = new Map<string, number | null>();
const aroundChange = new Map<string, number>();
/** Entries each memo keeps before it starts over: a few per queue time zone per day in use. */
const MAX_MEMO = 10_000;

function remember<V>(memo: Map<string, V>, key: string, value: V): void {
  if (memo.size >= MAX_MEMO) memo.clear();
  memo.set(key, value);
}

function minutes(hhmm: string): number {
  return Number(hhmm.slice(0, 2)) * 60 + Number(hhmm.slice(3, 5));
}

/** Spans sorted and joined where they overlap or touch. */
function merge(spans: Span[]): Span[] {
  const sorted = [...spans].sort((a, b) => a.start - b.start);
  const out: Span[] = [];
  for (const s of sorted) {
    const last = out.at(-1);
    if (last && s.start <= last.end) last.end = Math.max(last.end, s.end);
    else out.push({ ...s });
  }
  return out;
}
