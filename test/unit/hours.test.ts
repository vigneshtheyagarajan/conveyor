// Queue hours (src/core/hours.ts): validation and limits, and hoursAt (open or closed at a moment,
// and when that changes), by hand around the two 2026 daylight-saving changes in Europe/London
// and against a brute-force reference in several zones.
import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { MAX_RUN_AT } from "../../src/core/conveyor.js";
import {
  hoursAt,
  isOpen,
  MAX_BLACKOUTS,
  MAX_HOURS_BYTES,
  MAX_HOURS_INSTANT,
  MAX_HOURS_LABEL,
  MAX_WEEKLY_RANGES,
  parseQueueHours,
  queueHoursText,
  storedQueueHours,
  type HoursState,
  type QueueHours,
  type QueueHoursInput,
  type WeeklyRange,
} from "../../src/core/hours.js";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const at = (iso: string) => Date.parse(iso);
const NOW = at("2026-01-01T00:00:00Z");
const WEEKDAYS_9_TO_5: WeeklyRange = { days: ["mon", "tue", "wed", "thu", "fri"], from: "09:00", to: "17:00" };

function hours(input: QueueHoursInput, now = NOW): QueueHours {
  const h = parseQueueHours(input, now);
  if (h === null) throw new Error("expected hours");
  return h;
}

/** hoursAt with its instants as ISO strings, for readable expectations. */
function state(h: QueueHours | null, iso: string): Record<string, unknown> {
  const s: HoursState = hoursAt(h, at(iso));
  const text = (t: number | null) => (t === null ? null : new Date(t).toISOString());
  return s.open ? { open: true, closesAt: text(s.closesAt) } : { open: false, reason: s.reason, opensAt: text(s.opensAt) };
}

const open = (closesAt: string | null) => ({ open: true, closesAt: closesAt === null ? null : new Date(at(closesAt)).toISOString() });
const closed = (reason: "hours" | "blackout", opensAt: string | null) => ({ open: false, reason, opensAt: opensAt === null ? null : new Date(at(opensAt)).toISOString() });

describe("parseQueueHours", () => {
  it("normalizes: days deduplicated in week order and lower case, blackouts as ms sorted by start", () => {
    const h = parseQueueHours(
      {
        timezone: "Europe/London",
        weekly: [{ days: ["FRI", "mon", "Mon", "sun"] as never, from: "09:00", to: "17:30" }],
        blackouts: [
          { start: "2026-12-25T00:00:00Z", end: "2026-12-26T00:00:00Z", label: "Christmas" },
          { start: at("2026-06-01T00:00:00Z"), end: "2026-06-01T06:00+01:00" },
        ],
      },
      NOW,
    );
    expect(h).toEqual({
      timezone: "Europe/London",
      weekly: [{ days: ["sun", "mon", "fri"], from: "09:00", to: "17:30" }],
      blackouts: [
        { start: at("2026-06-01T00:00:00Z"), end: at("2026-06-01T05:00:00Z"), label: null },
        { start: at("2026-12-25T00:00:00Z"), end: at("2026-12-26T00:00:00Z"), label: "Christmas" },
      ],
    });
  });

  it("returns null for hours that never close the queue: nothing given, or only blackouts that have ended", () => {
    expect(parseQueueHours({}, NOW)).toBeNull();
    expect(parseQueueHours({ timezone: "UTC", weekly: null, blackouts: null }, NOW)).toBeNull();
    // Ended at or before now: dropped, so re-sending what was read back never fails on it.
    expect(parseQueueHours({ blackouts: [{ start: NOW - DAY, end: NOW }] }, NOW)).toBeNull();
    expect(parseQueueHours({ blackouts: [{ start: NOW - DAY, end: NOW + 1 }] }, NOW)).toEqual({ timezone: null, weekly: null, blackouts: [{ start: NOW - DAY, end: NOW + 1, label: null }] });
  });

  it("needs a time zone with weekly ranges (no silent UTC), and only blackouts need none", () => {
    expect(() => parseQueueHours({ weekly: [WEEKDAYS_9_TO_5] }, NOW)).toThrow("hours.timezone is required with weekly ranges");
    expect(parseQueueHours({ blackouts: [{ start: NOW, end: NOW + HOUR }] }, NOW)?.timezone).toBeNull();
  });

  it.each([
    ["an offset", "+01:00"],
    ["a compact offset", "-0500"],
    ["a misspelt zone", "Europe/Londn"],
    ["an empty string", ""],
    ["a number", 1],
    ["a name longer than 64 characters", `Europe/${"x".repeat(60)}`],
  ])("refuses a time zone that is %s", (_what, timezone) => {
    expect(() => parseQueueHours({ timezone, weekly: [WEEKDAYS_9_TO_5] } as QueueHoursInput, NOW)).toThrow(ValidationError);
  });

  it("keeps the time zone as given: aliases and other spellings Intl knows are accepted", () => {
    expect(hours({ timezone: "US/Eastern", weekly: [WEEKDAYS_9_TO_5] }).timezone).toBe("US/Eastern");
    expect(hours({ timezone: "europe/london", weekly: [WEEKDAYS_9_TO_5] }).timezone).toBe("europe/london");
  });

  it.each<[string, unknown, string]>([
    ["an empty list", [], "hours.weekly must not be empty: leave it out to be open all week, or pause the queue to close it"],
    ["not a list", { days: ["mon"] }, "hours.weekly must be an array of ranges"],
    ["no days", [{ days: [], from: "09:00", to: "17:00" }], "hours.weekly[0].days must be a non-empty array of days"],
    ["a day that isn't one", [{ days: ["monday"], from: "09:00", to: "17:00" }], 'hours.weekly[0].days: "monday" is not a day'],
    ["an hour without its leading zero", [{ days: ["mon"], from: "9:00", to: "17:00" }], 'hours.weekly[0].from must be a time "HH:MM" from 00:00 to 23:59'],
    ["from 24:00", [{ days: ["mon"], from: "24:00", to: "02:00" }], "hours.weekly[0].from must be a time"],
    ["minute 60", [{ days: ["mon"], from: "09:00", to: "16:60" }], 'hours.weekly[0].to must be a time "HH:MM" from 00:00 to 24:00'],
    ["to past 24:00", [{ days: ["mon"], from: "09:00", to: "24:01" }], "hours.weekly[0].to must be a time"],
    ["seconds", [{ days: ["mon"], from: "09:00:00", to: "17:00" }], "hours.weekly[0].from must be a time"],
    ["from equal to to", [{ days: ["mon"], from: "09:00", to: "09:00" }], "hours.weekly[0]: from and to are both 09:00; for a whole day use 00:00 to 24:00"],
    ["an unknown field", [{ days: ["mon"], from: "09:00", to: "17:00", tz: "UTC" }], "hours.weekly[0]: unknown field tz"],
  ])("refuses weekly ranges with %s", (_what, weekly, message) => {
    expect(() => parseQueueHours({ timezone: "UTC", weekly } as QueueHoursInput, NOW)).toThrow(message);
  });

  it.each<[string, unknown, string]>([
    ["end before start", { start: NOW + 2, end: NOW + 1 }, "hours.blackouts[0]: end must be after start"],
    ["end equal to start", { start: NOW + 1, end: NOW + 1 }, "hours.blackouts[0]: end must be after start"],
    ["a fraction of a millisecond", { start: NOW + 0.5, end: NOW + 2 }, "hours.blackouts[0].start must be whole milliseconds since the epoch"],
    ["an ISO time without an offset", { start: "2026-12-24T18:00:00", end: NOW + DAY * 400 }, "hours.blackouts[0].start must be an ISO 8601 date-time with Z or an offset"],
    ["a date that doesn't exist", { start: "2026-02-30T00:00Z", end: "2026-03-05T00:00Z" }, "hours.blackouts[0].start: 2026-02-30T00:00Z is not a real date"],
    ["minute 60", { start: "2026-03-01T12:60Z", end: "2026-03-05T00:00Z" }, "hours.blackouts[0].start must be an ISO 8601 date-time"],
    ["an instant past 9999", { start: NOW, end: MAX_HOURS_INSTANT + 1 }, "hours.blackouts[0].end must be between 1970-01-01 and 9999-12-31T23:59:59.999Z"],
    ["a negative instant", { start: -1, end: NOW + 1 }, "hours.blackouts[0].start must be between 1970-01-01"],
    ["a boolean", { start: true, end: NOW + 1 }, "hours.blackouts[0].start must be ms since the epoch or an ISO 8601 date-time"],
    ["a label that isn't text", { start: NOW, end: NOW + 1, label: 5 }, "hours.blackouts[0].label must be a string"],
    ["a NUL in its label", { start: NOW, end: NOW + 1, label: "a\0b" }, "hours.blackouts[0].label must not contain control characters"],
    ["a newline in its label", { start: NOW, end: NOW + 1, label: "a\nb" }, "hours.blackouts[0].label must not contain control characters"],
    ["a DEL in its label", { start: NOW, end: NOW + 1, label: "a\u007fb" }, "hours.blackouts[0].label must not contain control characters"],
    ["an unknown field", { start: NOW, end: NOW + 1, reason: "x" }, "hours.blackouts[0]: unknown field reason"],
  ])("refuses a blackout with %s", (_what, blackout, message) => {
    expect(() => parseQueueHours({ blackouts: [blackout] } as QueueHoursInput, NOW)).toThrow(message);
  });

  it("refuses what isn't hours at all", () => {
    expect(() => parseQueueHours(null, NOW)).toThrow("hours must be an object");
    expect(() => parseQueueHours([], NOW)).toThrow("hours must be an object");
    expect(() => parseQueueHours({ timezone: "UTC", open: true }, NOW)).toThrow("hours: unknown field open");
    expect(() => parseQueueHours({ blackouts: {} }, NOW)).toThrow("hours.blackouts must be an array");
  });

  describe("limits", () => {
    const range = (i: number): WeeklyRange => ({ days: ["mon"], from: `${String(i % 24).padStart(2, "0")}:00`, to: `${String(i % 24).padStart(2, "0")}:30` });
    const blackout = (i: number) => ({ start: NOW + i * DAY, end: NOW + i * DAY + HOUR });

    it(`takes ${MAX_WEEKLY_RANGES} weekly ranges and refuses one more`, () => {
      expect(hours({ timezone: "UTC", weekly: Array.from({ length: MAX_WEEKLY_RANGES }, (_, i) => range(i)) }).weekly).toHaveLength(MAX_WEEKLY_RANGES);
      expect(() => parseQueueHours({ timezone: "UTC", weekly: Array.from({ length: MAX_WEEKLY_RANGES + 1 }, (_, i) => range(i)) }, NOW)).toThrow(
        `hours.weekly can have at most ${MAX_WEEKLY_RANGES} ranges, got ${MAX_WEEKLY_RANGES + 1}`,
      );
    });

    it(`takes ${MAX_BLACKOUTS} blackouts that haven't ended and refuses one more; ended ones don't count`, () => {
      const current = Array.from({ length: MAX_BLACKOUTS }, (_, i) => blackout(i + 1));
      expect(hours({ blackouts: current }).blackouts).toHaveLength(MAX_BLACKOUTS);
      expect(() => parseQueueHours({ blackouts: [...current, blackout(MAX_BLACKOUTS + 1)] }, NOW)).toThrow(
        `hours can have at most ${MAX_BLACKOUTS} blackouts that haven't ended, got ${MAX_BLACKOUTS + 1}`,
      );
      const ended = Array.from({ length: 20 }, (_, i) => blackout(-i - 1));
      expect(hours({ blackouts: [...ended, ...current] }).blackouts).toEqual(current.map((b) => ({ ...b, label: null })));
    });

    it(`takes a label of ${MAX_HOURS_LABEL} characters and refuses one more`, () => {
      expect(hours({ blackouts: [{ ...blackout(1), label: "x".repeat(MAX_HOURS_LABEL) }] }).blackouts[0]!.label).toHaveLength(MAX_HOURS_LABEL);
      expect(() => parseQueueHours({ blackouts: [{ ...blackout(1), label: "x".repeat(MAX_HOURS_LABEL + 1) }] }, NOW)).toThrow(`at most ${MAX_HOURS_LABEL} characters`);
    });

    it("takes instants across the whole range run times have (MAX_RUN_AT)", () => {
      expect(MAX_HOURS_INSTANT).toBe(MAX_RUN_AT);
      expect(hours({ blackouts: [{ start: 0, end: MAX_HOURS_INSTANT }] }).blackouts[0]).toMatchObject({ start: 0, end: MAX_RUN_AT });
      // The answer at the very end of that range is still worked out (dates a little past it are
      // fine for Date and Intl). 9999-12-31 is a Friday.
      const h = hours({ timezone: "UTC", weekly: [{ days: ["fri"], from: "23:00", to: "24:00" }] });
      expect(hoursAt(h, MAX_HOURS_INSTANT)).toEqual({ open: true, closesAt: MAX_HOURS_INSTANT + 1 });
      expect(hoursAt(h, MAX_HOURS_INSTANT - HOUR)).toEqual({ open: false, reason: "hours", opensAt: MAX_HOURS_INSTANT + 1 - HOUR });
    });

    const everyDay: WeeklyRange = { days: ["sun", "mon", "tue", "wed", "thu", "fri", "sat"], from: "00:00", to: "24:00" };
    const fullBlackouts = (label: string) => Array.from({ length: MAX_BLACKOUTS }, (_, i) => ({ start: MAX_HOURS_INSTANT - 2 * i - 2, end: MAX_HOURS_INSTANT - 2 * i - 1, label }));

    it("hours at every other limit, with labels of the widest characters JSON writes unescaped, fit well within MAX_HOURS_BYTES", () => {
      const biggest = hours({
        timezone: "America/Argentina/ComodRivadavia",
        weekly: Array.from({ length: MAX_WEEKLY_RANGES }, () => everyDay),
        // 3 bytes each in UTF-8 (an emoji is 4 bytes, but 2 of String.length's characters).
        blackouts: fullBlackouts("\u20ac".repeat(MAX_HOURS_LABEL)),
      });
      const bytes = Buffer.byteLength(queueHoursText(biggest)!);
      expect(bytes).toBeGreaterThan(35_000);
      expect(bytes).toBeLessThan(MAX_HOURS_BYTES * 0.7);
    });

    it(`refuses hours over MAX_HOURS_BYTES as stored (${MAX_HOURS_BYTES}), which only labels JSON must escape can reach`, () => {
      // A lone surrogate is written as a 6-byte escape.
      const input = { timezone: "UTC", weekly: Array.from({ length: MAX_WEEKLY_RANGES }, () => everyDay), blackouts: fullBlackouts("\ud800".repeat(MAX_HOURS_LABEL)) };
      expect(() => parseQueueHours(input, NOW)).toThrow(new RegExp(`^hours are \\d+ bytes as stored; limit is ${MAX_HOURS_BYTES}$`));
    });
  });
});

describe("stored hours", () => {
  it("round-trip through their text, including blackouts that have since ended", () => {
    const h = hours({ timezone: "Europe/London", weekly: [WEEKDAYS_9_TO_5], blackouts: [{ start: NOW + HOUR, end: NOW + 2 * HOUR, label: "deploy" }] });
    const text = queueHoursText(h)!;
    expect(JSON.parse(text)).toEqual(h);
    expect(storedQueueHours(text)).toEqual(h);
    // Read back a year later: the ended blackout is still there (reads never drop anything).
    expect(parseQueueHours(JSON.parse(text), NOW + 365 * DAY)?.blackouts).toEqual([]);
    expect(storedQueueHours(text).blackouts).toHaveLength(1);
    expect(queueHoursText(null)).toBeNull();
  });

  it("equal hours give equal text, whatever order the fields were given in", () => {
    const a = hours({ weekly: [{ to: "17:00", from: "09:00", days: ["tue", "mon"] }] as WeeklyRange[], timezone: "UTC" });
    const b = hours({ timezone: "UTC", weekly: [{ days: ["mon", "tue"], from: "09:00", to: "17:00" }] });
    expect(queueHoursText(a)).toBe(queueHoursText(b));
  });

  it("text that isn't hours this version wrote is a plain Error (a fault on the server's side), not a ValidationError", () => {
    for (const text of ["{", "{}", '{"timezone":"Mars/Olympus","weekly":[{"days":["mon"],"from":"09:00","to":"17:00"}],"blackouts":[]}']) {
      let thrown: unknown;
      try {
        storedQueueHours(text);
      } catch (err) {
        thrown = err;
      }
      expect(thrown, text).toBeInstanceOf(Error);
      expect(thrown, text).not.toBeInstanceOf(ValidationError);
      expect((thrown as Error).message, text).toMatch(/^stored queue hours are invalid: /);
    }
  });
});

describe("hoursAt", () => {
  it("a queue without hours is always open and never closes", () => {
    expect(hoursAt(null, NOW)).toEqual({ open: true, closesAt: null });
    expect(isOpen(null, NOW)).toBe(true);
  });

  describe("weekly ranges (UTC)", () => {
    const h = hours({ timezone: "UTC", weekly: [WEEKDAYS_9_TO_5] });

    it("opens at from (inclusive) and closes at to (exclusive)", () => {
      // 2026-03-02 is a Monday.
      expect(state(h, "2026-03-02T08:59:59.999Z")).toEqual(closed("hours", "2026-03-02T09:00:00Z"));
      expect(state(h, "2026-03-02T09:00:00Z")).toEqual(open("2026-03-02T17:00:00Z"));
      expect(state(h, "2026-03-02T16:59:59.999Z")).toEqual(open("2026-03-02T17:00:00Z"));
      expect(state(h, "2026-03-02T17:00:00Z")).toEqual(closed("hours", "2026-03-03T09:00:00Z"));
      expect(isOpen(h, at("2026-03-02T12:00:00Z"))).toBe(true);
    });

    it("after Friday's close, next opens on Monday", () => {
      expect(state(h, "2026-03-06T17:00:00Z")).toEqual(closed("hours", "2026-03-09T09:00:00Z"));
      expect(state(h, "2026-03-08T23:59:00Z")).toEqual(closed("hours", "2026-03-09T09:00:00Z"));
    });

    it("a range past midnight belongs to the day it starts: Friday 22:00 to Saturday 06:00", () => {
      const night = hours({ timezone: "UTC", weekly: [{ days: ["fri"], from: "22:00", to: "06:00" }] });
      expect(state(night, "2026-03-06T21:00:00Z")).toEqual(closed("hours", "2026-03-06T22:00:00Z"));
      expect(state(night, "2026-03-07T03:00:00Z")).toEqual(open("2026-03-07T06:00:00Z"));
      expect(state(night, "2026-03-07T06:00:00Z")).toEqual(closed("hours", "2026-03-13T22:00:00Z"));
      // Thursday night is not Friday's range.
      expect(state(night, "2026-03-06T03:00:00Z")).toEqual(closed("hours", "2026-03-06T22:00:00Z"));
    });

    it("across the end of the week: Saturday 22:00 to Sunday 02:00", () => {
      const night = hours({ timezone: "UTC", weekly: [{ days: ["sat"], from: "22:00", to: "02:00" }] });
      expect(state(night, "2026-03-08T01:00:00Z")).toEqual(open("2026-03-08T02:00:00Z"));
      expect(state(night, "2026-03-08T02:00:00Z")).toEqual(closed("hours", "2026-03-14T22:00:00Z"));
    });

    it("24:00 and a to of 00:00 both end at the next midnight", () => {
      for (const to of ["24:00", "00:00"]) {
        const late = hours({ timezone: "UTC", weekly: [{ days: ["mon"], from: "20:00", to }] });
        expect(state(late, "2026-03-02T23:59:00Z"), to).toEqual(open("2026-03-03T00:00:00Z"));
        expect(state(late, "2026-03-03T00:00:00Z"), to).toEqual(closed("hours", "2026-03-09T20:00:00Z"));
      }
    });

    it("overlapping and touching ranges count as one: closesAt is the end of them all", () => {
      const joined = hours({
        timezone: "UTC",
        weekly: [
          { days: ["mon"], from: "09:00", to: "12:00" },
          { days: ["mon"], from: "11:00", to: "13:00" },
          { days: ["mon"], from: "13:00", to: "17:00" },
          { days: ["mon"], from: "20:00", to: "09:00" },
          { days: ["tue"], from: "09:00", to: "10:00" },
        ],
      });
      expect(state(joined, "2026-03-02T09:30:00Z")).toEqual(open("2026-03-02T17:00:00Z"));
      expect(state(joined, "2026-03-02T21:00:00Z")).toEqual(open("2026-03-03T10:00:00Z"));
      expect(state(joined, "2026-03-02T18:00:00Z")).toEqual(closed("hours", "2026-03-02T20:00:00Z"));
    });

    it("ranges that cover the whole week never close (closesAt null)", () => {
      const always = hours({ timezone: "Europe/London", weekly: [{ days: ["sun", "mon", "tue", "wed", "thu", "fri", "sat"], from: "00:00", to: "24:00" }] });
      // Including across a daylight-saving change (29 March 2026).
      expect(state(always, "2026-03-28T12:00:00Z")).toEqual(open(null));
      // Every day 12:00 to 11:00 the next day: an hour's gap each day, so it does close.
      const gappy = hours({ timezone: "UTC", weekly: [{ days: ["sun", "mon", "tue", "wed", "thu", "fri", "sat"], from: "12:00", to: "11:00" }] });
      expect(state(gappy, "2026-03-02T11:30:00Z")).toEqual(closed("hours", "2026-03-02T12:00:00Z"));
      expect(state(gappy, "2026-03-02T13:00:00Z")).toEqual(open("2026-03-03T11:00:00Z"));
    });
  });

  describe("blackouts", () => {
    const weekly = { timezone: "UTC", weekly: [WEEKDAYS_9_TO_5] };

    it("close the queue inside its hours; it opens again when the blackout ends", () => {
      const h = hours({ ...weekly, blackouts: [{ start: "2026-03-02T10:00Z", end: "2026-03-02T11:30Z", label: "migration" }] });
      expect(state(h, "2026-03-02T09:00:00Z")).toEqual(open("2026-03-02T10:00:00Z")); // closes when the blackout starts
      expect(state(h, "2026-03-02T10:00:00Z")).toEqual(closed("blackout", "2026-03-02T11:30:00Z"));
      expect(state(h, "2026-03-02T11:30:00Z")).toEqual(open("2026-03-02T17:00:00Z"));
    });

    it("one that ends outside the hours: the queue opens at the next weekly opening", () => {
      const h = hours({ ...weekly, blackouts: [{ start: "2026-03-06T16:00Z", end: "2026-03-07T12:00Z" }] });
      expect(state(h, "2026-03-06T16:30:00Z")).toEqual(closed("blackout", "2026-03-09T09:00:00Z"));
      // Outside the hours and inside the blackout: the blackout is named.
      expect(state(h, "2026-03-07T08:00:00Z")).toEqual(closed("blackout", "2026-03-09T09:00:00Z"));
      expect(state(h, "2026-03-07T13:00:00Z")).toEqual(closed("hours", "2026-03-09T09:00:00Z"));
    });

    it("several, overlapping, touching and covering weekly openings, are passed over together", () => {
      const h = hours({
        ...weekly,
        blackouts: [
          { start: "2026-03-09T08:00Z", end: "2026-03-09T12:00Z" },
          { start: "2026-03-09T11:00Z", end: "2026-03-10T09:00Z" }, // overlaps the first
          { start: "2026-03-10T09:00Z", end: "2026-03-10T09:30Z" }, // touches the second
          { start: "2026-03-11T00:00Z", end: "2026-03-14T00:00Z" }, // covers Wednesday to Friday
        ],
      });
      expect(state(h, "2026-03-06T17:00:00Z")).toEqual(closed("hours", "2026-03-10T09:30:00Z"));
      expect(state(h, "2026-03-10T09:30:00Z")).toEqual(open("2026-03-10T17:00:00Z"));
      expect(state(h, "2026-03-10T17:00:00Z")).toEqual(closed("hours", "2026-03-16T09:00:00Z"));
    });

    it("without weekly ranges, only blackouts close the queue", () => {
      const h = hours({ blackouts: [{ start: "2026-03-02T10:00Z", end: "2026-03-02T11:00Z" }] });
      expect(state(h, "2026-03-02T09:00:00Z")).toEqual(open("2026-03-02T10:00:00Z"));
      expect(state(h, "2026-03-02T10:30:00Z")).toEqual(closed("blackout", "2026-03-02T11:00:00Z"));
      expect(state(h, "2026-03-02T11:00:00Z")).toEqual(open(null));
    });

    it("one that runs to the end of the range instants can have: the queue opens at the first weekly opening after it", () => {
      const h = hours({ ...weekly, blackouts: [{ start: "2026-03-02T00:00Z", end: MAX_HOURS_INSTANT }] });
      // Past year 9999, but a real instant: the function doesn't clamp (a caller setting a timer caps its wait anyway).
      expect(hoursAt(h, at("2026-03-02T12:00:00Z"))).toEqual({ open: false, reason: "blackout", opensAt: Date.UTC(10000, 0, 3, 9) });
    });
  });

  // Europe/London in 2026: clocks go forward on Sunday 29 March at 01:00 GMT (01:00 -> 02:00,
  // so 01:00-01:59 never shows), and back on Sunday 25 October at 02:00 BST (02:00 -> 01:00, so
  // 01:00-01:59 shows twice). GMT is UTC+0, BST UTC+1.
  describe("Europe/London, clocks going forward on 29 March 2026", () => {
    const london = (weekly: WeeklyRange[], blackouts: QueueHoursInput["blackouts"] = []) => hours({ timezone: "Europe/London", weekly, blackouts });

    it("office hours keep their wall-clock times: 09:00 GMT on Friday, 09:00 BST (08:00Z) on Monday", () => {
      const h = london([WEEKDAYS_9_TO_5]);
      expect(state(h, "2026-03-27T08:59:00Z")).toEqual(closed("hours", "2026-03-27T09:00:00Z"));
      expect(state(h, "2026-03-27T12:00:00Z")).toEqual(open("2026-03-27T17:00:00Z"));
      // The weekend is an hour shorter in real time: Friday 17:00 GMT to Monday 09:00 BST.
      expect(state(h, "2026-03-27T17:00:00Z")).toEqual(closed("hours", "2026-03-30T08:00:00Z"));
      expect(state(h, "2026-03-30T08:00:00Z")).toEqual(open("2026-03-30T16:00:00Z"));
    });

    it("a range across the change is an hour shorter: Sunday 00:30-03:00 is open 1h30", () => {
      const h = london([{ days: ["sun"], from: "00:30", to: "03:00" }]);
      expect(state(h, "2026-03-29T00:29:00Z")).toEqual(closed("hours", "2026-03-29T00:30:00Z")); // 00:30 GMT
      expect(state(h, "2026-03-29T00:59:59.999Z")).toEqual(open("2026-03-29T02:00:00Z")); // 03:00 BST
      expect(state(h, "2026-03-29T01:00:00Z")).toEqual(open("2026-03-29T02:00:00Z")); // the jump: 02:00 BST
      expect(state(h, "2026-03-29T02:00:00Z")).toEqual(closed("hours", "2026-04-04T23:30:00Z")); // next Sunday, 00:30 BST
    });

    it("a range that starts in the skipped hour opens when the clocks jump", () => {
      const h = london([{ days: ["sun"], from: "01:30", to: "04:00" }]);
      expect(state(h, "2026-03-29T00:30:00Z")).toEqual(closed("hours", "2026-03-29T01:00:00Z"));
      expect(state(h, "2026-03-29T01:00:00Z")).toEqual(open("2026-03-29T03:00:00Z"));
    });

    it("a range that ends in the skipped hour closes when the clocks jump", () => {
      const h = london([{ days: ["sat"], from: "23:00", to: "01:30" }]);
      expect(state(h, "2026-03-28T23:00:00Z")).toEqual(open("2026-03-29T01:00:00Z"));
      expect(state(h, "2026-03-29T01:00:00Z")).toEqual(closed("hours", "2026-04-04T22:00:00Z"));
    });

    it("a range wholly inside the skipped hour doesn't open that day; the week after it does", () => {
      const h = london([{ days: ["sun"], from: "01:15", to: "01:45" }]);
      expect(state(h, "2026-03-28T12:00:00Z")).toEqual(closed("hours", "2026-04-05T00:15:00Z"));
      expect(state(h, "2026-03-22T01:20:00Z")).toEqual(open("2026-03-22T01:45:00Z")); // the Sunday before, GMT
    });

    it("an overnight range into the change: Saturday 22:00 GMT to Sunday 06:00 BST is 7 hours", () => {
      const h = london([{ days: ["sat"], from: "22:00", to: "06:00" }]);
      expect(state(h, "2026-03-28T22:00:00Z")).toEqual(open("2026-03-29T05:00:00Z"));
      expect(state(h, "2026-03-29T05:00:00Z")).toEqual(closed("hours", "2026-04-04T21:00:00Z"));
    });

    it("a blackout given in local time with its offset lines up with the wall clock", () => {
      const h = london([WEEKDAYS_9_TO_5], [{ start: "2026-03-30T09:00+01:00", end: "2026-03-30T10:00+01:00", label: "BST morning" }]);
      expect(state(h, "2026-03-27T17:00:00Z")).toEqual(closed("hours", "2026-03-30T09:00:00Z")); // 10:00 BST
      expect(state(h, "2026-03-30T08:30:00Z")).toEqual(closed("blackout", "2026-03-30T09:00:00Z"));
    });
  });

  describe("Europe/London, clocks going back on 25 October 2026", () => {
    const london = (weekly: WeeklyRange[]) => hours({ timezone: "Europe/London", weekly });

    it("office hours keep their wall-clock times: 09:00 BST (08:00Z) on Friday, 09:00 GMT on Monday", () => {
      const h = london([WEEKDAYS_9_TO_5]);
      expect(state(h, "2026-10-23T08:00:00Z")).toEqual(open("2026-10-23T16:00:00Z"));
      // The weekend is an hour longer in real time: Friday 17:00 BST to Monday 09:00 GMT.
      expect(state(h, "2026-10-23T16:00:00Z")).toEqual(closed("hours", "2026-10-26T09:00:00Z"));
    });

    it("a range across the change is an hour longer and open through both 01:00-02:00s: Sunday 00:30-03:00 is open 3h30", () => {
      const h = london([{ days: ["sun"], from: "00:30", to: "03:00" }]);
      expect(state(h, "2026-10-24T23:29:00Z")).toEqual(closed("hours", "2026-10-24T23:30:00Z")); // 00:30 BST
      expect(state(h, "2026-10-25T00:30:00Z")).toEqual(open("2026-10-25T03:00:00Z")); // the first 01:30 (BST)
      expect(state(h, "2026-10-25T01:30:00Z")).toEqual(open("2026-10-25T03:00:00Z")); // the second 01:30 (GMT)
      expect(state(h, "2026-10-25T03:00:00Z")).toEqual(closed("hours", "2026-11-01T00:30:00Z"));
    });

    it("a range that starts in the repeated hour opens at its first occurrence", () => {
      const h = london([{ days: ["sun"], from: "01:30", to: "05:00" }]);
      expect(state(h, "2026-10-25T00:00:00Z")).toEqual(closed("hours", "2026-10-25T00:30:00Z")); // 01:30 BST
      expect(state(h, "2026-10-25T00:30:00Z")).toEqual(open("2026-10-25T05:00:00Z"));
    });

    it("a range that ends in the repeated hour closes at its first occurrence and doesn't open again the second time", () => {
      const h = london([{ days: ["sun"], from: "00:00", to: "01:30" }]);
      expect(state(h, "2026-10-25T00:15:00Z")).toEqual(open("2026-10-25T00:30:00Z")); // closes at 01:30 BST
      // 01:15 GMT: the wall clock reads inside 00:00-01:30 again, but this occurrence is over.
      expect(state(h, "2026-10-25T01:15:00Z")).toEqual(closed("hours", "2026-11-01T00:00:00Z"));
    });

    it("a range wholly inside the repeated hour is open once, during the first", () => {
      const h = london([{ days: ["sun"], from: "01:10", to: "01:50" }]);
      expect(state(h, "2026-10-25T00:20:00Z")).toEqual(open("2026-10-25T00:50:00Z"));
      expect(state(h, "2026-10-25T01:20:00Z")).toEqual(closed("hours", "2026-11-01T01:10:00Z"));
    });

    it("an overnight range through the change: Saturday 22:00 BST to Sunday 06:00 GMT is 9 hours", () => {
      const h = london([{ days: ["sat"], from: "22:00", to: "06:00" }]);
      expect(state(h, "2026-10-24T21:00:00Z")).toEqual(open("2026-10-25T06:00:00Z"));
    });
  });
});

// ---------------------------------------------------------------------------------------------
// Against a brute-force reference: the wall clock read minute by minute from Intl, with no
// offset arithmetic. A boundary is the first minute whose wall clock reads the boundary's time
// or later (the rule in src/core/hours.ts); the queue is open at a minute inside an occurrence
// and outside every blackout.

const wallFormatters = new Map<string, Intl.DateTimeFormat>();

/** What the wall clock in `tz` reads at instant `u`, written as if it were UTC. */
function wall(tz: string, u: number): number {
  let f = wallFormatters.get(tz);
  if (!f) {
    f = new Intl.DateTimeFormat("en-US", { timeZone: tz, hourCycle: "h23", year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "numeric" });
    wallFormatters.set(tz, f);
  }
  const p: Record<string, number> = {};
  for (const part of f.formatToParts(new Date(u))) p[part.type] = Number(part.value);
  return Date.UTC(p.year!, p.month! - 1, p.day!, p.hour!, p.minute!);
}

/** A deterministic generator, so a failure can be reproduced from its seed. */
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface Scenario {
  tz: string;
  /** A daylight-saving change (or any day) the period is centred on. */
  around: string;
}

const SCENARIOS: Scenario[] = [
  { tz: "Europe/London", around: "2026-03-29T01:00:00Z" },
  { tz: "Europe/London", around: "2026-10-25T01:00:00Z" },
  { tz: "America/New_York", around: "2026-03-08T07:00:00Z" },
  { tz: "America/New_York", around: "2026-11-01T06:00:00Z" },
  { tz: "Australia/Sydney", around: "2026-04-04T16:00:00Z" }, // back, southern hemisphere
  { tz: "Australia/Lord_Howe", around: "2026-10-03T15:30:00Z" }, // a half-hour change
  { tz: "America/Santiago", around: "2026-04-05T03:00:00Z" }, // back at midnight: 00:00 -> 23:00
  { tz: "America/Santiago", around: "2026-09-06T04:00:00Z" }, // forward at midnight: 00:00 doesn't exist
  { tz: "Asia/Kolkata", around: "2026-06-01T00:00:00Z" }, // +05:30, no DST
  { tz: "Pacific/Chatham", around: "2026-04-04T14:00:00Z" }, // +13:45 -> +12:45
];

const TIMES = ["00:00", "00:30", "01:00", "01:15", "01:30", "01:45", "02:00", "02:30", "03:00", "06:00", "09:00", "12:00", "17:00", "22:00", "23:00", "23:30", "23:59"];

function randomHours(rand: () => number, scenario: Scenario, start: number, end: number): QueueHoursInput {
  const pick = <T>(xs: readonly T[]) => xs[Math.floor(rand() * xs.length)]!;
  const weekly: WeeklyRange[] = [];
  for (let i = 0, n = 1 + Math.floor(rand() * 4); i < n; i++) {
    const days = (["sun", "mon", "tue", "wed", "thu", "fri", "sat"] as const).filter(() => rand() < 0.45);
    if (days.length === 0) days.push(pick(["sun", "sat", "mon"] as const));
    const from = pick(TIMES);
    let to = rand() < 0.1 ? "24:00" : pick(TIMES);
    if (to === from) to = "24:00";
    weekly.push({ days: [...days], from, to });
  }
  const blackouts = [];
  for (let i = 0, n = Math.floor(rand() * 3); i < n; i++) {
    const s = start + Math.floor(rand() * ((end - start) / MINUTE)) * MINUTE;
    blackouts.push({ start: s, end: s + (1 + Math.floor(rand() * 48 * 60)) * MINUTE });
  }
  return { timezone: scenario.tz, weekly: rand() < 0.1 ? null : weekly, blackouts };
}

/**
 * Minute-by-minute truth for `h` over the minutes from `start` whose wall-clock readings (in h's
 * time zone) are `walls`: whether each minute is open.
 */
function reference(h: QueueHours, start: number, walls: number[]): boolean[] {
  const n = walls.length;
  const firstAtOrAfter = (local: number): number => {
    for (let i = 0; i < n; i++) if (walls[i]! >= local) return i;
    return n;
  };
  const openMinutes = new Array<boolean>(n).fill(h.weekly === null);
  if (h.weekly !== null) {
    const firstDay = Math.floor(walls[0]! / DAY);
    const lastDay = Math.floor(walls[n - 1]! / DAY);
    for (let d = firstDay; d <= lastDay; d++) {
      const weekday = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"][new Date(d * DAY).getUTCDay()]!;
      for (const r of h.weekly) {
        if (!r.days.includes(weekday as never)) continue;
        const m = (t: string) => (t === "24:00" ? 1440 : Number(t.slice(0, 2)) * 60 + Number(t.slice(3)));
        const from = m(r.from);
        const to = m(r.to) > from ? m(r.to) : m(r.to) + 1440;
        const a = firstAtOrAfter(d * DAY + from * MINUTE);
        const b = firstAtOrAfter(d * DAY + to * MINUTE);
        for (let i = a; i < b; i++) openMinutes[i] = true;
      }
    }
  }
  for (const b of h.blackouts) {
    for (let i = 0; i < n; i++) if (start + i * MINUTE >= b.start && start + i * MINUTE < b.end) openMinutes[i] = false;
  }
  return openMinutes;
}

describe("hoursAt against a minute-by-minute reference", () => {
  it.each(SCENARIOS)("$tz around $around", (scenario) => {
    // 20 days of minutes; the first and last 3 days only feed occurrences that reach the middle.
    const centre = Math.floor(at(scenario.around) / MINUTE) * MINUTE;
    const start = centre - 10 * DAY;
    const end = centre + 10 * DAY;
    const checkFrom = start + 3 * DAY;
    const checkTo = end - 3 * DAY;
    const rand = mulberry32(at(scenario.around) / MINUTE);
    // Read once per scenario: every round's hours are in the scenario's zone (or have no weekly
    // ranges, which the reference doesn't read the clock for).
    const walls = Array.from({ length: (end - start) / MINUTE }, (_, i) => wall(scenario.tz, start + i * MINUTE));
    for (let round = 0; round < 6; round++) {
      const h = parseQueueHours(randomHours(rand, scenario, checkFrom, checkTo), start);
      if (h === null) continue;
      const truth = reference(h, start, walls);
      const index = (t: number) => (t - start) / MINUTE;
      /** The first minute at or after i whose openness is `want`, as an instant; undefined past the known part. */
      const nextWith = (i: number, want: boolean) => {
        for (let j = i; j < truth.length - 3 * 24 * 60; j++) if (truth[j] === want) return start + j * MINUTE;
        return undefined;
      };
      // Every boundary, a minute before it, and every 17th minute in between.
      const probes = new Set<number>();
      for (let i = index(checkFrom); i < index(checkTo); i++) {
        if (truth[i] !== truth[i - 1]) probes.add(i).add(i - 1);
        if (i % 17 === 0) probes.add(i);
      }
      for (const i of probes) {
        const t = start + i * MINUTE;
        const s = hoursAt(h, t);
        const what = `${JSON.stringify(h)} at ${new Date(t).toISOString()}`;
        expect(s.open, what).toBe(truth[i]);
        const change = nextWith(i + 1, !truth[i]);
        const got = s.open ? s.closesAt : s.opensAt;
        if (change !== undefined) expect(got, what).toBe(change);
        else expect(got === null || got >= start + (truth.length - 3 * 24 * 60) * MINUTE, what).toBe(true);
        // Inside the minute, the answer is the minute's (boundaries are on whole minutes).
        expect(hoursAt(h, t + 59_999).open, what).toBe(truth[i]);
      }
    }
  });
});

describe("cost", () => {
  it("works out an answer in well under a millisecond once warm (it runs in the claim)", () => {
    const h = hours({ timezone: "Europe/London", weekly: [WEEKDAYS_9_TO_5, { days: ["sat"], from: "10:00", to: "14:00" }], blackouts: [{ start: "2026-12-24T00:00Z", end: "2026-12-28T00:00Z" }] });
    const t0 = at("2026-03-27T12:00:00Z");
    for (let i = 0; i < 200; i++) hoursAt(h, t0 + i * 7 * MINUTE); // warm up
    const n = 2000;
    const started = performance.now();
    for (let i = 0; i < n; i++) hoursAt(h, t0 + i * 7 * MINUTE);
    const perCall = (performance.now() - started) / n;
    expect(perCall).toBeLessThan(1);
  });
});
