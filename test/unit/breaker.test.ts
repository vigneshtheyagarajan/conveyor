// The circuit breaker's decisions (decideBreaker and its helpers in src/storage/shared.ts) and the
// validation of its settings (src/core/breaker.ts). Pure functions: time comes from a ManualClock.
import { describe, expect, it } from "vitest";
import { BREAKER_LIMITS, DEFAULT_BREAKER, checkBreakerSettings, mergeBreakerSettings } from "../../src/core/breaker.js";
import { ValidationError } from "../../src/core/errors.js";
import type { BreakerSettings, BreakerState } from "../../src/core/types.js";
import {
  breakerAfterUpdate,
  breakerStatus,
  breakerWindow,
  claimLimit,
  closedBreaker,
  decideBreaker,
  defaultQueue,
  forcedOpenBreaker,
  mergeQueueSettings,
  type BreakerOutcome,
  type ClaimGate,
} from "../../src/storage/shared.js";
import { ManualClock } from "../../src/util/clock.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const SECOND = 1000;

/**
 * A breaker driven by a ManualClock: `record` counts an outcome of a job claimed at `claimedAt`
 * (default: now) and keeps the state decideBreaker returns.
 */
function harness(settings: BreakerSettings = { ...DEFAULT_BREAKER }, start?: BreakerState) {
  const clock = new ManualClock(T);
  const h = {
    clock,
    settings,
    state: start ?? closedBreaker("q", T),
    /** Returns whether the outcome changed the state. */
    record(outcome: BreakerOutcome, claimedAt: number | null = clock.now()): boolean {
      const next = decideBreaker(h.settings, h.state, outcome, claimedAt, clock.now());
      if (next) h.state = next;
      return next !== undefined;
    },
    many(n: number, outcome: BreakerOutcome): void {
      for (let i = 0; i < n; i++) h.record(outcome);
    },
    status: () => breakerStatus(h.state, clock.now()),
    /** Trip a closed breaker with DEFAULT_BREAKER-like settings: minCalls failures. */
    trip(): void {
      h.many(h.settings.minCalls, "failure");
      expect(h.state.state).toBe("open");
    },
    /** Wait out the cool-down: the breaker is half-open. */
    coolDown(): void {
      clock.advance(h.state.openUntil! - clock.now());
      expect(h.status()).toBe("half_open");
    },
  };
  return h;
}

describe("breaker settings", () => {
  it("defaults: failureRate 0.5, minCalls 20, windowMs 60 s, cooldownMs 30 s, probes 3, maxCooldownMs 10 minutes", () => {
    expect(DEFAULT_BREAKER).toEqual({ failureRate: 0.5, minCalls: 20, windowMs: 60_000, cooldownMs: 30_000, maxCooldownMs: 600_000, probes: 3 });
    expect(() => checkBreakerSettings(DEFAULT_BREAKER)).not.toThrow();
    expect(Object.isFrozen(DEFAULT_BREAKER)).toBe(true);
  });

  it("turning a breaker on takes the defaults for what isn't given; changing one keeps the rest", () => {
    expect(mergeBreakerSettings(null, {})).toEqual(DEFAULT_BREAKER);
    expect(mergeBreakerSettings(null, { probes: 5, failureRate: undefined })).toEqual({ ...DEFAULT_BREAKER, probes: 5 });
    const current = { ...DEFAULT_BREAKER, minCalls: 50 };
    expect(mergeBreakerSettings(current, { windowMs: 120_000 })).toEqual({ ...current, windowMs: 120_000 });
  });

  it("accepts every setting at both ends of its range", () => {
    for (const [key, { min, max, minExclusive }] of Object.entries(BREAKER_LIMITS)) {
      // maxCooldownMs must also be at least cooldownMs: at its low end, so is cooldownMs.
      const low = minExclusive ? 0.001 : min;
      const base = key === "maxCooldownMs" ? { cooldownMs: low } : {};
      expect(() => mergeBreakerSettings(null, { ...base, [key]: low }), `${key} = ${low}`).not.toThrow();
      const highBase = key === "cooldownMs" ? { maxCooldownMs: max } : {};
      expect(() => mergeBreakerSettings(null, { ...highBase, [key]: max }), `${key} = ${max}`).not.toThrow();
    }
  });

  it("refuses a setting outside its range, a fraction where a whole number is needed, and anything not a finite number", () => {
    const bad: [keyof BreakerSettings, unknown][] = [
      ["failureRate", 0],
      ["failureRate", -0.1],
      ["failureRate", 1.01],
      ["failureRate", Number.NaN],
      ["failureRate", "0.5"],
      ["minCalls", 0],
      ["minCalls", 1_000_001],
      ["minCalls", 2.5],
      ["windowMs", 999],
      ["windowMs", 24 * 60 * 60 * 1000 + 1],
      ["cooldownMs", 999],
      ["cooldownMs", Number.POSITIVE_INFINITY],
      ["maxCooldownMs", 24 * 60 * 60 * 1000 + 1],
      ["probes", 0],
      ["probes", 101],
      ["probes", null],
    ];
    for (const [key, value] of bad) {
      expect(() => mergeBreakerSettings(null, { [key]: value }), `${key} = ${String(value)}`).toThrow(ValidationError);
      expect(() => mergeBreakerSettings(null, { [key]: value }), `${key} = ${String(value)}`).toThrow(`breaker.${key} must be`);
    }
  });

  it("refuses a maximum cool-down shorter than the cool-down it starts from", () => {
    expect(() => mergeBreakerSettings(null, { cooldownMs: 60_000, maxCooldownMs: 59_999 })).toThrow("breaker.maxCooldownMs (59999) must be at least breaker.cooldownMs (60000)");
    // Checked on the merged settings: raising the cool-down alone past the current maximum is refused too.
    expect(() => mergeBreakerSettings(DEFAULT_BREAKER, { cooldownMs: DEFAULT_BREAKER.maxCooldownMs + 1 })).toThrow(ValidationError);
    expect(mergeBreakerSettings(null, { cooldownMs: 60_000, maxCooldownMs: 60_000 })).toMatchObject({ cooldownMs: 60_000, maxCooldownMs: 60_000 });
  });

  it("refuses unknown settings and anything that isn't an object", () => {
    expect(() => mergeBreakerSettings(null, { threshold: 0.5 })).toThrow("unknown breaker setting threshold");
    for (const v of [[], "on", 1, true]) expect(() => mergeBreakerSettings(null, v)).toThrow("breaker must be an object of breaker settings, or null");
  });
});

describe("breaker settings in a queue's settings (mergeQueueSettings)", () => {
  const q = defaultQueue("q", T);

  it("a queue has no breaker until one is set; null turns it off", () => {
    expect(q.breaker).toBeNull();
    const on = mergeQueueSettings(q, { breaker: { probes: 1 } }, T + 1);
    expect(on).toEqual({ ...q, breaker: { ...DEFAULT_BREAKER, probes: 1 }, updatedAt: T + 1 });
    expect(mergeQueueSettings(on, { breaker: { minCalls: 5 } }, T + 2).breaker).toEqual({ ...DEFAULT_BREAKER, probes: 1, minCalls: 5 });
    expect(mergeQueueSettings(on, { breaker: null }, T + 2).breaker).toBeNull();
    // Other settings leave it as it is.
    expect(mergeQueueSettings(on, { concurrency: 2 }, T + 2).breaker).toEqual(on.breaker);
  });

  it("an operator's action needs a breaker: refused without one, or together with turning it off", () => {
    expect(() => mergeQueueSettings(q, { breakerControl: "force_open" }, T)).toThrow("queue q has no circuit breaker to force open");
    expect(() => mergeQueueSettings(q, { breakerControl: "reset" }, T)).toThrow("queue q has no circuit breaker to reset");
    const on = mergeQueueSettings(q, { breaker: {} }, T);
    expect(() => mergeQueueSettings(on, { breaker: null, breakerControl: "reset" }, T)).toThrow(ValidationError);
    expect(() => mergeQueueSettings(on, { breakerControl: "close" as never }, T)).toThrow("breakerControl must be one of force_open, reset");
    // Turned on and forced open in one change.
    expect(mergeQueueSettings(q, { breaker: {}, breakerControl: "force_open" }, T).breaker).toEqual(DEFAULT_BREAKER);
  });

  it("an invalid breaker setting refuses the whole change", () => {
    expect(() => mergeQueueSettings(q, { concurrency: 3, breaker: { probes: 0 } }, T)).toThrow(ValidationError);
  });
});

describe("breakerAfterUpdate: what a change of the queue's settings does to the breaker's state", () => {
  const off = defaultQueue("q", T);
  const on = { ...off, breaker: { ...DEFAULT_BREAKER } };
  const open: BreakerState = { ...closedBreaker("q", T - 10), state: "open", openUntil: T + 5, cooldownMs: 15 };

  it("turning it on starts it closed, counting jobs claimed from now on", () => {
    // No event: turning a breaker on opens or closes nothing.
    expect(breakerAfterUpdate(off, on, { breaker: {} }, undefined, T)).toEqual({ kind: "write", state: closedBreaker("q", T), change: null });
    // A queue that had no settings row at all.
    expect(breakerAfterUpdate(undefined, on, { breaker: {} }, undefined, T)).toEqual({ kind: "write", state: closedBreaker("q", T), change: null });
  });

  it("changing the settings of a breaker leaves its state alone, open or not", () => {
    expect(breakerAfterUpdate(on, { ...on, breaker: { ...DEFAULT_BREAKER, probes: 1 } }, { breaker: { probes: 1 } }, open, T)).toEqual({ kind: "keep" });
  });

  it("turning it off deletes its state; if it was holding the queue, that is a close (turned_off)", () => {
    expect(breakerAfterUpdate(on, off, { breaker: null }, open, T)).toEqual({ kind: "delete", change: { kind: "closed", reason: "turned_off" } });
    expect(breakerAfterUpdate(on, off, { breaker: null }, forcedOpenBreaker("q", T), T)).toEqual({ kind: "delete", change: { kind: "closed", reason: "turned_off" } });
    // Closed, or no state stored: nothing to record.
    expect(breakerAfterUpdate(on, off, { breaker: null }, closedBreaker("q", T), T)).toEqual({ kind: "delete", change: null });
    expect(breakerAfterUpdate(on, off, { breaker: null }, undefined, T)).toEqual({ kind: "keep" });
  });

  it("force_open holds it open; reset closes it with an empty window", () => {
    // Open already: forced with no window of its own to report.
    expect(breakerAfterUpdate(on, on, { breakerControl: "force_open" }, open, T)).toEqual({
      kind: "write",
      state: forcedOpenBreaker("q", T),
      change: { kind: "opened", reason: "forced", failureRate: null, calls: 0, failures: 0, openUntil: null },
    });
    expect(breakerAfterUpdate(on, on, { breakerControl: "reset" }, open, T)).toEqual({ kind: "write", state: closedBreaker("q", T), change: { kind: "closed", reason: "reset" } });
    expect(forcedOpenBreaker("q", T)).toMatchObject({ state: "forced_open", since: T, openUntil: null, calls: 0, failures: 0 });
  });
});

describe("decideBreaker", () => {
  describe("closed: the failure rate over the window", () => {
    it("opens once minCalls outcomes are in the window and failureRate of them failed", () => {
      const h = harness();
      h.many(10, "failure");
      h.many(9, "success");
      expect(h.state).toMatchObject({ state: "closed", calls: 19, failures: 10 });
      h.clock.advance(SECOND);
      h.record("success"); // 20 calls, 10 failures: 0.5
      expect(h.state).toEqual({ ...closedBreaker("q", h.clock.now()), state: "open", openUntil: h.clock.now() + 30_000, cooldownMs: 30_000 });
      expect(h.status()).toBe("open");
    });

    it("stays closed below the failure rate, and below minCalls however high the rate", () => {
      const rate = harness();
      rate.many(9, "failure");
      rate.many(11, "success");
      expect(rate.state).toMatchObject({ state: "closed", calls: 20, failures: 9 });
      const few = harness();
      few.many(19, "failure");
      expect(few.state).toMatchObject({ state: "closed", calls: 19, failures: 19 });
      few.record("failure");
      expect(few.state.state).toBe("open");
    });

    it("forgets outcomes as the window slides: the previous bucket counts for the part of it still in the window", () => {
      const h = harness();
      h.many(18, "failure");
      // Half a window into the next bucket: the 18 count for 9.
      h.clock.advance(60_000 * 1.5);
      h.record("failure");
      expect(h.state).toMatchObject({ state: "closed", windowStart: T + 60_000, calls: 1, failures: 1, prevCalls: 18, prevFailures: 18 });
      expect(breakerWindow(h.state, 60_000, h.clock.now())).toEqual({ calls: 10, failures: 10 });
      // Two windows later nothing is left of them.
      h.clock.advance(2 * 60_000);
      h.many(19, "failure");
      expect(h.state).toMatchObject({ state: "closed", calls: 19, prevCalls: 0 });
    });

    it("a process whose clock is a little behind the window's start counts in the current bucket", () => {
      // The job was claimed at T (by a process whose clock said so); the one finishing it is 50 ms behind.
      const next = decideBreaker(DEFAULT_BREAKER, closedBreaker("q", T), "failure", T, T - 50);
      expect(next).toMatchObject({ windowStart: T, calls: 1, failures: 1, prevCalls: 0 });
    });

    it("doesn't count a job claimed before the period began (before the breaker was turned on, reset or closed)", () => {
      const h = harness();
      expect(h.record("failure", T - 1)).toBe(false);
      expect(h.state).toEqual(closedBreaker("q", T));
      expect(h.record("failure", T)).toBe(true);
    });

    it("doesn't count an outcome without a claim time", () => {
      const h = harness();
      expect(h.record("failure", null)).toBe(false);
    });

    it("a breaker with no state stored (since 0) counts every job", () => {
      const h = harness({ ...DEFAULT_BREAKER, minCalls: 1 }, closedBreaker("q", T, 0));
      h.record("failure", 1);
      expect(h.state.state).toBe("open");
    });
  });

  describe("open: the cool-down", () => {
    it("ignores every outcome of a job claimed before the cool-down ended: it neither extends the cool-down nor counts as a probe", () => {
      const h = harness();
      h.trip();
      const opened = h.state;
      // Jobs that were running when it opened, and a job claimed while it was open, finishing in
      // the cool-down and after it.
      h.clock.advance(10 * SECOND);
      expect(h.record("failure", T - 5 * SECOND)).toBe(false);
      expect(h.record("failure", T + 5 * SECOND)).toBe(false);
      h.coolDown();
      h.clock.advance(SECOND);
      expect(h.record("failure", opened.openUntil! - 1)).toBe(false);
      expect(h.record("success", T)).toBe(false);
      expect(h.state).toBe(opened);
    });

    it("is half-open from openUntil on (worked out from the time, nothing is written)", () => {
      const h = harness();
      h.trip();
      h.clock.advance(30_000 - 1);
      expect(h.status()).toBe("open");
      h.clock.advance(1);
      expect(h.status()).toBe("half_open");
      expect(h.state.state).toBe("open");
    });
  });

  describe("half-open: the probes", () => {
    it("closes once `probes` jobs claimed after the cool-down succeeded, with an empty window and the cool-down back at its start", () => {
      const h = harness();
      h.trip();
      h.coolDown();
      const claimed = h.clock.now();
      h.clock.advance(SECOND);
      h.record("success", claimed);
      h.record("success", claimed);
      expect(h.state).toMatchObject({ state: "open", probeSuccesses: 2 });
      expect(h.status()).toBe("half_open");
      h.record("success", claimed);
      expect(h.state).toEqual(closedBreaker("q", h.clock.now()));
      expect(h.status()).toBe("closed");
    });

    it("a failed probe opens it again for twice the last cool-down, up to maxCooldownMs; closing starts again from cooldownMs", () => {
      const h = harness({ ...DEFAULT_BREAKER, maxCooldownMs: 100_000 });
      h.trip();
      const cooldowns = [h.state.cooldownMs];
      for (let i = 0; i < 4; i++) {
        h.coolDown();
        h.record("failure");
        expect(h.state.state).toBe("open");
        expect(h.state.openUntil).toBe(h.clock.now() + h.state.cooldownMs!);
        cooldowns.push(h.state.cooldownMs);
      }
      expect(cooldowns).toEqual([30_000, 60_000, 100_000, 100_000, 100_000]);
      h.coolDown();
      h.many(3, "success");
      expect(h.state.state).toBe("closed");
      h.trip();
      expect(h.state.cooldownMs).toBe(30_000);
    });

    it("one failed probe is enough, after successes; the probes of the last half-open period don't count after it reopened", () => {
      const h = harness();
      h.trip();
      h.coolDown();
      const firstProbes = h.clock.now();
      h.record("success");
      h.record("success");
      h.record("failure");
      expect(h.state).toMatchObject({ state: "open", cooldownMs: 60_000, probeSuccesses: 0 });
      const reopened = h.state;
      // The third probe of the first half-open period finishes now: claimed before this cool-down ended.
      h.coolDown();
      expect(h.record("success", firstProbes)).toBe(false);
      expect(h.state).toBe(reopened);
    });

    it("a probe that finishes after the breaker closed doesn't count in the closed window", () => {
      const h = harness({ ...DEFAULT_BREAKER, probes: 1, minCalls: 1 });
      h.many(1, "failure");
      h.coolDown();
      const probesClaimed = h.clock.now();
      h.clock.advance(SECOND);
      h.record("success", probesClaimed);
      expect(h.state.state).toBe("closed");
      // A second probe, claimed in the half-open period, fails after it closed: it would trip it at once (minCalls 1).
      h.clock.advance(SECOND);
      expect(h.record("failure", probesClaimed)).toBe(false);
      expect(h.state.state).toBe("closed");
    });

    it("a cool-down never starts shorter than cooldownMs, even if the setting was raised while it was open", () => {
      const h = harness();
      h.trip();
      h.settings = { ...DEFAULT_BREAKER, cooldownMs: 300_000 };
      h.coolDown();
      h.record("failure");
      expect(h.state.cooldownMs).toBe(300_000);
    });

    it("a lower probes setting applies to the next success", () => {
      const h = harness();
      h.trip();
      h.coolDown();
      h.record("success");
      h.settings = { ...DEFAULT_BREAKER, probes: 1 };
      h.record("success");
      expect(h.state.state).toBe("closed");
    });
  });

  describe("forced open", () => {
    it("counts nothing, however long it has been open, until it is reset", () => {
      const h = harness(DEFAULT_BREAKER, forcedOpenBreaker("q", T));
      h.clock.advance(24 * 60 * 60 * 1000);
      for (const outcome of ["success", "failure"] as const) expect(h.record(outcome)).toBe(false);
      expect(h.status()).toBe("forced_open");
    });
  });
});

describe("claimLimit: what a claim may take from a queue", () => {
  const clock = new ManualClock(T);
  const gate = (over: Partial<ClaimGate> = {}): ClaimGate => ({ paused: false, concurrency: 0, breakerProbes: null, breakerState: null, breakerOpenUntil: null, ...over });
  const open = (openUntil: number): Partial<ClaimGate> => ({ breakerProbes: 3, breakerState: "open", breakerOpenUntil: openUntil });

  it("without a breaker: nothing if paused, else its concurrency limit (0: none)", () => {
    expect(claimLimit(gate(), clock.now())).toBe(0);
    expect(claimLimit(gate({ concurrency: 4 }), clock.now())).toBe(4);
    expect(claimLimit(gate({ paused: true, concurrency: 4 }), clock.now())).toBeNull();
    // The state columns are ignored without a breaker.
    expect(claimLimit(gate({ breakerState: "forced_open" }), clock.now())).toBe(0);
  });

  it("closed (or no state stored yet): as without a breaker", () => {
    expect(claimLimit(gate({ breakerProbes: 3, breakerState: "closed", concurrency: 5 }), clock.now())).toBe(5);
    expect(claimLimit(gate({ breakerProbes: 3 }), clock.now())).toBe(0);
  });

  it("open: nothing until the cool-down has passed; then half-open, `probes` at once, or the concurrency limit if lower", () => {
    const until = clock.now() + 30_000;
    expect(claimLimit(gate(open(until)), clock.now())).toBeNull();
    clock.advance(29_999);
    expect(claimLimit(gate(open(until)), clock.now())).toBeNull();
    clock.advance(1);
    expect(claimLimit(gate(open(until)), clock.now())).toBe(3);
    expect(claimLimit(gate({ ...open(until), concurrency: 10 }), clock.now())).toBe(3);
    expect(claimLimit(gate({ ...open(until), concurrency: 2 }), clock.now())).toBe(2);
    expect(claimLimit(gate({ ...open(until), paused: true }), clock.now())).toBeNull();
  });

  it("forced open: nothing, however long it has been", () => {
    clock.advance(365 * 24 * 60 * 60 * 1000);
    expect(claimLimit(gate({ breakerProbes: 3, breakerState: "forced_open" }), clock.now())).toBeNull();
  });
});
