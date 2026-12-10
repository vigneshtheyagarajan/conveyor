// A queue's circuit breaker: its defaults, the limits of its settings, and their validation.
// How it decides is decideBreaker in src/storage/shared.ts; the design is docs/circuit-breaker.md.
import { ValidationError } from "./errors.js";
import type { BreakerSettings } from "./types.js";
import { shown } from "../util/text.js";

/**
 * The most queues with a circuit breaker a tenant may have, unless the configuration says otherwise
 * (breakerMaxQueues, CONVEYOR_BREAKER_MAX_QUEUES). One more is refused (ConflictError, 409).
 */
export const DEFAULT_BREAKER_MAX_QUEUES = 1000;
/** What breakerMaxQueues accepts. */
export const BREAKER_MAX_QUEUES_RANGE = { min: 1, max: 1_000_000 } as const;

/** The settings a breaker gets for every one not given when it is turned on. */
export const DEFAULT_BREAKER: Readonly<BreakerSettings> = Object.freeze({
  failureRate: 0.5,
  minCalls: 20,
  windowMs: 60_000,
  cooldownMs: 30_000,
  maxCooldownMs: 10 * 60_000,
  probes: 3,
});

const DAY_MS = 24 * 60 * 60 * 1000;

/**
 * What each setting accepts. Every one but failureRate is a whole number in [min, max] (stored in
 * integer columns); failureRate is any number in (0, 1]. The times are at least a second (a shorter
 * window or cool-down would make the breaker flap on noise) and at most a day (an operator who
 * wants a queue held for longer forces it open, or pauses it). maxCooldownMs must also be at least
 * cooldownMs.
 */
export const BREAKER_LIMITS = Object.freeze({
  failureRate: { min: 0, max: 1, minExclusive: true, integer: false },
  minCalls: { min: 1, max: 1_000_000, minExclusive: false, integer: true },
  windowMs: { min: 1_000, max: DAY_MS, minExclusive: false, integer: true },
  cooldownMs: { min: 1_000, max: DAY_MS, minExclusive: false, integer: true },
  maxCooldownMs: { min: 1_000, max: DAY_MS, minExclusive: false, integer: true },
  probes: { min: 1, max: 100, minExclusive: false, integer: true },
} satisfies Record<keyof BreakerSettings, { min: number; max: number; minExclusive: boolean; integer: boolean }>);

export const BREAKER_KEYS = Object.keys(BREAKER_LIMITS) as (keyof BreakerSettings)[];

/**
 * A breaker's settings: `patch` over `current` (the breaker's settings, or DEFAULT_BREAKER for a
 * queue that has none yet), checked. Undefined fields are left as they are; unknown fields are
 * refused. Throws a ValidationError naming the setting.
 */
export function mergeBreakerSettings(current: BreakerSettings | null, patch: unknown): BreakerSettings {
  if (typeof patch !== "object" || patch === null || Array.isArray(patch)) {
    throw new ValidationError("breaker must be an object of breaker settings, or null to turn the breaker off");
  }
  for (const key of Object.keys(patch)) {
    if (!(BREAKER_KEYS as string[]).includes(key)) throw new ValidationError(`unknown breaker setting ${shown(key)}`);
  }
  const given = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
  const next = { ...(current ?? DEFAULT_BREAKER), ...given } as BreakerSettings;
  checkBreakerSettings(next);
  return next;
}

/** Throws a ValidationError unless every setting is within BREAKER_LIMITS. */
export function checkBreakerSettings(s: BreakerSettings): void {
  for (const key of BREAKER_KEYS) {
    const { min, max, minExclusive, integer } = BREAKER_LIMITS[key];
    const v = s[key];
    const ok = typeof v === "number" && Number.isFinite(v) && (integer ? Number.isSafeInteger(v) : true) && (minExclusive ? v > min : v >= min) && v <= max;
    if (!ok) {
      const range = minExclusive ? `greater than ${min} and at most ${max}` : `from ${min} to ${max}`;
      throw new ValidationError(`breaker.${key} must be ${integer ? "an integer" : "a number"} ${range}, got ${shown(v)}`);
    }
  }
  if (s.maxCooldownMs < s.cooldownMs) {
    throw new ValidationError(`breaker.maxCooldownMs (${s.maxCooldownMs}) must be at least breaker.cooldownMs (${s.cooldownMs})`);
  }
}
