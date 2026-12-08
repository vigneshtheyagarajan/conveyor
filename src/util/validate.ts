import { ValidationError } from "../core/errors.js";
import { MAX_FILTER_TAGS, MAX_TAG_LENGTH, MAX_TAGS, TAG_PATTERN } from "../core/types.js";

type Obj = Record<string, unknown>;

export function asObject(value: unknown, name = "body"): Obj {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new ValidationError(`${name} must be an object`);
  }
  return value as Obj;
}

export function str(o: Obj, key: string, opts: { required?: boolean; max?: number; pattern?: RegExp } = {}): string | undefined {
  const v = o[key];
  if (v === undefined || v === null) {
    if (opts.required) throw new ValidationError(`${key} is required`);
    return undefined;
  }
  if (typeof v !== "string") throw new ValidationError(`${key} must be a string`);
  if (opts.required && v.length === 0) throw new ValidationError(`${key} must not be empty`);
  if (opts.max !== undefined && v.length > opts.max) {
    throw new ValidationError(`${key} must be at most ${opts.max} characters`);
  }
  if (opts.pattern && !opts.pattern.test(v)) throw new ValidationError(`${key} has an invalid format`);
  return v;
}

export function int(o: Obj, key: string, opts: { required?: boolean; min?: number; max?: number } = {}): number | undefined {
  const v = o[key];
  if (v === undefined || v === null) {
    if (opts.required) throw new ValidationError(`${key} is required`);
    return undefined;
  }
  if (typeof v !== "number" || !Number.isInteger(v)) throw new ValidationError(`${key} must be an integer`);
  if (opts.min !== undefined && v < opts.min) throw new ValidationError(`${key} must be >= ${opts.min}`);
  if (opts.max !== undefined && v > opts.max) throw new ValidationError(`${key} must be <= ${opts.max}`);
  return v;
}

export function bool(o: Obj, key: string): boolean | undefined {
  const v = o[key];
  if (v === undefined || v === null) return undefined;
  if (typeof v !== "boolean") throw new ValidationError(`${key} must be a boolean`);
  return v;
}

export function strArray(o: Obj, key: string): string[] | undefined {
  const v = o[key];
  if (v === undefined || v === null) return undefined;
  if (!Array.isArray(v) || v.some((x) => typeof x !== "string")) {
    throw new ValidationError(`${key} must be an array of strings`);
  }
  return v as string[];
}

export const NAME_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/;

/** The most queues one claim (POST /v1/leases, Broker.claim, a Worker) may name. */
export const MAX_CLAIM_QUEUES = 100;

/**
 * The queues of a claim, checked: 1 to MAX_CLAIM_QUEUES valid queue names, duplicates dropped.
 * Each named queue costs a settings read and a lock, so an unbounded list is a denial of service.
 */
export function claimQueues(queues: unknown): string[] {
  if (!Array.isArray(queues) || queues.length === 0) throw new ValidationError("queues must be a non-empty array of queue names");
  if (queues.length > MAX_CLAIM_QUEUES) throw new ValidationError(`queues can list at most ${MAX_CLAIM_QUEUES} queues, got ${queues.length}`);
  for (const q of queues) {
    if (typeof q !== "string" || !NAME_PATTERN.test(q)) throw new ValidationError(`invalid queue name ${JSON.stringify(q)}`);
  }
  return [...new Set(queues as string[])];
}

/** One tag, checked: a string of 1-MAX_TAG_LENGTH characters matching TAG_PATTERN. */
function checkTag(tag: unknown): string {
  if (typeof tag !== "string") throw new ValidationError("tags must be an array of strings");
  if (tag.length === 0 || tag.length > MAX_TAG_LENGTH) throw new ValidationError(`each tag must be 1-${MAX_TAG_LENGTH} characters, got ${tag.length}`);
  if (!TAG_PATTERN.test(tag)) throw new ValidationError(`invalid tag ${JSON.stringify(tag)}: use A-Z a-z 0-9 _ . : -, starting with a letter or digit`);
  return tag;
}

/** Each tag of `raw` checked, repeats dropped (the first is kept), at most `max` of them. */
function distinctTags(raw: unknown, max: number, tooMany: string): string[] {
  if (raw === undefined || raw === null) return [];
  if (!Array.isArray(raw)) throw new ValidationError("tags must be an array of strings");
  const tags: string[] = [];
  for (const tag of raw) {
    if (tags.includes(checkTag(tag))) continue;
    tags.push(tag as string);
    if (tags.length > max) throw new ValidationError(tooMany);
  }
  return tags;
}

/**
 * A job's tags as stored: each one checked (1-MAX_TAG_LENGTH characters of TAG_PATTERN), repeats
 * dropped (the first is kept, in the order given), at most MAX_TAGS. Undefined or null: no tags.
 * Tags are matched exactly, so nothing is trimmed or case-folded. See docs/tags.md.
 */
export function jobTags(raw: unknown): string[] {
  return distinctTags(raw, MAX_TAGS, `a job can have at most ${MAX_TAGS} tags`);
}

/**
 * The tags of a job filter: checked like a job's (a tag no job can have is an error, not an empty
 * result), repeats dropped, at most MAX_FILTER_TAGS. Undefined, null or empty: no tag condition.
 */
export function filterTags(raw: unknown): string[] {
  return distinctTags(raw, MAX_FILTER_TAGS, `a tag filter can name at most ${MAX_FILTER_TAGS} tags`);
}

/**
 * Tags given as a comma list (a query parameter, a CLI flag): undefined, null or "" means none
 * given; otherwise every piece between commas is a tag, as it is. Nothing is trimmed and no empty
 * piece is dropped, so `a, b` and `a,,b` are refused by the tag rules exactly as the same tags in
 * a JSON array would be: every path accepts the same tags (docs/tags.md, "Abuse and limits").
 */
export function commaTags(raw: string | null | undefined): string[] | undefined {
  return raw === undefined || raw === null || raw === "" ? undefined : raw.split(",");
}

/**
 * A time given as ISO-8601 text (an HTTP filter, a CLI flag), as ms since the epoch; undefined,
 * null: not given. Refused (ValidationError, naming `name`): text that doesn't start with a
 * date, that Date.parse can't read, or a time before 1970.
 */
export function isoTime(raw: string | null | undefined, name: string): number | undefined {
  if (raw === null || raw === undefined) return undefined;
  const ms = Date.parse(raw);
  if (!/^\d{4}-\d\d-\d\d/.test(raw) || Number.isNaN(ms)) throw new ValidationError(`${name} must be an ISO-8601 timestamp`);
  if (ms < 0) throw new ValidationError(`${name} must not be before 1970-01-01T00:00:00.000Z`);
  return ms;
}

/**
 * The size of a value as stored (bytes of its JSON), checked against `limit`. A value that can't
 * be written as JSON (nested too deeply, a BigInt, a cycle) is a ValidationError too, not a crash.
 */
export function checkJsonSize(value: unknown, what: string, limit: number): number {
  let json: string | undefined;
  try {
    json = JSON.stringify(value ?? null);
  } catch (err) {
    throw new ValidationError(`${what} can't be stored as JSON: ${err instanceof RangeError ? "nested too deeply" : (err as Error).message}`);
  }
  const size = Buffer.byteLength(json ?? "null");
  if (size > limit) throw new ValidationError(`${what} is ${size} bytes; limit is ${limit}`);
  return size;
}
