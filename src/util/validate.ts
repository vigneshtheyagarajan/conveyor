import { ValidationError } from "../core/errors.js";
import { MAX_FILTER_TAGS, MAX_TAG_LENGTH, MAX_TAGS, TAG_PATTERN } from "../core/types.js";

export type Obj = Record<string, unknown>;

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

/** Longest concurrency key, in UTF-16 code units (string length), like a unique key. */
export const MAX_CONCURRENCY_KEY_LENGTH = 256;

/**
 * Throws a ValidationError unless `key` is a valid concurrency key: a string of 1 to
 * MAX_CONCURRENCY_KEY_LENGTH characters without NUL (PostgreSQL can't store NUL in text, so no
 * backend accepts it).
 */
export function checkConcurrencyKey(key: unknown, name = "concurrencyKey"): string {
  if (typeof key !== "string") throw new ValidationError(`${name} must be a string`);
  if (key.length === 0 || key.length > MAX_CONCURRENCY_KEY_LENGTH) throw new ValidationError(`${name} must be 1-${MAX_CONCURRENCY_KEY_LENGTH} characters`);
  if (key.includes("\0")) throw new ValidationError(`${name} must not contain NUL characters`);
  return key;
}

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

/**
 * A label (WorkerRecord.labels, Job.requiredLabels): lower case letters, digits and `_ . : = -`,
 * starting with a letter or digit, at most 63 characters. Lower case only, so that "GPU" and "gpu"
 * can't be two labels that silently never match.
 */
export const LABEL_PATTERN = /^[a-z0-9][a-z0-9_.:=-]{0,62}$/;

/** LABEL_PATTERN in words, for error messages. */
export const LABEL_RULE = "use 1-63 lower case letters, digits and _ . : = - (starting with a letter or digit)";

/** The most labels a worker may offer, or a job require. */
export const MAX_LABELS = 32;

/** The longest worker id the registry accepts (as POST /v1/leases). */
export const MAX_WORKER_ID = 200;

/**
 * A list of labels, checked (an array of at most `max` valid labels, MAX_LABELS by default) and
 * in the one form they are stored in: sorted, duplicates dropped. (A job's count is a tenant
 * quota instead: maxLabelsPerJob.)
 */
export function normalizeLabels(value: unknown, what = "labels", max = MAX_LABELS): string[] {
  if (!Array.isArray(value)) throw new ValidationError(`${what} must be an array of labels`);
  for (const l of value) {
    if (typeof l !== "string" || !LABEL_PATTERN.test(l)) {
      throw new ValidationError(`invalid label ${JSON.stringify(l)} in ${what}: ${LABEL_RULE}`);
    }
  }
  const labels = [...new Set(value as string[])].sort();
  if (labels.length > max) throw new ValidationError(`${what} can have at most ${max} labels, got ${labels.length}`);
  return labels;
}

/** Throws a ValidationError for a worker id the registry can't hold: 1 to MAX_WORKER_ID characters, no NUL. */
export function checkRegistryWorkerId(id: unknown): string {
  if (typeof id !== "string" || id.length === 0) throw new ValidationError("worker id must be a non-empty string");
  if (id.length > MAX_WORKER_ID) throw new ValidationError(`worker id must be at most ${MAX_WORKER_ID} characters`);
  // PostgreSQL can't store NUL in text, so no backend accepts it.
  if (id.includes("\0")) throw new ValidationError("worker id must not contain NUL characters");
  return id;
}
