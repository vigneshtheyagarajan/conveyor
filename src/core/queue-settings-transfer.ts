// A tenant's fairness settings, exported to a file and imported into a tenant (the same or another,
// on the same or another database): `conveyor queues-export` / `queues-import`, and
// Conveyor.exportQueueSettings() / importQueueSettings(). docs/fairness.md, "Moving settings".
//
// Only configuration travels: each queue's rate limit, its per-group limits and its aging. Never
// runtime state: no token bucket, no group turn, no count of running jobs. (The whole-database
// `conveyor export` / `import` copies the same columns with every other row, and leaves the
// runtime tables out too.)
//
// An import is checked as a whole before anything is written: an unknown field, a value the API
// would refuse, or a queue listed twice refuses the file with a message that names the place, and
// changes nothing. Then every queue is written in one transaction (TenantStore.updateQueues), with
// one queue.update audit entry per queue that records what changed, old and new.
import { ValidationError } from "./errors.js";
import type { AuditChanges, QueueSettings } from "./types.js";
import type { QueuePatch } from "../storage/store.js";
import { NAME_PATTERN } from "../util/validate.js";

export const SETTINGS_FORMAT = "conveyor-queue-settings";
export const SETTINGS_VERSION = 1;
/** Most queues one file may carry. */
export const MAX_SETTINGS_QUEUES = 1000;

/** The settings an export carries, for every queue: 0 means unset (no limit, no aging). */
export const FAIRNESS_SETTINGS = ["rateLimitMax", "rateLimitIntervalMs", "groupConcurrency", "groupRateLimitMax", "groupRateLimitIntervalMs", "agingMs"] as const;
export type FairnessSetting = (typeof FAIRNESS_SETTINGS)[number];

export type ExportedQueue = { name: string } & Record<FairnessSetting, number>;

export interface QueueSettingsExport {
  format: typeof SETTINGS_FORMAT;
  version: number;
  /** The tenant it was exported from (an import may go into any tenant). */
  tenant: string;
  exportedAt: string;
  queues: ExportedQueue[];
}

/** What an import did to one queue. */
export interface ImportedQueue {
  name: string;
  /** The queue had no settings stored before. */
  created: boolean;
  /** Each setting the import changed, old and new (null: unset). */
  changes: AuditChanges;
  /** The changed settings that had a value before (the import replaced it). */
  overwrote: FairnessSetting[];
}

export interface QueueSettingsImportResult {
  tenant: string;
  queues: ImportedQueue[];
}

/** The export of a tenant's queues' settings. */
export function settingsExport(tenant: string, queues: QueueSettings[], now: number): QueueSettingsExport {
  return {
    format: SETTINGS_FORMAT,
    version: SETTINGS_VERSION,
    tenant,
    exportedAt: new Date(now).toISOString(),
    queues: queues.map((q) => ({ name: q.name, ...Object.fromEntries(FAIRNESS_SETTINGS.map((k) => [k, q[k] ?? 0])) }) as ExportedQueue),
  };
}

const TOP_LEVEL = ["format", "version", "tenant", "exportedAt", "queues"];

/**
 * The updates an import file asks for, checked with the API's rules (PUT /v1/queues/:name): every
 * setting a non-negative whole number, a queue name as everywhere. A field left out of a queue is
 * left as it is. Whether the settings fit together (a rate limit needs its interval) is checked
 * against the queue's current settings when they are written, in the same transaction.
 */
export function parseSettingsImport(doc: unknown): { name: string; patch: QueuePatch }[] {
  if (doc === null || typeof doc !== "object" || Array.isArray(doc)) throw new ValidationError("the settings file must be a JSON object");
  const o = doc as Record<string, unknown>;
  for (const key of Object.keys(o)) if (!TOP_LEVEL.includes(key)) throw new ValidationError(`unknown field "${key}": a settings file has ${TOP_LEVEL.join(", ")}`);
  if (o.format !== SETTINGS_FORMAT) throw new ValidationError(`not a queue settings export: format must be "${SETTINGS_FORMAT}" (conveyor queues-export writes one)`);
  if (o.version !== SETTINGS_VERSION) throw new ValidationError(`settings file version ${JSON.stringify(o.version)} is not supported (this release reads version ${SETTINGS_VERSION})`);
  // Informational (the tenant it came from, when): not used, but checked like every field.
  for (const key of ["tenant", "exportedAt"]) {
    if (o[key] !== undefined && typeof o[key] !== "string") throw new ValidationError(`${key} must be a string, got ${JSON.stringify(o[key])}`);
  }
  if (!Array.isArray(o.queues)) throw new ValidationError("queues must be an array");
  if (o.queues.length > MAX_SETTINGS_QUEUES) throw new ValidationError(`a settings file can carry at most ${MAX_SETTINGS_QUEUES} queues, got ${o.queues.length}`);
  const seen = new Set<string>();
  return o.queues.map((raw, i) => {
    const at = `queues[${i}]`;
    if (raw === null || typeof raw !== "object" || Array.isArray(raw)) throw new ValidationError(`${at} must be an object`);
    const q = raw as Record<string, unknown>;
    if (typeof q.name !== "string" || !NAME_PATTERN.test(q.name)) throw new ValidationError(`${at}.name must be a queue name (1-128 letters, digits and _.:- starting with a letter or digit)`);
    const where = `${at} (${q.name})`;
    if (seen.has(q.name)) throw new ValidationError(`${where}: queue ${q.name} is listed twice`);
    seen.add(q.name);
    const patch: QueuePatch = {};
    for (const [key, value] of Object.entries(q)) {
      if (key === "name") continue;
      if (!(FAIRNESS_SETTINGS as readonly string[]).includes(key)) throw new ValidationError(`${where}: unknown field "${key}": a queue has name, ${FAIRNESS_SETTINGS.join(", ")}`);
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw new ValidationError(`${where}: ${key} must be a non-negative integer, got ${JSON.stringify(value)}`);
      patch[key as FairnessSetting] = value;
    }
    return { name: q.name, patch };
  });
}

/** What an import changed in one queue, from its settings before and after. */
export function importedQueue(name: string, before: QueueSettings | undefined, after: QueueSettings, patch: QueuePatch): ImportedQueue {
  const changes: AuditChanges = {};
  const overwrote: FairnessSetting[] = [];
  for (const key of FAIRNESS_SETTINGS) {
    if (!(key in patch)) continue;
    const was = before?.[key] ?? null;
    const is = after[key] ?? null;
    // 0 and unset are the same for the rate limit's columns (never absent) and the others (absent when 0).
    const norm = (v: number | null) => (v === 0 ? null : v);
    if (norm(was) === norm(is)) continue;
    changes[key] = { from: norm(was), to: norm(is) };
    if (norm(was) !== null) overwrote.push(key);
  }
  return { name, created: before === undefined, changes, overwrote };
}
