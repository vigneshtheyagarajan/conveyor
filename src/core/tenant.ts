// Tenants: every job, queue, schedule, webhook, flow verdict and API token belongs to exactly one.
//
// A TenantId is a string that has been checked against TENANT_ID_PATTERN. It is branded, so a
// plain string (a queue name, a job id, something from a request) can't be passed where a tenant
// is expected without going through tenantId(), and the store's tenant views (TenantStore) can
// only be made from one.
import { ValidationError } from "./errors.js";

declare const brand: unique symbol;
export type TenantId = string & { readonly [brand]: "TenantId" };

/** Lowercase letters, digits, "_" and "-", starting with a letter or digit, at most 63 characters. */
export const TENANT_ID_PATTERN = /^[a-z0-9][a-z0-9_-]{0,62}$/;

/** A tenant id, checked. Throws a ValidationError for anything else. */
export function tenantId(raw: string): TenantId {
  if (typeof raw !== "string" || !TENANT_ID_PATTERN.test(raw)) {
    throw new ValidationError(`invalid tenant id ${JSON.stringify(raw)}: use 1-63 of a-z, 0-9, "_" and "-", starting with a letter or digit`);
  }
  return raw as TenantId;
}

export function isTenantId(raw: unknown): raw is TenantId {
  return typeof raw === "string" && TENANT_ID_PATTERN.test(raw);
}

/** The tenant every row written before tenants existed belongs to, and the one used when none is given. */
export const DEFAULT_TENANT: TenantId = tenantId("default");

export type TenantStatus = "active" | "suspended";

export interface Tenant {
  id: TenantId;
  name: string;
  status: TenantStatus;
  createdAt: number;
  updatedAt: number;
  /** The tenant's limits; null for one that isn't set (unlimited). */
  quotas: TenantQuotas;
  /** The tenant's own job log caps; null for one that isn't set (the server's setting applies). */
  jobLogCaps: TenantJobLogCaps;
}

/** A tenant to create: quotas not given are unlimited, job log caps not given are the server's. */
export type NewTenant = Omit<Tenant, "quotas" | "jobLogCaps"> & { quotas?: Partial<TenantQuotas>; jobLogCaps?: Partial<TenantJobLogCaps> };

/**
 * A tenant's own job log caps, in bytes (docs/job-logs.md, "Per-tenant caps"). null: the server's
 * setting (CONVEYOR_JOB_LOG_MAX_*_BYTES). Read by the statement that stores each line.
 */
export interface TenantJobLogCaps {
  lineBytes: number | null;
  attemptBytes: number | null;
  jobBytes: number | null;
  tenantBytes: number | null;
}

export type JobLogCapName = keyof TenantJobLogCaps;
/** In the order each must be at least the one before it. */
export const JOB_LOG_CAP_NAMES: JobLogCapName[] = ["lineBytes", "attemptBytes", "jobBytes", "tenantBytes"];
export const NO_JOB_LOG_CAPS: TenantJobLogCaps = { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: null };

/**
 * A tenant's limits (null: unlimited). Checked in the transaction of the write they limit, so
 * concurrent writes can't both take the last slot.
 */
export interface TenantQuotas {
  /** Jobs blocked, delayed, waiting or active: enqueued, fired by a schedule, or retried. */
  maxUnfinishedJobs: number | null;
  maxSchedules: number | null;
  maxWebhooks: number | null;
  /** Usable API tokens (not revoked, not expired). A rotation replaces a token and isn't counted as a new one. */
  maxTokens: number | null;
  /** Jobs created (enqueued or fired by a schedule) in the last 60 seconds. */
  maxEnqueuePerMinute: number | null;
  /**
   * Batches not finished (open or running). Null: the deployment's default applies
   * (defaultMaxOpenBatches; 0 there is unlimited). A batch reopened by a retry isn't refused.
   */
  maxOpenBatches: number | null;
  /**
   * Jobs in one batch (every job ever added to it; its callback job isn't one, and is never
   * refused). Null: the deployment's default applies (defaultMaxJobsPerBatch; 0 there is unlimited).
   */
  maxJobsPerBatch: number | null;
  /**
   * Registered workers that are active or draining. Null: the deployment's default
   * (config.maxWorkers, 0 there for none). A worker that is already active or draining and
   * registers again takes no new slot, and is never refused.
   */
  maxWorkers: number | null;
  /**
   * How many labels a job may require (0 to MAX_LABELS). Null: the deployment's default
   * (config.maxLabelsPerJob, MAX_LABELS unless set lower).
   */
  maxLabelsPerJob: number | null;
}

export type QuotaName = keyof TenantQuotas;
export const QUOTA_NAMES: QuotaName[] = ["maxUnfinishedJobs", "maxSchedules", "maxWebhooks", "maxTokens", "maxEnqueuePerMinute", "maxOpenBatches", "maxJobsPerBatch", "maxWorkers", "maxLabelsPerJob"];
export const NO_QUOTAS: TenantQuotas = {
  maxUnfinishedJobs: null,
  maxSchedules: null,
  maxWebhooks: null,
  maxTokens: null,
  maxEnqueuePerMinute: null,
  maxOpenBatches: null,
  maxJobsPerBatch: null,
  maxWorkers: null,
  maxLabelsPerJob: null,
};

/** The quotas that have a deployment-wide default, used while a tenant sets none of its own. */
export type DefaultedQuota = "maxOpenBatches" | "maxJobsPerBatch" | "maxWorkers" | "maxLabelsPerJob";
export const DEFAULTED_QUOTAS: DefaultedQuota[] = ["maxOpenBatches", "maxJobsPerBatch", "maxWorkers", "maxLabelsPerJob"];
/** The defaults of the defaulted quotas: a limit, or null (unlimited). */
export type QuotaDefaults = Partial<Record<DefaultedQuota, number | null>>;

/** A tenant's quotas as they apply: its own value, or (a defaulted quota it doesn't set) the default. */
export function effectiveQuotas(q: TenantQuotas, defaults: QuotaDefaults = {}): TenantQuotas {
  const out = { ...q };
  for (const name of DEFAULTED_QUOTAS) if (out[name] === null) out[name] = defaults[name] ?? null;
  return out;
}

/** A tenant's counts against its quotas (see TenantStore.usage). */
export interface TenantUsage {
  unfinishedJobs: number;
  schedules: number;
  webhooks: number;
  tokens: number;
  enqueuesLastMinute: number;
  /** Batches open or running (against maxOpenBatches). */
  openBatches: number;
  /** The most jobs in one of them (against maxJobsPerBatch); 0 if none. */
  largestOpenBatch: number;
  /** Registered workers that are active or draining (maxWorkers). */
  workers: number;
  /**
   * Jobs that expired (not open: they count toward no quota). Present only when there are some, so
   * a tenant that doesn't use deadlines sees the usage it always has.
   */
  expiredJobs?: number;
  /** Waiting and delayed jobs with a deadline: the ones that can still expire. Present only when there are some. */
  jobsWithDeadline?: number;
  /**
   * The deadline counts are counted up to USAGE_COUNT_CAP (1000), so that the usage view reads a
   * bounded number of index entries however many such jobs there are: present (true) when one of
   * them reached it, and then means "at least 1000".
   */
  deadlineCountsCapped?: true;
}

/** The most expired jobs, and jobs with a deadline, the usage view counts (see TenantUsage.deadlineCountsCapped). */
export const USAGE_COUNT_CAP = 1000;
