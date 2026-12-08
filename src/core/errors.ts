export class ConveyorError extends Error {
  readonly code: string;
  constructor(code: string, message: string) {
    super(message);
    this.code = code;
    this.name = new.target.name;
  }

  /** Fields the API adds to the error body next to code and message. */
  details(): Record<string, unknown> {
    return {};
  }
}

export class ValidationError extends ConveyorError {
  constructor(message: string) {
    super("validation_error", message);
  }
}

export class NotFoundError extends ConveyorError {
  constructor(message: string) {
    super("not_found", message);
  }
}

export class ConflictError extends ConveyorError {
  constructor(message: string) {
    super("conflict", message);
  }
}

export class LeaseLostError extends ConveyorError {
  constructor(jobId: string) {
    super("lease_lost", `lease for job ${jobId} is no longer held`);
  }
}

export class UnauthorizedError extends ConveyorError {
  constructor(message = "missing or invalid API token") {
    super("unauthorized", message);
  }
}

export class ForbiddenError extends ConveyorError {
  constructor(message = "token does not have the required scope") {
    super("forbidden", message);
  }
}

export class QueuePausedError extends ConveyorError {
  constructor(queue: string) {
    super("queue_paused", `queue ${queue} is paused`);
  }
}

/** The server can't take this request now (e.g. too many event streams); try again later. */
export class UnavailableError extends ConveyorError {
  constructor(message: string) {
    super("unavailable", message);
  }
}

/**
 * Too many requests of one kind from one tenant to this process (the job log read and append
 * limits): nothing was done. The API answers 429 with `Retry-After` (whole seconds) and
 * `retryAfterMs` in the body.
 */
export class RateLimitedError extends ConveyorError {
  constructor(
    readonly limit: string,
    readonly perSecond: number,
    readonly retryAfterMs: number,
  ) {
    super("rate_limited", `too many requests: ${limit} is ${perSecond} a second per tenant; try again in ${retryAfterMs} ms`);
  }

  override details(): Record<string, unknown> {
    return { limit: this.limit, perSecond: this.perSecond, retryAfterMs: this.retryAfterMs };
  }
}

/** Thrown by job handlers to fail a job without retrying it. */
export class UnrecoverableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "UnrecoverableError";
  }
}

/**
 * The tenant doesn't exist, or is suspended: nothing is read or written for it. Thrown by a
 * tenant's view of the store before any of its SQL runs, and by Conveyor.forTenant().
 */
export class TenantUnavailableError extends ConveyorError {
  constructor(
    readonly tenantId: string,
    readonly reason: "not_found" | "suspended",
  ) {
    super("tenant_unavailable", reason === "not_found" ? `tenant ${tenantId} does not exist` : `tenant ${tenantId} is suspended`);
  }
}

/**
 * The tenant has reached one of its quotas (see TenantQuotas): nothing was written. The API
 * answers 429 with the quota's name and limit.
 */
export class QuotaExceededError extends ConveyorError {
  constructor(
    readonly quota: string,
    readonly limit: number,
  ) {
    super("quota_exceeded", `quota ${quota} (${limit}) reached`);
  }

  override details(): Record<string, unknown> {
    return { quota: this.quota, limit: this.limit };
  }
}

/**
 * A limit on what one caller may make Conveyor do was reached (a rate, or a count that a setting
 * or a constant bounds): nothing was done. The API answers 429 with the limit's name and value,
 * and, for a rate, a Retry-After header.
 */
export class LimitExceededError extends ConveyorError {
  constructor(
    /** The setting or constant that sets it (e.g. bulkMaxCallsPerMinute). */
    readonly limit: string,
    readonly max: number,
    message: string,
    /** For a rate: how long until a call would be let through. */
    readonly retryAfterMs?: number,
  ) {
    super("limit_exceeded", message);
  }

  override details(): Record<string, unknown> {
    return { limit: this.limit, max: this.max, ...(this.retryAfterMs !== undefined ? { retryAfterMs: this.retryAfterMs } : {}) };
  }
}
