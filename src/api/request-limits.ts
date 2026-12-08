// Per-tenant request rates of one API process, for the routes whose cost is not otherwise bounded
// per tenant: reading job logs (each read is a page of up to jobLogPageMaxBytes) and appending
// them over HTTP (each append is a transaction holding the job's row and the tenant's log
// counter). A token bucket per tenant and kind, in this process's memory: with several API
// processes, a tenant gets each one's rate.
import { RateLimitedError } from "../core/errors.js";
import { TokenBucket } from "../ratelimit/token-bucket.js";
import type { Clock } from "../util/clock.js";

export class RequestLimit {
  private readonly bucket: TokenBucket;

  constructor(
    /** What is limited, as the 429's body names it (e.g. "jobLogReadsPerSecond"). */
    readonly name: string,
    readonly perSecond: number,
    clock: Clock,
  ) {
    // A second's worth of requests at once, refilled evenly over the second.
    this.bucket = new TokenBucket(perSecond, 1000, clock);
  }

  /** Take one request, or throw a RateLimitedError (429, Retry-After) and take nothing. */
  take(): void {
    if (!this.bucket.tryTake()) throw new RateLimitedError(this.name, this.perSecond, Math.max(1, this.bucket.msUntilAvailable()));
  }
}

/** A tenant's request limits in one API process. */
export interface TenantRequestLimits {
  logReads: RequestLimit;
  logAppends: RequestLimit;
}

export function tenantRequestLimits(config: { jobLogReadsPerSecond: number; jobLogAppendsPerSecond: number }, clock: Clock): TenantRequestLimits {
  return {
    logReads: new RequestLimit("jobLogReadsPerSecond", config.jobLogReadsPerSecond, clock),
    logAppends: new RequestLimit("jobLogAppendsPerSecond", config.jobLogAppendsPerSecond, clock),
  };
}
