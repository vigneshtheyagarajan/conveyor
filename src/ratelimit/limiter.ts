import type { QueueSettings } from "../core/types.js";
import type { TenantId } from "../core/tenant.js";
import type { Clock } from "../util/clock.js";
import { systemClock } from "../util/clock.js";
import { TokenBucket } from "./token-bucket.js";

/**
 * Rate limits, per tenant and queue: a queue's limit (its settings are a tenant's) is its own,
 * whatever another tenant's queue of the same name does, even with one limiter shared by the
 * brokers of several tenants.
 */
export interface RateLimiter {
  /** Returns true if a job from `tenantId`'s `queue` may be claimed now. */
  acquire(tenantId: TenantId, queue: QueueSettings): Promise<boolean>;
  release(tenantId: TenantId, queue: string): Promise<void>;
  /** Hint for how long to wait before the queue has capacity again. */
  retryAfterMs(tenantId: TenantId, queue: string): number;
}

/** A bucket's key: tenant ids have no ":", so "<tenant>:<queue>" is unambiguous. */
const keyOf = (tenantId: TenantId, queue: string) => `${tenantId}:${queue}`;

/** Per-tenant, per-queue token buckets held in this process. */
export class LocalRateLimiter implements RateLimiter {
  private buckets = new Map<string, TokenBucket>();

  constructor(private clock: Clock = systemClock) {}

  private bucketFor(tenantId: TenantId, q: QueueSettings): TokenBucket | undefined {
    const key = keyOf(tenantId, q.name);
    if (q.rateLimitMax <= 0 || q.rateLimitIntervalMs <= 0) {
      this.buckets.delete(key);
      return undefined;
    }
    let bucket = this.buckets.get(key);
    if (!bucket || bucket.capacity !== q.rateLimitMax || bucket.intervalMs !== q.rateLimitIntervalMs) {
      // Carry unused tokens over so that changing the limit doesn't grant a fresh burst.
      const carried = bucket?.available();
      bucket = new TokenBucket(q.rateLimitMax, q.rateLimitIntervalMs, this.clock, carried);
      this.buckets.set(key, bucket);
    }
    return bucket;
  }

  async acquire(tenantId: TenantId, q: QueueSettings): Promise<boolean> {
    const bucket = this.bucketFor(tenantId, q);
    return bucket ? bucket.tryTake() : true;
  }

  async release(tenantId: TenantId, queue: string): Promise<void> {
    this.buckets.get(keyOf(tenantId, queue))?.giveBack();
  }

  retryAfterMs(tenantId: TenantId, queue: string): number {
    return this.buckets.get(keyOf(tenantId, queue))?.msUntilAvailable() ?? 0;
  }
}
