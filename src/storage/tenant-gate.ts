// The check that a tenant exists and is active, in front of every call of its TenantStore view.
//
// Where it lives, and why: in the store, as a gate every TenantStore method passes through before
// any SQL runs. forTenant() stays synchronous (it is used in constructors and for every row a
// sweep returns) and so can't read the database itself; the gate makes the view refuse its first
// call, and every later one, for a tenant that doesn't exist or is suspended. A view obtained
// earlier (a Worker's, a Conveyor's) stops working when its tenant is suspended, which a check made
// once when the view is handed out could not do.
//
// Cost: the status is cached per process, for `ttlMs` (2 s by default), so a busy tenant costs one
// lookup per `ttlMs`, not one per call. Only "active" is cached: a tenant that doesn't exist (or is
// suspended) is looked up again on every call, so one created or resumed a moment ago works at
// once. A suspension made through this store takes effect at once (forget()); one made by another
// process, within `ttlMs`.
import { TenantUnavailableError, ValidationError } from "../core/errors.js";
import { isTenantId, type TenantId, type TenantStatus } from "../core/tenant.js";
import type { TenantStore } from "./store.js";

export const DEFAULT_TENANT_CHECK_MS = 2000;

export class TenantGate {
  /** When each tenant was last seen active (ms, this process's clock). */
  private active = new Map<TenantId, number>();
  private inflight = new Map<TenantId, Promise<void>>();
  private gated = new Map<TenantId, TenantStore>();

  constructor(
    /** The tenant's status, or undefined if there is no such tenant. */
    private readonly lookup: (id: TenantId) => Promise<TenantStatus | undefined>,
    private readonly ttlMs = DEFAULT_TENANT_CHECK_MS,
    private readonly now: () => number = Date.now,
  ) {
    if (!Number.isInteger(ttlMs) || ttlMs < 0) throw new RangeError(`tenantCheckMs must be a non-negative integer, got ${ttlMs}`);
  }

  /** Resolves if `id` is an active tenant; throws TenantUnavailableError otherwise. */
  async check(id: TenantId): Promise<void> {
    const seen = this.active.get(id);
    if (seen !== undefined && this.now() - seen < this.ttlMs) return;
    let pending = this.inflight.get(id);
    if (!pending) {
      pending = this.lookup(id)
        .then((status) => {
          if (status === undefined) throw new TenantUnavailableError(id, "not_found");
          if (status !== "active") throw new TenantUnavailableError(id, "suspended");
          this.active.set(id, this.now());
        })
        .catch((err: unknown) => {
          this.active.delete(id);
          throw err;
        })
        .finally(() => this.inflight.delete(id));
      this.inflight.set(id, pending);
    }
    return pending;
  }

  /** Drop what is cached about a tenant (or all): its next call looks it up. */
  forget(id?: TenantId): void {
    if (id === undefined) this.active.clear();
    else this.active.delete(id);
  }

  /**
   * The view every caller gets: each method first passes the gate. One per tenant (so spies and
   * replacements on it are seen by every caller). `make` builds the ungated view.
   */
  view(id: TenantId, make: () => TenantStore): TenantStore {
    if (!isTenantId(id)) throw new ValidationError(`invalid tenant id ${JSON.stringify(id)}`);
    let v = this.gated.get(id);
    if (!v) {
      const gate = this;
      v = new Proxy(make(), {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          if (typeof value !== "function") return value;
          return async (...args: unknown[]) => {
            await gate.check(id);
            return value.apply(target, args);
          };
        },
      });
      this.gated.set(id, v);
    }
    return v;
  }
}
