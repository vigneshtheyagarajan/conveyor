import { describe, expect, it, vi } from "vitest";
import { TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { tenantId, type TenantId, type TenantStatus } from "../../src/core/tenant.js";
import type { TenantStore } from "../../src/storage/store.js";
import { TenantGate } from "../../src/storage/tenant-gate.js";

const A = tenantId("acme");

function gate(statuses: Record<string, TenantStatus>, ttlMs = 1000) {
  let now = 0;
  const lookup = vi.fn(async (id: TenantId) => statuses[id]);
  const g = new TenantGate(lookup, ttlMs, () => now);
  return { g, lookup, advance: (ms: number) => (now += ms), statuses };
}

describe("TenantGate", () => {
  it("looks an active tenant up once per interval, not once per call", async () => {
    const { g, lookup, advance } = gate({ acme: "active" });
    for (let i = 0; i < 50; i++) await g.check(A);
    expect(lookup).toHaveBeenCalledTimes(1);
    advance(999);
    await g.check(A);
    expect(lookup).toHaveBeenCalledTimes(1);
    advance(1);
    await g.check(A);
    expect(lookup).toHaveBeenCalledTimes(2);
  });

  it("refuses a tenant that doesn't exist or is suspended, and doesn't cache the refusal", async () => {
    const { g, lookup, statuses } = gate({ acme: "suspended" });
    await expect(g.check(A)).rejects.toThrow(new TenantUnavailableError(A, "suspended"));
    await expect(g.check(tenantId("ghost"))).rejects.toThrow(new TenantUnavailableError("ghost", "not_found"));
    statuses.acme = "active"; // resumed (say, by another process): works at once
    await g.check(A);
    expect(lookup).toHaveBeenCalledTimes(3);
  });

  it("notices a suspension made elsewhere when the interval is over, and one made here at once (forget)", async () => {
    const { g, advance, statuses } = gate({ acme: "active" });
    await g.check(A);
    statuses.acme = "suspended";
    await g.check(A); // still trusted: within the interval
    advance(1000);
    await expect(g.check(A)).rejects.toThrow(TenantUnavailableError);
    statuses.acme = "active";
    await g.check(A);
    statuses.acme = "suspended";
    g.forget(A);
    await expect(g.check(A)).rejects.toThrow(TenantUnavailableError);
  });

  it("makes one lookup for checks made at the same moment", async () => {
    const { g, lookup } = gate({ acme: "active" });
    await Promise.all(Array.from({ length: 20 }, () => g.check(A)));
    expect(lookup).toHaveBeenCalledTimes(1);
  });

  it("gates every method of a view, and hands out one view per tenant", async () => {
    const { g, statuses } = gate({ acme: "active" });
    const inner = { tenantId: A, getJob: vi.fn(async () => "job") } as unknown as TenantStore;
    const view = g.view(A, () => inner);
    expect(g.view(A, () => inner)).toBe(view);
    expect(view.tenantId).toBe(A);
    expect(await view.getJob("x")).toBe("job");
    statuses.acme = "suspended";
    g.forget(A);
    await expect(view.getJob("x")).rejects.toThrow(TenantUnavailableError);
    expect(inner.getJob).toHaveBeenCalledTimes(1); // refused before the method ran
    expect(() => g.view("Not Valid" as TenantId, () => inner)).toThrow(ValidationError);
    expect(() => new TenantGate(async () => "active", -1)).toThrow("tenantCheckMs must be a non-negative integer");
  });
});
