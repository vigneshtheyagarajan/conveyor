import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, isTenantId, tenantId, type TenantId } from "../../src/core/tenant.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";

describe("tenantId", () => {
  it.each(["default", "acme", "a", "a-b_c9", "x".repeat(63)])("accepts %j", (id) => {
    expect(tenantId(id)).toBe(id);
    expect(isTenantId(id)).toBe(true);
  });

  it.each(["", "Acme", "-x", "_x", "a b", "a.b", "a:b", "x".repeat(64), "a\u0001b"])("refuses %j", (id) => {
    expect(() => tenantId(id)).toThrow(ValidationError);
    expect(isTenantId(id)).toBe(false);
  });

  it("is 'default' for rows from before tenants", () => {
    expect(DEFAULT_TENANT).toBe("default");
  });
});

describe("forTenant", () => {
  it("gives one view per tenant, and refuses an id that isn't a tenant id (a cast can't sneak one in)", async () => {
    const store = new SqliteStore();
    try {
      expect(store.forTenant(tenantId("acme"))).toBe(store.forTenant(tenantId("acme")));
      expect(store.forTenant(tenantId("acme")).tenantId).toBe("acme");
      expect(() => store.forTenant("Not Valid" as TenantId)).toThrow(ValidationError);
    } finally {
      await store.close();
    }
  });
});
