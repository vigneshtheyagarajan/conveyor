import { describe, expect, it } from "vitest";
import { CursorCodec, INVALID_CURSOR } from "../../src/api/cursor.js";
import { ValidationError } from "../../src/core/errors.js";
import { tenantId } from "../../src/core/tenant.js";

const A = tenantId("acme");
const B = tenantId("bravo");
const SECRET = "s".repeat(32);
const list = { list: "jobs", queue: "q", state: undefined };

describe("CursorCodec", () => {
  it("round-trips a position for the same tenant and query; undefined filters don't count", () => {
    const c = new CursorCodec(SECRET);
    const cursor = c.encode(A, list, "job-1");
    expect(cursor).toMatch(/^c1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{43}$/);
    expect(cursor).not.toContain("job-1");
    expect(c.decode(cursor, A, { list: "jobs", queue: "q" })).toBe("job-1");
  });

  it("works across servers with the same secret, and not with another secret or a per-process key", () => {
    const cursor = new CursorCodec(SECRET).encode(A, list, "job-1");
    expect(new CursorCodec(SECRET).decode(cursor, A, list)).toBe("job-1");
    expect(() => new CursorCodec("t".repeat(32)).decode(cursor, A, list)).toThrow(new ValidationError(INVALID_CURSOR));
    const local = new CursorCodec(null);
    expect(() => new CursorCodec(null).decode(local.encode(A, list, "x"), A, list)).toThrow(ValidationError);
  });

  it("refuses another tenant, another list, other filters, edits and junk", () => {
    const c = new CursorCodec(SECRET);
    const cursor = c.encode(A, list, "job-1");
    for (const [tenant, query, raw] of [
      [B, list, cursor],
      [A, { list: "dependents", queue: "q" }, cursor],
      [A, { list: "jobs", queue: "r" }, cursor],
      [A, { list: "jobs", queue: "q", name: "n" }, cursor],
      [A, list, cursor.replace(/\.[^.]+\./, `.${Buffer.from("job-2").toString("base64url")}.`)],
      [A, list, "job-1"],
      [A, list, "c1.."],
      [A, list, `c2${cursor.slice(2)}`],
    ] as const) {
      expect(() => c.decode(raw, tenant, query)).toThrow(new ValidationError(INVALID_CURSOR));
    }
  });
});
