import { describe, expect, it } from "vitest";
import { MAX_ERROR_BYTES, storedErrorText, truncateUtf8, withoutNul } from "../../src/util/text.js";

describe("truncateUtf8", () => {
  it("leaves text within the limit alone", () => {
    expect(truncateUtf8("hello", 5)).toBe("hello");
    expect(truncateUtf8("", 0)).toBe("");
  });

  it("cuts at a character boundary and marks the cut, within the byte limit", () => {
    const out = truncateUtf8("é".repeat(100), 50);
    expect(out).toBe("é".repeat(19) + " [truncated]"); // 38 + 12 bytes
    expect(Buffer.byteLength(out)).toBeLessThanOrEqual(50);
  });

  it("never splits a surrogate pair", () => {
    const out = truncateUtf8("😀".repeat(10), 20);
    expect(out).toBe("😀".repeat(2) + " [truncated]");
    expect(Buffer.from(out, "utf8").toString("utf8")).toBe(out); // no lone surrogate (it would become U+FFFD)
  });
});

describe("storedErrorText", () => {
  it("replaces NUL and bounds the length", () => {
    expect(storedErrorText("a\0b")).toBe(withoutNul("a\0b"));
    expect(Buffer.byteLength(storedErrorText("x".repeat(MAX_ERROR_BYTES * 2)))).toBe(MAX_ERROR_BYTES);
  });
});
