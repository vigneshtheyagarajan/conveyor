import { describe, expect, it } from "vitest";
import { childTraceparent, normalizeTraceparent, parseTraceparent } from "../../src/util/traceparent.js";

const TP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

describe("traceparent", () => {
  it("parses a valid value", () => {
    expect(parseTraceparent(TP)).toEqual({ traceId: "4bf92f3577b34da6a3ce929d0e0e4736", spanId: "00f067aa0ba902b7", flags: "01" });
    expect(normalizeTraceparent(` ${TP} `)).toBe(TP);
  });

  it.each([
    ["not a string", 42],
    ["empty", ""],
    ["too few fields", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7"],
    ["uppercase hex", TP.toUpperCase()],
    ["short trace id", "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01"],
    ["all-zero trace id", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"],
    ["all-zero parent id", "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"],
    ["version ff", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"],
    ["extra field in version 00", `${TP}-zz`],
    ["bad flags", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1"],
  ])("rejects %s", (_name, value) => {
    expect(parseTraceparent(value)).toBeUndefined();
    expect(normalizeTraceparent(value)).toBeNull();
  });

  it("accepts a later version with extra fields, stored as version 00", () => {
    expect(normalizeTraceparent(`01-${TP.slice(3)}-extra`)).toBe(TP);
  });

  it("a child keeps the trace id and flags with a new span id each time", () => {
    const a = parseTraceparent(childTraceparent(TP))!;
    const b = parseTraceparent(childTraceparent(TP))!;
    expect(a.traceId).toBe("4bf92f3577b34da6a3ce929d0e0e4736");
    expect(a.flags).toBe("01");
    expect(a.spanId).not.toBe("00f067aa0ba902b7");
    expect(a.spanId).not.toBe(b.spanId);
    expect(childTraceparent("junk")).toBeNull();
  });
});
