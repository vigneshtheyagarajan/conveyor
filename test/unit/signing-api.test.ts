// The parts of the signing module beyond sign() and verify(): the header parser and the secret check.
import { createHmac } from "node:crypto";
import { describe, expect, it } from "vitest";
import { checkSecret, MAX_SECRET_BYTES, MIN_SECRET_BYTES, parseSignatureHeader } from "../../src/webhooks/signing.js";

const T = 1_767_614_400;
const mac = createHmac("sha256", "k").update(`${T}.b`).digest("hex");

describe("parseSignatureHeader", () => {
  it("returns the timestamp as sent and every v1, ignoring other schemes", () => {
    expect(parseSignatureHeader(`t=${T},v1=${mac}`)).toEqual({ t: String(T), v1: [mac] });
    expect(parseSignatureHeader(`t=${T},v2=abc,v1=${mac},v1=${"0".repeat(64)}`)).toEqual({ t: String(T), v1: [mac, "0".repeat(64)] });
    expect(parseSignatureHeader("t=0,v1=" + mac)).toEqual({ t: "0", v1: [mac] });
  });

  it.each(["", `t=${T}`, `v1=${mac}`, `t=${T}, v1=${mac}`, `t=0${T},v1=${mac}`, `t=${T},v1=${mac},zz=1`, `t=${T},v1=${mac},v2=a b`])("refuses %j", (header) => {
    expect(parseSignatureHeader(header)).toBeUndefined();
  });
});

describe("checkSecret", () => {
  it(`wants ${MIN_SECRET_BYTES} to ${MAX_SECRET_BYTES} bytes (UTF-8)`, () => {
    expect(() => checkSecret("x".repeat(31))).toThrow("secret must be at least 32 bytes, got 31");
    expect(() => checkSecret("x".repeat(32))).not.toThrow();
    expect(() => checkSecret("é".repeat(16))).not.toThrow(); // 32 bytes in 16 characters
    expect(() => checkSecret("x".repeat(257))).toThrow("secret must be at most 256 bytes, got 257");
  });
});
