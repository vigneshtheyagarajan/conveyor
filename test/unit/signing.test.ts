import { createHmac, timingSafeEqual } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { SIGNATURE_HEADER, sign, verify } from "../../src/webhooks/signing.js";

// timingSafeEqual, watched: the constant-time comparison can't be observed by timing in a unit
// test, so the test checks that it is what decides (with equal-length buffers).
vi.mock("node:crypto", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:crypto")>();
  return { ...actual, timingSafeEqual: vi.fn(actual.timingSafeEqual) };
});

const SECRET = "whsec_test";
const BODY = '{"event":"job.completed","data":{"id":"j1"}}';
const T = 1_767_614_400; // 2026-01-05T12:00:00Z

// The contract from the README: v1 = hex HMAC-SHA256 of "<t>.<raw body>" with the webhook secret.
const expectedMac = (secret: string, body: string, t: number) =>
  createHmac("sha256", secret).update(`${t}.${body}`).digest("hex");

describe("sign", () => {
  it("produces t=<unix seconds>,v1=<hex HMAC-SHA256 of t.body>", () => {
    expect(sign(SECRET, BODY, T)).toBe(`t=${T},v1=${expectedMac(SECRET, BODY, T)}`);
  });

  it("uses the conveyor-signature header name", () => {
    expect(SIGNATURE_HEADER).toBe("conveyor-signature");
  });
});

describe("verify", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("accepts its own signatures", () => {
    expect(verify(SECRET, BODY, sign(SECRET, BODY, T), T)).toBe(true);
  });

  it("rejects a changed body, a different secret, or a changed timestamp", () => {
    const header = sign(SECRET, BODY, T);
    expect(verify(SECRET, BODY + " ", header, T)).toBe(false);
    expect(verify("whsec_other", BODY, header, T)).toBe(false);
    const movedT = header.replace(`t=${T}`, `t=${T + 1}`);
    expect(verify(SECRET, BODY, movedT, T)).toBe(false);
  });

  it("accepts timestamps within the tolerance in either direction and rejects the rest", () => {
    const header = sign(SECRET, BODY, T);
    expect(verify(SECRET, BODY, header, T + 300)).toBe(true);
    expect(verify(SECRET, BODY, header, T - 300)).toBe(true);
    expect(verify(SECRET, BODY, header, T + 301)).toBe(false);
    expect(verify(SECRET, BODY, header, T - 301)).toBe(false);
    expect(verify(SECRET, BODY, header, T + 1000, 1000)).toBe(true);
  });

  it("checks against the current time by default", () => {
    vi.useFakeTimers({ now: T * 1000 + 999 });
    expect(verify(SECRET, BODY, sign(SECRET, BODY, T))).toBe(true);
    vi.setSystemTime((T + 301) * 1000);
    expect(verify(SECRET, BODY, sign(SECRET, BODY, T))).toBe(false);
  });

  it("still accepts spaces around the parts (the old format), with a deprecation warning once per process", async () => {
    // A fresh copy of the module: the warning is emitted once per process (module).
    vi.resetModules();
    const fresh = await import("../../src/webhooks/signing.js");
    const warn = vi.spyOn(process, "emitWarning").mockImplementation(() => undefined);
    try {
      const spaced = ` t=${T} , v1=${expectedMac(SECRET, BODY, T)} `;
      expect(fresh.verify(SECRET, BODY, spaced, T)).toBe(true);
      expect(fresh.verify(SECRET, BODY, spaced, T)).toBe(true);
      expect(warn).toHaveBeenCalledTimes(1);
      expect(warn.mock.calls[0]![1]).toMatchObject({ type: "DeprecationWarning", code: "CONVEYOR_DEP_WEBHOOK_SIGNATURE_FORMAT" });
    } finally {
      warn.mockRestore();
    }
  });

  it.each([
    ["an empty header", ""],
    ["garbage", "nonsense"],
    ["a missing v1", `t=${T}`],
    ["a missing t", `v1=${expectedMac(SECRET, BODY, T)}`],
    ["a non-numeric t", `t=soon,v1=${expectedMac(SECRET, BODY, T)}`],
    ["an empty v1", `t=${T},v1=`],
    ["a truncated v1", `t=${T},v1=${expectedMac(SECRET, BODY, T).slice(0, 63)}`],
  ])("rejects %s", (_label, header) => {
    expect(verify(SECRET, BODY, header, T)).toBe(false);
  });

});

// Regression (was KB-9): verify() compared the MAC with ===, which is not constant-time.
describe("verify: constant-time comparison", () => {
  beforeEach(() => {
    vi.mocked(timingSafeEqual).mockClear();
  });

  it("decides with crypto.timingSafeEqual on equal-length buffers", () => {
    expect(verify(SECRET, BODY, sign(SECRET, BODY, T), T)).toBe(true);
    expect(timingSafeEqual).toHaveBeenCalled();
    for (const [a, b] of vi.mocked(timingSafeEqual).mock.calls) {
      expect(Buffer.isBuffer(a) && Buffer.isBuffer(b)).toBe(true);
      expect((a as Buffer).length).toBe(32);
      expect((b as Buffer).length).toBe(32);
    }
  });

  it("compares every candidate (no early exit), so a match costs the same as a mismatch", () => {
    const header = `t=${T},v1=${expectedMac(SECRET, BODY, T)},v1=${"0".repeat(64)}`;
    expect(verify([SECRET, "whsec_other_secret_0123456789abcdef"], BODY, header, T)).toBe(true);
    expect(timingSafeEqual).toHaveBeenCalledTimes(4);
  });

  it("never reaches the comparison with a wrong-length signature (which would throw)", () => {
    expect(verify(SECRET, BODY, `t=${T},v1=${expectedMac(SECRET, BODY, T)}00`, T)).toBe(false);
    expect(timingSafeEqual).not.toHaveBeenCalled();
  });
});

describe("verify: strict parsing", () => {
  const mac = expectedMac(SECRET, BODY, T);

  // Every one of these was accepted by the old parser when the MAC matched the normalised
  // timestamp (Number(t)): a timestamp in another notation is refused now, as it is not what was
  // signed.
  it.each([
    ["a hex timestamp", `t=0x${T.toString(16)},v1=${mac}`],
    ["a fractional timestamp", `t=${T}.0,v1=${mac}`],
    ["an exponent timestamp", `t=${T / 100}e2,v1=${mac}`],
    ["a signed timestamp", `t=+${T},v1=${mac}`],
    ["a timestamp with a leading zero", `t=0${T},v1=${mac}`],
  ])("rejects %s", (_label, header) => {
    expect(verify(SECRET, BODY, header, T)).toBe(false);
  });

  it.each([
    ["uppercase hex", `t=${T},v1=${mac.toUpperCase()}`],
    ["a non-hex signature", `t=${T},v1=${"g".repeat(64)}`],
    ["a 65-digit signature", `t=${T},v1=${mac}0`],
    ["two timestamps", `t=${T},t=${T},v1=${mac}`],
    ["an unknown part", `t=${T},v1=${mac},x=1`],
    ["a part without =", `t=${T},v1=${mac},v1`],
    ["a trailing comma", `t=${T},v1=${mac},`],
    ["an over-long header", `t=${T},v1=${mac},v2=${"a".repeat(5000)}`],
    ["more than 8 signatures", `t=${T},${Array(9).fill(`v1=${mac}`).join(",")}`],
  ])("rejects %s", (_label, header) => {
    expect(verify(SECRET, BODY, header, T)).toBe(false);
  });

  it("ignores parts of signature schemes it doesn't know (v2=...), so they can be sent alongside v1", () => {
    expect(verify(SECRET, BODY, `t=${T},v2=abc123,v1=${mac}`, T)).toBe(true);
  });

  it("accepts a header with several v1 signatures if any of them matches, wherever it is", () => {
    const wrong = expectedMac("whsec_other", BODY, T);
    expect(verify(SECRET, BODY, `t=${T},v1=${mac},v1=${wrong}`, T)).toBe(true);
    expect(verify(SECRET, BODY, `t=${T},v1=${wrong},v1=${mac}`, T)).toBe(true);
    expect(verify(SECRET, BODY, `t=${T},v1=${wrong},v1=${wrong}`, T)).toBe(false);
  });

  it("refuses the old whitespace format too when legacyHeaders is reject, and reports accepted ones", () => {
    const spaced = `t=${T}, v1=${mac}`;
    expect(verify(SECRET, BODY, spaced, { nowSec: T, legacyHeaders: "reject" })).toBe(false);
    const seen = vi.fn();
    const warn = vi.spyOn(process, "emitWarning").mockImplementation(() => undefined);
    expect(verify(SECRET, BODY, spaced, { nowSec: T, onLegacyHeader: seen })).toBe(true);
    expect(seen).toHaveBeenCalledTimes(1);
    warn.mockRestore();
    // A bad signature in the old format is refused like any other.
    expect(verify(SECRET, BODY, `t=${T}, v1=${"0".repeat(64)}`, T)).toBe(false);
  });
});

describe("verify: secrets", () => {
  it("refuses an empty secret, even with a signature made with it", () => {
    const mac = createHmac("sha256", "").update(`${T}.${BODY}`).digest("hex");
    expect(verify("", BODY, `t=${T},v1=${mac}`, T)).toBe(false);
    expect(() => sign("", BODY, T)).toThrow("a webhook signature needs a non-empty secret");
  });

  it("accepts a signature made with any of several secrets (a receiver during a rotation)", () => {
    const header = sign("whsec_new_secret_0123456789abcdefgh", BODY, T);
    expect(verify(["whsec_old_secret_0123456789abcdefgh", "whsec_new_secret_0123456789abcdefgh"], BODY, header, T)).toBe(true);
    expect(verify(["whsec_old_secret_0123456789abcdefgh"], BODY, header, T)).toBe(false);
  });

  it("signs with each secret given, in order (a sender during a rotation)", () => {
    const header = sign(["whsec_new", "whsec_old"], BODY, T);
    expect(header).toBe(`t=${T},v1=${expectedMac("whsec_new", BODY, T)},v1=${expectedMac("whsec_old", BODY, T)}`);
    expect(verify("whsec_old", BODY, header, T)).toBe(true);
    expect(verify("whsec_new", BODY, header, T)).toBe(true);
  });
});

describe("verify: the tolerance window and replays", () => {
  const header = sign(SECRET, BODY, T);

  it("a captured delivery replayed within the window verifies again (receivers dedupe on the body's id)", () => {
    expect(verify(SECRET, BODY, header, T + 10)).toBe(true);
    expect(verify(SECRET, BODY, header, T + 10)).toBe(true);
  });

  it("a captured delivery replayed after the window is refused", () => {
    expect(verify(SECRET, BODY, header, T + 301)).toBe(false);
    expect(verify(SECRET, BODY, header, { nowSec: T + 61, toleranceSec: 60 })).toBe(false);
  });

  it("a replay can't be freshened by changing its timestamp, nor moved to another body", () => {
    const fresh = header.replace(`t=${T}`, `t=${T + 1000}`);
    expect(verify(SECRET, BODY, fresh, T + 1000)).toBe(false);
    expect(verify(SECRET, '{"event":"job.completed","data":{"id":"j2"}}', header, T)).toBe(false);
  });

  it("refuses a timestamp too far in the future, and takes a tolerance of 0 to mean this second only", () => {
    expect(verify(SECRET, BODY, header, T - 301)).toBe(false);
    expect(verify(SECRET, BODY, header, { nowSec: T, toleranceSec: 0 })).toBe(true);
    expect(verify(SECRET, BODY, header, { nowSec: T + 1, toleranceSec: 0 })).toBe(false);
    expect(verify(SECRET, BODY, header, { nowSec: T, toleranceSec: -1 })).toBe(false);
  });
});
