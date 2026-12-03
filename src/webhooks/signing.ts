// Webhook signatures.
//
// Header: `conveyor-signature: t=<unix seconds>,v1=<hex>[,v1=<hex>...]`, where each v1 is the
// lowercase hex HMAC-SHA256 of "<t>.<raw body>" under one of the webhook's secrets. A delivery
// carries one v1 per secret that is valid when it is sent: two while a secret rotation's grace
// period runs (the new secret's first), one otherwise. A receiver accepts the delivery if any v1
// matches any secret it holds.
//
// verify() parses the header strictly (see parseSignatureHeader) and compares MACs in constant
// time. Headers that only the old, lenient parser accepted (whitespace around the parts) are still
// accepted in this release, with a deprecation warning; see LegacyHeaders for how that is retired.
import { createHmac, timingSafeEqual } from "node:crypto";

export const SIGNATURE_HEADER = "conveyor-signature";

/** Secrets given to Conveyor (on registration or rotation) must be at least this long, in UTF-8 bytes. */
export const MIN_SECRET_BYTES = 32;
/** ...and at most this long. */
export const MAX_SECRET_BYTES = 256;

/** How far a signature's timestamp may be from the receiver's clock, by default (seconds). */
export const DEFAULT_TOLERANCE_SEC = 300;

/** A header longer than this is refused without parsing (it could only be padding). */
const MAX_HEADER_LENGTH = 4096;
/** At most this many v1 signatures in one header. Conveyor sends one or two. */
const MAX_SIGNATURES = 8;

const TIMESTAMP = /^(?:0|[1-9][0-9]{0,14})$/;
const MAC_HEX = /^[0-9a-f]{64}$/;
/** Signature schemes a later release may add: ignored by this one, so they can be sent alongside v1. */
const OTHER_SCHEME = /^v(?:[02-9]|[1-9][0-9]+)$/;

const mac = (secret: string, body: string, t: string): Buffer => createHmac("sha256", secret).update(`${t}.${body}`).digest();

/**
 * The header value for `body`, signed with each of `secrets` (one v1 per secret, in order).
 * Empty secrets are skipped; at least one secret must be left.
 */
export function sign(secrets: string | readonly string[], body: string, timestampSec: number): string {
  if (!Number.isSafeInteger(timestampSec) || timestampSec < 0) throw new RangeError(`timestamp must be a non-negative integer, got ${timestampSec}`);
  const keys = (typeof secrets === "string" ? [secrets] : [...secrets]).filter((k) => k.length > 0);
  if (keys.length === 0) throw new RangeError("a webhook signature needs a non-empty secret");
  const t = String(timestampSec);
  return [`t=${t}`, ...keys.map((k) => `v1=${mac(k, body, t).toString("hex")}`)].join(",");
}

export interface SignatureHeader {
  /** The timestamp exactly as sent (decimal digits), which is what was signed. */
  t: string;
  /** The v1 signatures, hex. */
  v1: string[];
}

/**
 * Parse a header strictly: comma-separated `key=value` parts with no whitespace; exactly one `t`,
 * a whole number of seconds in canonical decimal form (no sign, leading zeros, fraction, exponent
 * or hex); one or more `v1`, each 64 lowercase hex digits; and nothing else but parts of signature
 * schemes this release doesn't know (`v2=...`), which are ignored. Undefined if it isn't that.
 */
export function parseSignatureHeader(header: string): SignatureHeader | undefined {
  if (typeof header !== "string" || header.length === 0 || header.length > MAX_HEADER_LENGTH) return undefined;
  let t: string | undefined;
  const v1: string[] = [];
  for (const part of header.split(",")) {
    const eq = part.indexOf("=");
    if (eq <= 0) return undefined;
    const key = part.slice(0, eq);
    const value = part.slice(eq + 1);
    if (key === "t") {
      if (t !== undefined || !TIMESTAMP.test(value)) return undefined;
      t = value;
    } else if (key === "v1") {
      if (!MAC_HEX.test(value) || v1.length >= MAX_SIGNATURES) return undefined;
      v1.push(value);
    } else if (!OTHER_SCHEME.test(key) || !/^[0-9a-zA-Z_-]*$/.test(value)) {
      return undefined;
    }
  }
  if (t === undefined || v1.length === 0) return undefined;
  return { t, v1 };
}

/**
 * What to do with a header that the strict parser refuses but the parser of earlier releases
 * accepted: the same parts with whitespace around them (`t=1, v1=...`). Conveyor itself never
 * sent that; a proxy or hand-written client may.
 *
 *  - "warn" (this release's default): accept it if a signature matches, and emit a
 *    DeprecationWarning (code CONVEYOR_DEP_WEBHOOK_SIGNATURE_FORMAT) once per process.
 *  - "reject": refuse it, as the strict parser does. The next minor release makes this the
 *    default, and the release after removes the option and the fallback. Set it now to check
 *    that nothing still depends on the old format.
 *
 * Nothing else the old parser tolerated is accepted: a timestamp in another notation (hex,
 * exponent, fraction, leading zeros) changes what was signed, and was never produced by a sender.
 */
export type LegacyHeaders = "warn" | "reject";

export interface VerifyOptions {
  /** The receiver's clock, in unix seconds (default: now). */
  nowSec?: number;
  /** How far the timestamp may be from `nowSec`, either way (default DEFAULT_TOLERANCE_SEC). */
  toleranceSec?: number;
  legacyHeaders?: LegacyHeaders;
  /** Called when a legacy header is accepted (for the receiver's own logging or metrics). */
  onLegacyHeader?: () => void;
}

let legacyWarned = false;

/**
 * Whether `header` is a valid signature of `body` under one of `secrets`, made within the
 * tolerance window. The MACs are compared with crypto.timingSafeEqual on equal-length buffers, and
 * every candidate is compared (no early exit), so the time taken doesn't depend on how much of a
 * forged signature is right.
 *
 * The window limits replays: a captured delivery verifies again only until its timestamp is
 * `toleranceSec` old. Within the window, deduplicate on the body's `id` (signed; the same for
 * every attempt of one delivery), not on the unsigned conveyor-delivery header.
 *
 * The old positional form, verify(secret, body, header, nowSec, toleranceSec), still works.
 */
export function verify(secrets: string | readonly string[], body: string, header: string, options?: VerifyOptions | number, toleranceSec?: number): boolean {
  const opts: VerifyOptions = typeof options === "number" ? { nowSec: options, toleranceSec } : { ...options };
  const keys = (typeof secrets === "string" ? [secrets] : [...secrets]).filter((k) => typeof k === "string" && k.length > 0);
  if (keys.length === 0 || typeof body !== "string" || typeof header !== "string") return false;

  let parsed = parseSignatureHeader(header);
  let legacy = false;
  if (!parsed) {
    parsed = parseSignatureHeader(header.split(",").map((p) => p.trim().replace(/\s*=\s*/, "=")).join(","));
    if (!parsed) return false;
    legacy = true;
  }

  const now = opts.nowSec ?? Math.floor(Date.now() / 1000);
  const tolerance = opts.toleranceSec ?? DEFAULT_TOLERANCE_SEC;
  if (!Number.isFinite(now) || !(tolerance >= 0)) return false;
  if (Math.abs(now - Number(parsed.t)) > tolerance) return false;

  const candidates = parsed.v1.map((hex) => Buffer.from(hex, "hex"));
  let ok = false;
  for (const key of keys) {
    const expected = mac(key, body, parsed.t);
    for (const candidate of candidates) {
      // Both are 32 bytes (the parser only lets 64 hex digits through); checked anyway, because
      // timingSafeEqual throws on a length mismatch.
      if (candidate.length === expected.length && timingSafeEqual(candidate, expected)) ok = true;
    }
  }
  if (!ok) return false;
  if (legacy) {
    if (opts.legacyHeaders === "reject") return false;
    opts.onLegacyHeader?.();
    if (!legacyWarned) {
      legacyWarned = true;
      process.emitWarning(
        "A conveyor-signature header with whitespace around its parts was accepted. This format is deprecated and will be refused by the next minor release; " +
          "send the header exactly as Conveyor does (t=<seconds>,v1=<hex>), or pass { legacyHeaders: \"reject\" } to verify() to refuse it now.",
        { type: "DeprecationWarning", code: "CONVEYOR_DEP_WEBHOOK_SIGNATURE_FORMAT" },
      );
    }
  }
  return true;
}

/** Throws a RangeError unless a secret given to Conveyor is MIN_SECRET_BYTES..MAX_SECRET_BYTES bytes. */
export function checkSecret(secret: string): void {
  const bytes = Buffer.byteLength(secret);
  if (bytes < MIN_SECRET_BYTES) throw new RangeError(`secret must be at least ${MIN_SECRET_BYTES} bytes, got ${bytes}`);
  if (bytes > MAX_SECRET_BYTES) throw new RangeError(`secret must be at most ${MAX_SECRET_BYTES} bytes, got ${bytes}`);
}
