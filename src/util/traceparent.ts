// W3C Trace Context (https://www.w3.org/TR/trace-context/): the `traceparent` header.
//
//   traceparent: <version>-<trace-id>-<parent-id>-<flags>
//   e.g.        00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
//
// Conveyor keeps a job's traceparent (given on enqueue) and passes the trace on: in the job's
// events, its worker's log lines, and webhook deliveries (a new span per attempt). It doesn't
// record spans itself.
import { randomBytes } from "node:crypto";

export interface TraceContext {
  traceId: string;
  spanId: string;
  flags: string;
}

const HEX = /^[0-9a-f]+$/;

/**
 * The trace context of a `traceparent` value, or undefined if it isn't a valid one: lowercase
 * hex fields of the right lengths, a version other than ff (version 00: exactly four fields; a
 * later version may add fields after them), and a trace id and a parent id that aren't all zeros.
 */
export function parseTraceparent(value: unknown): TraceContext | undefined {
  if (typeof value !== "string") return undefined;
  const parts = value.trim().split("-");
  if (parts.length < 4) return undefined;
  const [version, traceId, spanId, flags] = parts as [string, string, string, string];
  if (version.length !== 2 || !HEX.test(version) || version === "ff") return undefined;
  if (version === "00" && parts.length !== 4) return undefined;
  if (traceId.length !== 32 || !HEX.test(traceId) || /^0+$/.test(traceId)) return undefined;
  if (spanId.length !== 16 || !HEX.test(spanId) || /^0+$/.test(spanId)) return undefined;
  if (flags.length !== 2 || !HEX.test(flags)) return undefined;
  return { traceId, spanId, flags };
}

/** A valid traceparent as Conveyor stores it (version 00), or null: an invalid one is ignored. */
export function normalizeTraceparent(value: unknown): string | null {
  const t = parseTraceparent(value);
  return t ? `00-${t.traceId}-${t.spanId}-${t.flags}` : null;
}

/** The same trace, with a new span id: for a call made on behalf of `traceparent` (a webhook attempt). */
export function childTraceparent(traceparent: string): string | null {
  const t = parseTraceparent(traceparent);
  if (!t) return null;
  let span = randomBytes(8).toString("hex");
  while (/^0+$/.test(span)) span = randomBytes(8).toString("hex");
  return `00-${t.traceId}-${span}-${t.flags}`;
}
