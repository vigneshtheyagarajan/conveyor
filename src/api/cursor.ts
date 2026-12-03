// Opaque list cursors. A cursor is a position in a list (the store's own cursor, a job id), bound
// by an HMAC to the tenant and to the query that produced it: the list (route and path id) and its
// filters. A cursor used by another tenant, for another list or with other filters fails the
// check (400), and so does a raw job id or anything edited. `limit` may change between pages.
//
// The key comes from CONVEYOR_CURSOR_SECRET; without it, each server process makes its own, and a
// cursor only works on the process that issued it (set the secret when several servers share a
// database behind a load balancer, or to keep cursors working across restarts).
import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { ValidationError } from "../core/errors.js";
import type { TenantId } from "../core/tenant.js";

/** The list and filters a cursor belongs to. `list` names the route; undefined filters are left out. */
export type CursorQuery = { list: string } & Record<string, string | boolean | number | undefined>;

const VERSION = "c1";

/**
 * Whom a cursor is bound to: a tenant, or SYSTEM_CURSORS for a system token's lists (not a
 * tenant id: "!" is outside the pattern, so the two can't be confused).
 */
export type CursorOwner = TenantId | typeof SYSTEM_CURSORS;
export const SYSTEM_CURSORS = "!system";

export const INVALID_CURSOR = "invalid cursor: use the nextCursor of the same list, with the same filters";

export class CursorCodec {
  private readonly key: Buffer;

  /** `secret`: CONVEYOR_CURSOR_SECRET, or null for a key of this process only. */
  constructor(secret: string | null) {
    this.key = secret === null ? randomBytes(32) : createHmac("sha256", "conveyor-cursor").update(secret).digest();
  }

  encode(tenant: CursorOwner, query: CursorQuery, position: string): string {
    const payload = Buffer.from(position, "utf8").toString("base64url");
    return `${VERSION}.${payload}.${this.mac(tenant, query, payload).toString("base64url")}`;
  }

  /** The position a cursor holds, if it was issued for this tenant and query; ValidationError otherwise. */
  decode(cursor: string, tenant: CursorOwner, query: CursorQuery): string {
    const parts = cursor.split(".");
    if (parts.length !== 3 || parts[0] !== VERSION || !/^[A-Za-z0-9_-]{1,1024}$/.test(parts[1]!)) throw new ValidationError(INVALID_CURSOR);
    const given = Buffer.from(parts[2]!, "base64url");
    const expected = this.mac(tenant, query, parts[1]!);
    if (given.length !== expected.length || !timingSafeEqual(given, expected)) throw new ValidationError(INVALID_CURSOR);
    return Buffer.from(parts[1]!, "base64url").toString("utf8");
  }

  /** An outgoing nextCursor (null stays null). */
  next(tenant: CursorOwner, query: CursorQuery, position: string | null): string | null {
    return position === null ? null : this.encode(tenant, query, position);
  }

  /** The incoming ?cursor=, decoded (undefined if absent). */
  take(raw: string | null, tenant: CursorOwner, query: CursorQuery): string | undefined {
    return raw === null ? undefined : this.decode(raw, tenant, query);
  }

  private mac(tenant: CursorOwner, query: CursorQuery, payload: string): Buffer {
    const fields = Object.entries(query)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : 1));
    return createHmac("sha256", this.key).update(JSON.stringify([VERSION, tenant, fields, payload])).digest();
  }
}
