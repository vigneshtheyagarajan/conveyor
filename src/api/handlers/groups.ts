// Concurrency groups over HTTP (docs/concurrency-groups.md): a group's limit, the tenant's limits,
// and what a queue's full groups hold back. Like the queue settings routes: reading needs
// jobs:read, changing admin, and everything happens in the token's tenant (its Conveyor).
//
// A group is a queue and a concurrency key. The key is a query parameter (?key=), not a path
// segment: a key can hold any character but NUL, and a path can't carry them all here (the server
// refuses a backslash and "." or ".." segments, raw or encoded).
import { NotFoundError, ValidationError } from "../../core/errors.js";
import { asObject, checkConcurrencyKey, int, type Obj } from "../../util/validate.js";
import { actorOf, tenantOf, type RequestContext, type Router } from "../router.js";
import { groupLimitView } from "../serialize.js";
import { limitParam } from "./jobs.js";

/** The ?key= of a group route: required, and a valid concurrency key (as a job's). */
function keyOf(ctx: RequestContext): string {
  const key = ctx.query.get("key");
  if (key === null) throw new ValidationError("key is required");
  return checkConcurrencyKey(key, "key");
}

/** A whole-number query parameter, or undefined; a ValidationError for anything else. */
function wholeParam(query: URLSearchParams, name: string): number | undefined {
  if (!query.has(name)) return undefined;
  const raw = query.get(name)!;
  if (!/^\d{1,15}$/.test(raw)) throw new ValidationError(`${name} must be a whole number`);
  return Number(raw);
}

/** The response header that tells a caller it used a deprecated field. */
export const DEPRECATION_HEADER = "conveyor-deprecation";

/**
 * The limit a PUT asks for: `limit`, or `maxActive`, its deprecated name, accepted until the next
 * minor release. Both may be sent only with the same value. `deprecated` says the old name was used
 * (the response then carries DEPRECATION_HEADER).
 */
export function requestedLimit(body: Obj): { limit: number; deprecated: boolean } {
  const limit = int(body, "limit", { min: 1 });
  const legacy = int(body, "maxActive", { min: 1 });
  if (limit === undefined && legacy === undefined) throw new ValidationError("limit is required");
  if (limit !== undefined && legacy !== undefined && limit !== legacy) {
    throw new ValidationError(`limit (${limit}) and maxActive (${legacy}) differ: send only limit (maxActive is its deprecated name)`);
  }
  return { limit: (limit ?? legacy)!, deprecated: legacy !== undefined };
}

const notFound = (queue: string, key: string) => new NotFoundError(`queue ${queue} has no limit for concurrency key ${JSON.stringify(key)}`);

export function registerGroupRoutes(router: Router): void {
  // The tenant's limits, every queue's or (?queue=) one queue's, in queue then key order, paged.
  router.get(
    "/v1/group-limits",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const { query } = ctx;
      const queue = query.get("queue") ?? undefined;
      // The cursor is bound to the tenant, this list and the queue filter (see cursor.ts).
      const list = { list: "group-limits", queue };
      const page = await conveyor.listGroupLimits({ queue, cursor: cursors.take(query.get("cursor"), tenant, list), limit: limitParam(query) });
      return { body: { items: page.items.map(groupLimitView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get(
    "/v1/queues/:name/group-limit",
    async (ctx) => {
      const queue = ctx.params.name!;
      const key = keyOf(ctx);
      const limit = await tenantOf(ctx).conveyor.getGroupLimit(queue, key);
      if (!limit) throw notFound(queue, key);
      return { body: groupLimitView(limit) };
    },
    "jobs:read",
  );

  // Set (create or change) a group's limit: {"limit": n}, a whole number of at least 1 (or the
  // deprecated {"maxActive": n}: see requestedLimit).
  router.put(
    "/v1/queues/:name/group-limit",
    async (ctx) => {
      const key = keyOf(ctx);
      const { limit, deprecated } = requestedLimit(asObject(ctx.body));
      const body = groupLimitView(await tenantOf(ctx).conveyor.setGroupLimit(ctx.params.name!, key, limit, actorOf(ctx)));
      return deprecated ? { body, headers: { [DEPRECATION_HEADER]: 'maxActive is deprecated: send "limit" (maxActive is accepted until the next minor release)' } } : { body };
    },
    "admin",
  );

  router.delete(
    "/v1/queues/:name/group-limit",
    async (ctx) => {
      const queue = ctx.params.name!;
      const key = keyOf(ctx);
      if (!(await tenantOf(ctx).conveyor.deleteGroupLimit(queue, key, actorOf(ctx)))) throw notFound(queue, key);
      return { status: 204 };
    },
    "admin",
  );

  // What the queue's full groups hold back: at most ?limit= groups (default 50, at most 500), each
  // with its waiting jobs counted up to ?countCap= (default 10,000, at most 100,000).
  router.get(
    "/v1/queues/:name/held",
    async (ctx) => ({
      body: await tenantOf(ctx).conveyor.heldBack(ctx.params.name!, { limit: wholeParam(ctx.query, "limit"), countCap: wholeParam(ctx.query, "countCap") }),
    }),
    "jobs:read",
  );
}
