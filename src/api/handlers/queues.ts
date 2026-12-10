import { ValidationError } from "../../core/errors.js";
import { parseInstant } from "../../core/hours.js";
import { asObject, bool, int } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";

export function registerQueueRoutes(router: Router): void {
  router.get("/v1/queues", async (ctx) => ({ body: { items: await tenantOf(ctx).conveyor.listQueues() } }), "jobs:read");

  router.get("/v1/queues/:name", async (ctx) => ({ body: await tenantOf(ctx).conveyor.queueStats(ctx.params.name!) }), "jobs:read");

  router.put(
    "/v1/queues/:name",
    async (ctx) => {
      const o = asObject(ctx.body);
      const patch = {
        concurrency: int(o, "concurrency", { min: 0 }),
        rateLimitMax: int(o, "rateLimitMax", { min: 0 }),
        rateLimitIntervalMs: int(o, "rateLimitIntervalMs", { min: 0 }),
        defaultMaxAttempts: int(o, "defaultMaxAttempts", { min: 1, max: 100 }),
        paused: bool(o, "paused"),
        // Replaces the queue's hours as a whole (checked by the store: parseQueueHours); null removes them.
        hours: hoursField(o),
      };
      const clean = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
      return { body: await tenantOf(ctx).conveyor.updateQueue(ctx.params.name!, clean, actorOf(ctx)) };
    },
    "admin",
  );

  // Queue hours (docs/queue-hours.md): set with PUT /v1/queues/:name ({"hours": {...}}).
  router.get("/v1/queues/:name/hours", async (ctx) => ({ body: await tenantOf(ctx).conveyor.queueHours(ctx.params.name!) }), "jobs:read");
  router.delete("/v1/queues/:name/hours", async (ctx) => ({ body: await tenantOf(ctx).conveyor.clearQueueHours(ctx.params.name!, actorOf(ctx)) }), "admin");
  router.get(
    "/v1/queues/:name/hours/preview",
    async (ctx) => {
      const { query } = ctx;
      const count = query.has("count") ? Number(query.get("count")) : undefined;
      const rawFrom = query.get("from");
      const from = rawFrom === null ? undefined : /^\d+$/.test(rawFrom) ? Number(rawFrom) : parseInstant(rawFrom, "from");
      return { body: await tenantOf(ctx).conveyor.previewQueueHours(ctx.params.name!, { from, count }) };
    },
    "jobs:read",
  );

  router.post("/v1/queues/:name/pause", async (ctx) => ({ body: await tenantOf(ctx).conveyor.pause(ctx.params.name!, actorOf(ctx)) }), "admin");
  router.post("/v1/queues/:name/resume", async (ctx) => ({ body: await tenantOf(ctx).conveyor.resume(ctx.params.name!, actorOf(ctx)) }), "admin");

  router.post(
    "/v1/queues/:name/retry-dead",
    async (ctx) => ({ body: await tenantOf(ctx).conveyor.retryDead(ctx.params.name!) }),
    "jobs:write",
  );
}

/** `hours` of a queue update: an object (checked by the store), null (remove them), or left out. */
function hoursField(o: Record<string, unknown>): Record<string, unknown> | null | undefined {
  if (!("hours" in o) || o.hours === undefined) return undefined;
  if (o.hours !== null && (typeof o.hours !== "object" || Array.isArray(o.hours))) throw new ValidationError("hours must be an object or null");
  return o.hours as Record<string, unknown> | null;
}
