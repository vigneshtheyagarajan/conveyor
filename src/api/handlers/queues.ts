import { asObject, bool, int } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { limitParam } from "./jobs.js";
import { groupView, queueView } from "../serialize.js";

export function registerQueueRoutes(router: Router): void {
  router.get("/v1/queues", async (ctx) => ({ body: { items: (await tenantOf(ctx).conveyor.listQueues()).map(queueView) } }), "jobs:read");

  router.get("/v1/queues/:name", async (ctx) => ({ body: queueView(await tenantOf(ctx).conveyor.queueStats(ctx.params.name!)) }), "jobs:read");

  // A queue's groups, a page at a time; the cursor is bound to the tenant and the queue (cursor.ts).
  router.get(
    "/v1/queues/:name/groups",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const list = { list: "groups", queue: ctx.params.name! };
      const page = await conveyor.listGroups(ctx.params.name!, { cursor: cursors.take(ctx.query.get("cursor"), tenant, list), limit: limitParam(ctx.query) });
      return { body: { items: page.items.map(groupView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.put(
    "/v1/queues/:name",
    async (ctx) => {
      const o = asObject(ctx.body);
      const patch = {
        concurrency: int(o, "concurrency", { min: 0 }),
        rateLimitMax: int(o, "rateLimitMax", { min: 0 }),
        rateLimitIntervalMs: int(o, "rateLimitIntervalMs", { min: 0 }),
        // Per group (0 clears one).
        groupConcurrency: int(o, "groupConcurrency", { min: 0 }),
        groupRateLimitMax: int(o, "groupRateLimitMax", { min: 0 }),
        groupRateLimitIntervalMs: int(o, "groupRateLimitIntervalMs", { min: 0 }),
        // Priority aging, in ms (0 turns it off).
        agingMs: int(o, "agingMs", { min: 0 }),
        defaultMaxAttempts: int(o, "defaultMaxAttempts", { min: 1, max: 100 }),
        // The relative deadline of jobs enqueued without their own; 0: none. Queued jobs keep theirs.
        defaultExpireAfterMs: int(o, "defaultExpireAfterMs", { min: 0 }),
        paused: bool(o, "paused"),
      };
      const clean = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
      return { body: queueView(await tenantOf(ctx).conveyor.updateQueue(ctx.params.name!, clean, actorOf(ctx))) };
    },
    "admin",
  );

  router.post("/v1/queues/:name/pause", async (ctx) => ({ body: queueView(await tenantOf(ctx).conveyor.pause(ctx.params.name!, actorOf(ctx))) }), "admin");
  router.post("/v1/queues/:name/resume", async (ctx) => ({ body: queueView(await tenantOf(ctx).conveyor.resume(ctx.params.name!, actorOf(ctx))) }), "admin");

  router.post(
    "/v1/queues/:name/retry-dead",
    async (ctx) => ({ body: await tenantOf(ctx).conveyor.retryDead(ctx.params.name!) }),
    "jobs:write",
  );
}
