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
      };
      const clean = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
      return { body: await tenantOf(ctx).conveyor.updateQueue(ctx.params.name!, clean, actorOf(ctx)) };
    },
    "admin",
  );

  router.post("/v1/queues/:name/pause", async (ctx) => ({ body: await tenantOf(ctx).conveyor.pause(ctx.params.name!, actorOf(ctx)) }), "admin");
  router.post("/v1/queues/:name/resume", async (ctx) => ({ body: await tenantOf(ctx).conveyor.resume(ctx.params.name!, actorOf(ctx)) }), "admin");

  router.post(
    "/v1/queues/:name/retry-dead",
    async (ctx) => ({ body: await tenantOf(ctx).conveyor.retryDead(ctx.params.name!) }),
    "jobs:write",
  );
}
