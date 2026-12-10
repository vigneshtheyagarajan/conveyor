import { NotFoundError } from "../../core/errors.js";
import { asObject, bool, int } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { breakerBody, withBreaker } from "../serialize.js";

export function registerQueueRoutes(router: Router): void {
  router.get(
    "/v1/queues",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const items = [];
      for (const q of await conveyor.listQueues()) items.push(await withBreaker(conveyor, q));
      return { body: { items } };
    },
    "jobs:read",
  );

  router.get(
    "/v1/queues/:name",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      return { body: await withBreaker(conveyor, await conveyor.queueStats(ctx.params.name!)) };
    },
    "jobs:read",
  );

  router.put(
    "/v1/queues/:name",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const o = asObject(ctx.body);
      const patch = {
        concurrency: int(o, "concurrency", { min: 0 }),
        rateLimitMax: int(o, "rateLimitMax", { min: 0 }),
        rateLimitIntervalMs: int(o, "rateLimitIntervalMs", { min: 0 }),
        defaultMaxAttempts: int(o, "defaultMaxAttempts", { min: 1, max: 100 }),
        paused: bool(o, "paused"),
      };
      const clean = Object.fromEntries(Object.entries(patch).filter(([, v]) => v !== undefined));
      return { body: await withBreaker(conveyor, await conveyor.updateQueue(ctx.params.name!, clean, actorOf(ctx))) };
    },
    "admin",
  );

  router.post(
    "/v1/queues/:name/pause",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      return { body: await withBreaker(conveyor, await conveyor.pause(ctx.params.name!, actorOf(ctx))) };
    },
    "admin",
  );
  router.post(
    "/v1/queues/:name/resume",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      return { body: await withBreaker(conveyor, await conveyor.resume(ctx.params.name!, actorOf(ctx))) };
    },
    "admin",
  );

  router.post(
    "/v1/queues/:name/retry-dead",
    async (ctx) => ({ body: await tenantOf(ctx).conveyor.retryDead(ctx.params.name!) }),
    "jobs:write",
  );

  // The queue's circuit breaker (docs/circuit-breaker.md). Each change is audited as queue.update.

  router.get(
    "/v1/queues/:name/breaker",
    async (ctx) => {
      const name = ctx.params.name!;
      const view = await tenantOf(ctx).conveyor.breaker(name);
      if (!view) throw new NotFoundError(`queue ${name} has no circuit breaker`);
      return { body: breakerBody(name, view) };
    },
    "jobs:read",
  );

  // Turn it on, or change some of its settings: the others are kept (defaults for a new one).
  router.put(
    "/v1/queues/:name/breaker",
    async (ctx) => {
      const name = ctx.params.name!;
      const view = await tenantOf(ctx).conveyor.setBreaker(name, asObject(ctx.body), actorOf(ctx));
      return { body: breakerBody(name, view) };
    },
    "admin",
  );

  // Turn it off: its state is deleted, and its queue's jobs are handed out as without one.
  router.delete(
    "/v1/queues/:name/breaker",
    async (ctx) => {
      await tenantOf(ctx).conveyor.removeBreaker(ctx.params.name!, actorOf(ctx));
      return { status: 204 };
    },
    "admin",
  );

  router.post(
    "/v1/queues/:name/breaker/force-open",
    async (ctx) => {
      const name = ctx.params.name!;
      return { body: breakerBody(name, await tenantOf(ctx).conveyor.forceOpenBreaker(name, actorOf(ctx))) };
    },
    "admin",
  );

  router.post(
    "/v1/queues/:name/breaker/reset",
    async (ctx) => {
      const name = ctx.params.name!;
      return { body: breakerBody(name, await tenantOf(ctx).conveyor.resetBreaker(name, actorOf(ctx))) };
    },
    "admin",
  );
}
