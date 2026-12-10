import { NotFoundError } from "../../core/errors.js";
import { asObject, bool, int } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { limitParam } from "./jobs.js";
import { breakerBody, groupView, withBreaker } from "../serialize.js";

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
      const { conveyor } = tenantOf(ctx);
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
