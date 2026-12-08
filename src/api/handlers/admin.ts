import type { Scope, TagMatch } from "../../core/types.js";
import { NotFoundError, ValidationError } from "../../core/errors.js";
import type { ScheduleInput } from "../../scheduler/scheduler.js";
import type { Json } from "../../util/json.js";
import { asObject, bool, int, str, strArray } from "../../util/validate.js";
import { createToken, MAX_TOKEN_GRACE_SEC, revokeToken, rotateToken } from "../auth.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { deliveryView, scheduleView, tokenView, webhookView } from "../serialize.js";
import { MAX_SECRET_GRACE_SEC } from "../../webhooks/dispatcher.js";

export function registerScheduleRoutes(router: Router): void {
  const parse = (body: unknown, partial: boolean) => {
    const o = asObject(body);
    const overlap = str(o, "overlap");
    return {
      name: str(o, "name", { required: !partial }),
      queue: str(o, "queue", { required: !partial }),
      jobName: str(o, "jobName", { required: !partial }),
      cron: str(o, "cron", { required: !partial }),
      timezone: str(o, "timezone"),
      enabled: bool(o, "enabled"),
      overlap: overlap as "allow" | "skip" | undefined,
      payload: o.payload as Json | undefined,
      // The key of the jobs it enqueues: a string (checked by the scheduler, as a job's), or null
      // for none (on a PATCH: remove it).
      concurrencyKey: o.concurrencyKey === undefined ? undefined : (o.concurrencyKey as string | null),
      // Checked by the Scheduler: the tag rules (docs/tags.md).
      tags: (o.tags ?? undefined) as string[] | undefined,
    };
  };

  router.get("/v1/schedules", async (ctx) => ({ body: { items: (await tenantOf(ctx).scheduler.list()).map(scheduleView) } }), "jobs:read");

  router.post(
    "/v1/schedules",
    async (ctx) => {
      const input = parse(ctx.body, false);
      const s = await tenantOf(ctx).scheduler.create(input as ScheduleInput, actorOf(ctx));
      return { status: 201, body: scheduleView(s) };
    },
    "admin",
  );

  router.get(
    "/v1/schedules/:id",
    async (ctx) => {
      const { scheduler } = tenantOf(ctx);
      const s = await scheduler.get(ctx.params.id!);
      return { body: { ...scheduleView(s), upcoming: scheduler.upcoming(s).map((t) => new Date(t).toISOString()) } };
    },
    "jobs:read",
  );

  router.patch(
    "/v1/schedules/:id",
    async (ctx) => {
      const patch = Object.fromEntries(Object.entries(parse(ctx.body, true)).filter(([, v]) => v !== undefined));
      return { body: scheduleView(await tenantOf(ctx).scheduler.update(ctx.params.id!, patch, actorOf(ctx))) };
    },
    "admin",
  );

  router.delete(
    "/v1/schedules/:id",
    async (ctx) => {
      await tenantOf(ctx).scheduler.remove(ctx.params.id!, actorOf(ctx));
      return { status: 204 };
    },
    "admin",
  );

  router.post(
    "/v1/schedules/:id/trigger",
    async (ctx) => ({ status: 201, body: { jobId: await tenantOf(ctx).scheduler.trigger(ctx.params.id!) } }),
    "jobs:write",
  );
}

export function registerWebhookRoutes(router: Router): void {
  router.get("/v1/webhooks", async (ctx) => ({ body: { items: (await tenantOf(ctx).webhooks.list()).map((w) => webhookView(w)) } }), "admin");

  router.post(
    "/v1/webhooks",
    async (ctx) => {
      const o = asObject(ctx.body);
      const hook = await tenantOf(ctx).webhooks.create(
        {
          url: str(o, "url", { required: true })!,
          events: strArray(o, "events") ?? [],
          queues: strArray(o, "queues"),
          // Checked by the dispatcher, as a job list's tag filter (docs/tags.md).
          tags: (o.tags ?? undefined) as string[] | undefined,
          tagMatch: str(o, "tagMatch") as TagMatch | undefined,
          secret: str(o, "secret"),
        },
        actorOf(ctx),
      );
      return { status: 201, body: webhookView(hook, true) };
    },
    "admin",
  );

  // A new secret; the old one keeps signing (a second v1) for graceSeconds (default 24 hours).
  router.post(
    "/v1/webhooks/:id/rotate-secret",
    async (ctx) => {
      const o = ctx.body === undefined ? {} : asObject(ctx.body);
      const hook = await tenantOf(ctx).webhooks.rotateSecret(
        ctx.params.id!,
        { secret: str(o, "secret"), graceSeconds: int(o, "graceSeconds", { min: 0, max: MAX_SECRET_GRACE_SEC }) },
        actorOf(ctx),
      );
      return { body: webhookView(hook, true) };
    },
    "admin",
  );

  router.delete(
    "/v1/webhooks/:id",
    async (ctx) => {
      await tenantOf(ctx).webhooks.remove(ctx.params.id!, actorOf(ctx));
      return { status: 204 };
    },
    "admin",
  );

  router.get(
    "/v1/webhooks/:id/deliveries",
    async (ctx) => ({ body: { items: (await tenantOf(ctx).webhooks.deliveries(ctx.params.id!)).map(deliveryView) } }),
    "admin",
  );

  // Send a delivery again (typically a failed one), as a fresh delivery with its own attempts. Only
  // this tenant's webhooks' deliveries can be found.
  router.post(
    "/v1/webhooks/:id/deliveries/:deliveryId/redeliver",
    async (ctx) => ({ status: 201, body: deliveryView(await tenantOf(ctx).webhooks.redeliver(ctx.params.id!, ctx.params.deliveryId!)) }),
    "admin",
  );
}

/** An optional ISO-8601 time field, as ms since the epoch; null if given as null. */
export function timeField(o: Record<string, unknown>, key: string): number | null | undefined {
  if (o[key] === null) return null;
  const raw = str(o, key, { max: 64 });
  if (raw === undefined) return undefined;
  const ms = Date.parse(raw);
  if (Number.isNaN(ms)) throw new ValidationError(`${key} must be an ISO-8601 timestamp`);
  return ms;
}

export function registerTokenRoutes(router: Router): void {
  router.get("/v1/tokens", async (ctx) => ({ body: { items: (await tenantOf(ctx).conveyor.store.listTokens()).map(tokenView) } }), "admin");

  router.post(
    "/v1/tokens",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const o = asObject(ctx.body);
      const scopes = (strArray(o, "scopes") ?? []) as Scope[];
      const { token, secret } = await createToken(conveyor.store, str(o, "name", { required: true, max: 100 })!, scopes, conveyor.clock.now(), {
        expiresAt: timeField(o, "expiresAt"),
        actor: actorOf(ctx),
      });
      return { status: 201, body: { ...tokenView(token), secret } };
    },
    "admin",
  );

  // A new token with the same name and scopes; the old one works for graceSeconds more (default 0).
  router.post(
    "/v1/tokens/:id/rotate",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const o = ctx.body === undefined ? {} : asObject(ctx.body);
      const rotated = await rotateToken(conveyor.store, ctx.params.id!, conveyor.clock.now(), {
        graceSeconds: int(o, "graceSeconds", { min: 0, max: MAX_TOKEN_GRACE_SEC }),
        expiresAt: timeField(o, "expiresAt"),
        actor: actorOf(ctx),
      });
      return { status: 201, body: { ...tokenView(rotated.token), secret: rotated.secret, previous: tokenView(rotated.previous) } };
    },
    "admin",
  );

  router.delete(
    "/v1/tokens/:id",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const id = ctx.params.id;
      if (!id) throw new ValidationError("id is required");
      await revokeToken(conveyor.store, id, conveyor.clock.now(), actorOf(ctx));
      return { status: 204 };
    },
    "admin",
  );
}
