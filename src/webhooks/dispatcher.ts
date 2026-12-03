import { randomBytes, randomUUID } from "node:crypto";
import type { Conveyor } from "../core/conveyor.js";
import { NotFoundError, ValidationError } from "../core/errors.js";
import { NAME_PATTERN } from "../util/validate.js";
import { AddressNotAllowedError } from "./address.js";
import type { TenantId } from "../core/tenant.js";
import { checkUrl, checkUrlAndResolve, guardedFetch, systemResolver, type FetchLike, type Resolver } from "./transport.js";
import type { EventName } from "../core/events.js";
import { ALL_EVENTS } from "../core/events.js";
import type { Logger } from "../core/logger.js";
import { flowStatus, stateCounts } from "../core/flow.js";
import { LIBRARY_ACTOR, type AuditActor, type FlowOutcome, type Job, type Webhook, type WebhookDelivery } from "../core/types.js";
import { backoffDelay } from "../util/backoff.js";
import { checkSecret, SIGNATURE_HEADER, sign } from "./signing.js";

export interface WebhookInput {
  url: string;
  events: string[];
  queues?: string[];
  secret?: string;
}

export type { FetchLike } from "./transport.js";

/** At most this many queues per webhook. */
export const MAX_WEBHOOK_QUEUES = 100;
/** How long the replaced secret keeps signing after a rotation, by default (24 hours), and at most (30 days). */
export const DEFAULT_SECRET_GRACE_SEC = 24 * 60 * 60;
export const MAX_SECRET_GRACE_SEC = 30 * 24 * 60 * 60;

export interface RotateSecretInput {
  /** The new secret (MIN_SECRET_BYTES or more); generated if not given. */
  secret?: string;
  /** How long the old secret keeps signing too, in seconds (0: stop at once). Default DEFAULT_SECRET_GRACE_SEC. */
  graceSeconds?: number;
}

/** At most this many pending deliveries are resumed by start(). */
const RESUME_LIMIT = 10_000;

const JOB_EVENTS = [
  "job.enqueued",
  "job.completed",
  "job.failed",
  "job.retrying",
  "job.dead",
  "job.cancelled",
] as const satisfies readonly EventName[];

const FLOW_EVENTS = ["flow.completed", "flow.failed"] as const satisfies readonly EventName[];

/** The events a webhook can subscribe to (or "*" for all of them). */
export const WEBHOOK_EVENTS: readonly EventName[] = [...JOB_EVENTS, ...FLOW_EVENTS];

export interface WebhookDispatcherOptions {
  /** How often to look for flow verdicts to deliver, recorded by this or any other process. Default 1000. */
  flowPollMs?: number;
  /**
   * How host names are resolved, when a webhook is registered and when a delivery connects
   * (dns.lookup by default). Tests replace it to point names at chosen addresses.
   */
  resolve?: Resolver;
}

// Delivers job lifecycle events and flow verdicts to registered HTTP endpoints.
//
// Job events are delivered from this process's event bus, so only changes made in this process
// are sent (KB-23). Flow verdicts are delivered from the database instead: the transition that
// decides a verdict records it in flow_events, in the same transaction, whichever process it
// runs in, and every dispatcher polls for unclaimed verdicts. A dispatcher claims a verdict and
// stores its deliveries in one transaction, so each verdict is delivered once, however many
// processes record or dispatch.
export class WebhookDispatcher {
  private offs: (() => void)[] = [];
  private logger: Logger;
  private inflight = new Set<Promise<void>>();
  private retryTimers = new Set<NodeJS.Timeout>();
  /** Each tenant's webhooks, read at most every 5 seconds. */
  private cache = new Map<TenantId, { at: number; hooks: Webhook[] }>();
  private flowTimer?: NodeJS.Timeout;
  private polling = false;
  private pollAgain = false;

  private fetchImpl: FetchLike;
  private resolve: Resolver;

  /**
   * `fetchImpl` replaces the transport (tests). The default one checks the address it connects
   * to (see transport.ts); a replacement gets the URL checks that need no DNS, but it is up to it
   * what it connects to.
   */
  constructor(
    private conveyor: Conveyor,
    fetchImpl?: FetchLike,
    private opts: WebhookDispatcherOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "webhooks" });
    this.resolve = opts.resolve ?? systemResolver;
    this.fetchImpl = fetchImpl ?? guardedFetch({ ...this.policy(), resolve: this.resolve });
  }

  private policy() {
    return { allowPrivate: this.conveyor.config.webhookAllowPrivate, requireHttps: this.conveyor.config.webhookRequireHttps };
  }

  start(): void {
    for (const event of JOB_EVENTS) {
      this.offs.push(
        this.conveyor.events.on(event, (...args: unknown[]) => {
          this.track(this.dispatch(event, args[0] as Job));
        }),
      );
    }
    // A verdict recorded in this process is picked up at once; others at the next poll.
    for (const event of FLOW_EVENTS) this.offs.push(this.conveyor.events.on(event, () => this.pollFlows()));
    this.flowTimer = setInterval(() => this.pollFlows(), this.opts.flowPollMs ?? 1000);
    this.flowTimer.unref();
    this.track(this.resumePending());
    this.pollFlows();
  }

  /** Start delivering pending flow verdicts, unless that is already running (then run again after it). */
  private pollFlows(): void {
    if (this.polling) {
      this.pollAgain = true;
      return;
    }
    this.polling = true;
    this.track(
      this.deliverFlowOutcomes()
        .then(() => undefined)
        .finally(() => {
          this.polling = false;
          if (this.pollAgain) {
            this.pollAgain = false;
            this.pollFlows();
          }
        }),
    );
  }

  /**
   * Deliver every flow verdict no dispatcher has claimed yet. Returns how many this call
   * claimed; a verdict another dispatcher claimed first is left to it.
   */
  async deliverFlowOutcomes(): Promise<number> {
    const batch = 100;
    let claimed = 0;
    for (;;) {
      // Across tenants: each verdict is delivered to its own tenant's webhooks.
      const pending = await this.conveyor.system.listPendingFlowOutcomes(batch);
      for (const outcome of pending) if (await this.deliverFlowOutcome(outcome)) claimed++;
      if (pending.length < batch) return claimed;
    }
  }

  private async deliverFlowOutcome(outcome: FlowOutcome): Promise<boolean> {
    const { clock } = this.conveyor;
    const store = this.conveyor.system.forTenant(outcome.tenantId);
    const jobs = await store.listFlowJobs(outcome.flowId);
    const queues = new Set(jobs.map((j) => j.queue));
    // A webhook limited to some queues gets a flow's events if any of its jobs is in one.
    const hooks = (await this.hooks(outcome.tenantId)).filter(
      (h) =>
        h.enabled &&
        (h.events.includes("*") || h.events.includes(outcome.event)) &&
        (h.queues.length === 0 || h.queues.some((q) => queues.has(q))),
    );
    const now = clock.now();
    const body = JSON.stringify({
      id: randomUUID(),
      event: outcome.event,
      createdAt: new Date(now).toISOString(),
      data: {
        id: outcome.flowId,
        reason: outcome.reason,
        jobId: outcome.jobId,
        at: new Date(outcome.at).toISOString(),
        status: flowStatus(jobs),
        counts: stateCounts(jobs),
        jobs: jobs.map((j) => ({ id: j.id, key: j.flowKey, queue: j.queue, name: j.name, state: j.state })),
      },
    });
    const deliveries = hooks.map((hook) => newDelivery(hook.id, outcome.event, body, now));
    if (!(await store.claimFlowOutcome(outcome.flowId, now, deliveries))) return false;
    await Promise.all(deliveries.map((d, i) => this.attempt(hooks[i]!, d)));
    return true;
  }

  /**
   * Pick up deliveries that were still pending when the process last stopped, each at its
   * stored next attempt time (immediately if that has passed).
   */
  private async resumePending(): Promise<void> {
    const pending = await this.conveyor.system.findPendingDeliveries(RESUME_LIMIT);
    if (pending.length === RESUME_LIMIT) {
      this.logger.warn("more pending webhook deliveries than can be resumed at once", { resumed: RESUME_LIMIT });
    }
    const now = this.conveyor.clock.now();
    for (const delivery of pending) {
      const { tenantId, ...rest } = delivery;
      this.scheduleRetry(tenantId, delivery.webhookId, rest, Math.max(0, (delivery.nextAttemptAt ?? now) - now));
    }
    if (pending.length) this.logger.info("resuming pending webhook deliveries", { count: pending.length });
  }

  private scheduleRetry(tenantId: TenantId, webhookId: string, delivery: WebhookDelivery, delayMs: number): void {
    const t = setTimeout(() => {
      this.retryTimers.delete(t);
      this.track(this.retry(tenantId, webhookId, delivery));
    }, delayMs);
    t.unref();
    this.retryTimers.add(t);
  }

  async stop(): Promise<void> {
    this.offs.forEach((off) => off());
    this.offs = [];
    if (this.flowTimer) clearInterval(this.flowTimer);
    this.flowTimer = undefined;
    this.retryTimers.forEach(clearTimeout);
    this.retryTimers.clear();
    await Promise.allSettled([...this.inflight]);
  }

  private track(p: Promise<void>): void {
    this.inflight.add(p);
    p.catch((err) => this.logger.error("webhook dispatch failed", { err })).finally(() => this.inflight.delete(p));
  }

  /** A tenant's webhooks (only that tenant's: a job's events never reach another tenant's webhooks). */
  private async hooks(tenantId: TenantId): Promise<Webhook[]> {
    const now = Date.now();
    let cached = this.cache.get(tenantId);
    if (!cached || now - cached.at > 5000) {
      cached = { at: now, hooks: await this.conveyor.system.forTenant(tenantId).listWebhooks() };
      this.cache.set(tenantId, cached);
    }
    return cached.hooks;
  }

  /** Forget the cached webhooks (of one tenant, or all). */
  invalidate(tenantId?: TenantId): void {
    if (tenantId === undefined) this.cache.clear();
    else this.cache.delete(tenantId);
  }

  /** Deliver a job event to the webhooks of the job's tenant. */
  async dispatch(event: EventName, job: Job): Promise<void> {
    const hooks = (await this.hooks(job.tenantId)).filter(
      (h) =>
        h.enabled &&
        (h.events.includes("*") || h.events.includes(event)) &&
        (h.queues.length === 0 || h.queues.includes(job.queue)),
    );
    if (hooks.length === 0) return;
    const now = this.conveyor.clock.now();
    const body = JSON.stringify({
      id: randomUUID(),
      event,
      createdAt: new Date(now).toISOString(),
      data: {
        id: job.id,
        queue: job.queue,
        name: job.name,
        state: job.state,
        attempts: job.attempts,
        result: job.result,
        lastError: job.lastError,
      },
    });
    await Promise.all(
      hooks.map(async (hook) => {
        const delivery = newDelivery(hook.id, event, body, now);
        await this.conveyor.system.forTenant(hook.tenantId).insertDelivery(delivery);
        await this.attempt(hook, delivery);
      }),
    );
  }

  private async attempt(hook: Webhook, delivery: WebhookDelivery): Promise<void> {
    const { config, clock } = this.conveyor;
    const store = this.conveyor.system.forTenant(hook.tenantId);
    delivery.attempts++;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), config.webhookTimeoutMs);
    try {
      // Checked again at every attempt: the webhook may predate the checks, or the settings changed.
      checkUrl(hook.url, this.policy());
      const ts = Math.floor(clock.now() / 1000);
      const res = await this.fetchImpl(hook.url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "user-agent": "conveyor-webhooks/1",
          [SIGNATURE_HEADER]: sign(signingSecrets(hook, clock.now()), delivery.body, ts),
          "conveyor-delivery": delivery.id,
          "conveyor-event": delivery.event,
        },
        body: delivery.body,
        signal: controller.signal,
        // A redirect counts as a failure: following it would send the signed body somewhere else.
        redirect: "manual",
      });
      // The body is never needed; release it (and its connection) now.
      await res.body?.cancel().catch(() => undefined);
      delivery.lastStatusCode = res.status;
      if (res.status >= 200 && res.status <= 299) {
        delivery.status = "succeeded";
        delivery.lastError = null;
        delivery.nextAttemptAt = null;
      } else if (res.status >= 300 && res.status <= 399) {
        delivery.lastError = `HTTP ${res.status}: redirects are not followed`;
      } else {
        delivery.lastError = `HTTP ${res.status}`;
      }
    } catch (err) {
      delivery.lastError = deliveryError(err, controller.signal.aborted, config.webhookTimeoutMs);
    } finally {
      clearTimeout(timer);
    }

    const now = clock.now();
    delivery.updatedAt = now;
    if (delivery.status !== "succeeded") {
      if (delivery.attempts >= config.webhookMaxAttempts) {
        delivery.status = "failed";
        delivery.nextAttemptAt = null;
        this.logger.warn("webhook delivery failed permanently", { webhookId: hook.id, deliveryId: delivery.id });
      } else {
        const delay = backoffDelay({ type: "exponential", baseMs: 2000, maxMs: 300_000, jitter: true }, delivery.attempts);
        delivery.nextAttemptAt = now + delay;
        this.scheduleRetry(hook.tenantId, hook.id, delivery, delay);
      }
    }
    await store.updateDelivery(delivery);
  }

  /** Retry with the webhook's current state; give up quietly if it was deleted or disabled. */
  private async retry(tenantId: TenantId, webhookId: string, delivery: WebhookDelivery): Promise<void> {
    const hook = await this.conveyor.system.forTenant(tenantId).getWebhook(webhookId);
    if (!hook || !hook.enabled) {
      this.logger.info("webhook removed or disabled; not retrying", { webhookId, deliveryId: delivery.id });
      return;
    }
    await this.attempt(hook, delivery);
  }

  async create(input: WebhookInput, c: Conveyor = this.conveyor, actor: AuditActor = LIBRARY_ACTOR): Promise<Webhook> {
    if (!Array.isArray(input.events) || input.events.length === 0) {
      throw new ValidationError("events must be a non-empty array");
    }
    if (input.events.length > WEBHOOK_EVENTS.length + 1) throw new ValidationError(`events can list at most ${WEBHOOK_EVENTS.length + 1} events`);
    if (new Set(input.events).size !== input.events.length) throw new ValidationError("events must not repeat an event");
    const queues = input.queues ?? [];
    if (!Array.isArray(queues)) throw new ValidationError("queues must be an array");
    if (queues.length > MAX_WEBHOOK_QUEUES) throw new ValidationError(`queues can list at most ${MAX_WEBHOOK_QUEUES} queues`);
    for (const q of queues) if (typeof q !== "string" || !NAME_PATTERN.test(q)) throw new ValidationError(`invalid queue name ${JSON.stringify(q)}`);
    if (new Set(queues).size !== queues.length) throw new ValidationError("queues must not repeat a queue");
    if (input.secret !== undefined) checkGivenSecret(input.secret);
    for (const e of input.events) {
      if (e === "*" || (WEBHOOK_EVENTS as readonly string[]).includes(e)) continue;
      if (ALL_EVENTS.includes(e as EventName)) {
        // A real event, but only job lifecycle events and flow verdicts are sent to webhooks.
        throw new ValidationError(`event ${e} is not delivered to webhooks; use one of ${WEBHOOK_EVENTS.join(", ")} or *`);
      }
      throw new ValidationError(`unknown event ${e}`);
    }
    // Last, as it may resolve the host name.
    const url = await checkUrlAndResolve(input.url, this.policy(), this.resolve);
    const hook: Webhook = {
      tenantId: c.tenant,
      id: randomUUID(),
      url: url.toString(),
      secret: input.secret ?? newSecret(),
      events: input.events,
      queues,
      enabled: true,
      createdAt: c.clock.now(),
      previousSecret: null,
      previousSecretExpiresAt: null,
    };
    await c.store.insertWebhook(hook, { actor, action: "webhook.create", targetId: hook.id, at: hook.createdAt });
    this.invalidate(c.tenant);
    return hook;
  }

  /**
   * Give a webhook a new secret. Deliveries are signed with both the new and the old secret until
   * the grace period ends, so a receiver can switch to the new secret whenever it likes within it.
   * Returns the webhook with its new secret.
   */
  async rotateSecret(id: string, input: RotateSecretInput = {}, c: Conveyor = this.conveyor, actor: AuditActor = LIBRARY_ACTOR): Promise<Webhook> {
    if (input.secret !== undefined) checkGivenSecret(input.secret);
    const grace = input.graceSeconds ?? DEFAULT_SECRET_GRACE_SEC;
    if (!Number.isInteger(grace) || grace < 0 || grace > MAX_SECRET_GRACE_SEC) {
      throw new ValidationError(`graceSeconds must be an integer from 0 to ${MAX_SECRET_GRACE_SEC}`);
    }
    const now = c.clock.now();
    const hook = await c.store.rotateWebhookSecret(id, input.secret ?? newSecret(), grace === 0 ? null : now + grace * 1000, {
      actor,
      action: "webhook.rotate_secret",
      targetId: id,
      at: now,
    });
    if (!hook) throw new NotFoundError(`webhook ${id} not found`);
    this.invalidate(c.tenant);
    return hook;
  }

  async remove(id: string, c: Conveyor = this.conveyor, actor: AuditActor = LIBRARY_ACTOR): Promise<void> {
    if (!(await c.store.deleteWebhook(id, { actor, action: "webhook.delete", targetId: id, at: c.clock.now() }))) throw new NotFoundError(`webhook ${id} not found`);
    this.invalidate(c.tenant);
  }

  list(c: Conveyor = this.conveyor): Promise<Webhook[]> {
    return c.store.listWebhooks();
  }

  async deliveries(id: string, limit = 50, c: Conveyor = this.conveyor): Promise<WebhookDelivery[]> {
    if (!(await c.store.getWebhook(id))) throw new NotFoundError(`webhook ${id} not found`);
    return c.store.listDeliveries(id, limit);
  }

  /**
   * Managing one tenant's webhooks (what the API uses, per request): `conveyor` is that tenant's.
   * Delivery stays with this dispatcher, which serves every tenant.
   */
  forTenant(conveyor: Conveyor): TenantWebhooks {
    return {
      create: (input, actor) => this.create(input, conveyor, actor),
      rotateSecret: (id, input, actor) => this.rotateSecret(id, input, conveyor, actor),
      remove: (id, actor) => this.remove(id, conveyor, actor),
      list: () => this.list(conveyor),
      deliveries: (id, limit) => this.deliveries(id, limit, conveyor),
    };
  }
}

function newSecret(): string {
  return "whsec_" + randomBytes(24).toString("base64url");
}

/** A secret given through the API: long enough to resist guessing, short enough to be sane. */
function checkGivenSecret(secret: unknown): void {
  if (typeof secret !== "string") throw new ValidationError("secret must be a string");
  try {
    checkSecret(secret);
  } catch (err) {
    throw new ValidationError((err as Error).message);
  }
}

/** The secrets a delivery is signed with now: the current one, and the previous one during its grace period. */
export function signingSecrets(hook: Webhook, now: number): string[] {
  const previous = hook.previousSecret && hook.previousSecretExpiresAt !== null && hook.previousSecretExpiresAt > now ? [hook.previousSecret] : [];
  return [hook.secret, ...previous];
}

/** What a failed attempt records: short, and without internal detail beyond the refused address. */
function deliveryError(err: unknown, timedOut: boolean, timeoutMs: number): string {
  if (timedOut) return `timed out after ${timeoutMs}ms`;
  if (err instanceof AddressNotAllowedError || (err instanceof ValidationError && /not allowed/.test(err.message))) return `refused: ${(err as Error).message}`;
  if (err instanceof ValidationError) return `refused: ${err.message}`;
  const e = err as { code?: string; cause?: { code?: string }; message?: string };
  const code = e.code ?? e.cause?.code;
  return code ? `request failed (${code})` : `request failed: ${e.message ?? String(err)}`;
}

function newDelivery(webhookId: string, event: string, body: string, now: number): WebhookDelivery {
  return {
    id: randomUUID(),
    webhookId,
    event,
    body,
    status: "pending",
    attempts: 0,
    lastStatusCode: null,
    lastError: null,
    nextAttemptAt: now,
    createdAt: now,
    updatedAt: now,
  };
}

/** One tenant's webhooks (see WebhookDispatcher.forTenant). */
export interface TenantWebhooks {
  create(input: WebhookInput, actor?: AuditActor): Promise<Webhook>;
  rotateSecret(id: string, input?: RotateSecretInput, actor?: AuditActor): Promise<Webhook>;
  remove(id: string, actor?: AuditActor): Promise<void>;
  list(): Promise<Webhook[]>;
  deliveries(id: string, limit?: number): Promise<WebhookDelivery[]>;
}
