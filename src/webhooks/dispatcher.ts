import { randomBytes, randomUUID } from "node:crypto";
import type { Conveyor } from "../core/conveyor.js";
import { NotFoundError, ValidationError } from "../core/errors.js";
import { NAME_PATTERN } from "../util/validate.js";
import { AddressNotAllowedError } from "./address.js";
import type { TenantId } from "../core/tenant.js";
import { checkUrl, checkUrlAndResolve, guardedFetch, systemResolver, type FetchLike, type Resolver } from "./transport.js";
import type { EventName } from "../core/events.js";
import { ALL_EVENTS, WORKER_EVENTS } from "../core/events.js";
import type { Logger } from "../core/logger.js";
import { flowStatus, stateCounts } from "../core/flow.js";
import { LIBRARY_ACTOR, type AuditActor, type BatchFinish, type BatchRetried, type Job, type TagMatch, type Webhook, type WebhookDelivery } from "../core/types.js";
import { checkTagFilter } from "../storage/shared.js";
import { webhookConsumer, type MetricIncrements, type StoredEvent, type TenantDelivery } from "../storage/store.js";
import { METRICS, observe } from "../metrics/fold.js";
import { childTraceparent } from "../util/traceparent.js";
import type { Json } from "../util/json.js";
import { eventMatches, isBatchEvent, isFlowEvent, loadFlows, MissingFlow } from "../events/filter.js";
import { backoffDelay } from "../util/backoff.js";
import { checkSecret, SIGNATURE_HEADER, sign } from "./signing.js";

export interface WebhookInput {
  url: string;
  events: string[];
  queues?: string[];
  /** Only events of jobs with these tags (see Webhook.tags); at most MAX_FILTER_TAGS. */
  tags?: string[];
  /** How `tags` match: "all" (the default) or "any". */
  tagMatch?: TagMatch;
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

const JOB_EVENTS = [
  "job.enqueued",
  "job.completed",
  "job.failed",
  "job.retrying",
  "job.dead",
  "job.cancelled",
  // A job taken back from a stale worker, or handed over at a drain deadline (its data says why).
  "job.released",
  "job.expired",
] as const satisfies readonly EventName[];

const FLOW_EVENTS = ["flow.completed", "flow.failed"] as const satisfies readonly EventName[];

const BATCH_EVENTS = ["batch.completed", "batch.failed", "batch.cancelled", "batch.retried"] as const satisfies readonly EventName[];

/** A concurrency group's limit set (or changed), or removed. */
const GROUP_EVENTS = ["group.limit_set", "group.limit_removed"] as const satisfies readonly EventName[];

/** A queue's circuit breaker opening and closing (queue.paused / queue.resumed are not delivered). */
const BREAKER_EVENTS = ["queue.breaker_opened", "queue.breaker_closed"] as const satisfies readonly EventName[];

/** The events a webhook can subscribe to (or "*" for all of them). */
export const WEBHOOK_EVENTS: readonly EventName[] = [...JOB_EVENTS, ...FLOW_EVENTS, ...BATCH_EVENTS, ...WORKER_EVENTS, ...GROUP_EVENTS, ...BREAKER_EVENTS];

/** The header with the event's stable id: the same for every delivery (and redelivery) of an event. */
export const EVENT_ID_HEADER = "conveyor-event-id";

export interface WebhookDispatcherOptions {
  /**
   * How host names are resolved, when a webhook is registered and when a delivery connects
   * (dns.lookup by default). Tests replace it to point names at chosen addresses.
   */
  resolve?: Resolver;
  /** How often fan-out and delivery look for work. Default: the config's eventPollMs. */
  pollMs?: number;
  /** Events read per webhook per fan-out pass. Default 200. */
  batchSize?: number;
  /** Deliveries leased per delivery pass (sent concurrently). Default 20. */
  claimSize?: number;
  /** Jitter source for retry delays (tests pass a fixed one). */
  random?: () => number;
}

/** Counters of what this dispatcher did (for metrics). */
export interface DispatcherStats {
  /** Delivery rows created by fan-out. */
  fannedOut: number;
  /** Attempts answered 2xx. */
  succeeded: number;
  /** Attempts that failed (non-2xx, network error, timeout). */
  failed: number;
  /** Deliveries that ran out of attempts. */
  dead: number;
  /** Results not recorded because this dispatcher's lease had expired and was taken over. */
  leaseLost: number;
}

// Delivers events from the event log to registered HTTP endpoints. Runs in `serve` only.
//
// Fan-out: every webhook is a consumer of the event log (its cursor, webhookConsumer(id), is
// created with it, after the last position: a webhook gets only events after its creation). A
// pass reads each webhook's next events and, in the transaction that moves its cursor, writes a
// pending delivery for each event it subscribes to (Store.consumeEvents): a crash can neither
// skip nor duplicate an event. Several dispatchers (several `serve` processes) can run: a cursor
// is held by one at a time.
//
// Delivery: a pass leases due deliveries (Store.claimDeliveries: the attempt is counted, the
// lease carries a token), sends them, and records each outcome only while still holding the
// lease (Store.finishDelivery): a dispatcher whose lease expired (it stalled, or died and another
// took over) can't record anything. A failed attempt is retried after an exponential delay with
// jitter; after webhookMaxAttempts the delivery is dead. Within one webhook, deliveries of one
// job (or flow, queue, schedule) go in log order. Delivery is at least once: a dispatcher that
// dies after sending but before recording is followed by a second send of the same delivery, with
// the same event id (the `conveyor-event-id` header, and `id` in the body), for receivers to dedupe.
//
// Nothing here runs in the transactions that change jobs: fan-out reads the log afterwards.
export class WebhookDispatcher {
  readonly stats: DispatcherStats = { fannedOut: 0, succeeded: 0, failed: 0, dead: 0, leaseLost: 0 };
  private logger: Logger;
  private running = false;
  private loopDone?: Promise<void>;
  private wakeUp?: () => void;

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

  /** How long a delivery stays leased: longer than an attempt can take (its timeout), with room. */
  get leaseMs(): number {
    return 2 * this.conveyor.config.webhookTimeoutMs + 1000;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loopDone = this.loop();
  }

  /** Stop the loop; resolves once the pass in progress (and its requests) has finished. */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wakeUp?.();
    await this.loopDone;
  }

  private async loop(): Promise<void> {
    const pollMs = this.opts.pollMs ?? this.conveyor.config.eventPollMs;
    while (this.running) {
      let busy = false;
      try {
        busy = (await this.fanOut()) > 0;
        busy = (await this.deliverDue()) > 0 || busy;
      } catch (err) {
        this.logger.error("webhook dispatch failed", { err });
      }
      if (!this.running) break;
      if (busy) continue;
      await new Promise<void>((resolve) => {
        const done = () => {
          clearTimeout(t);
          this.wakeUp = undefined;
          resolve();
        };
        const t = setTimeout(done, pollMs);
        t.unref();
        this.wakeUp = done;
      });
    }
  }

  /**
   * One fan-out pass: for each webhook behind the end of the log, turn its next events into
   * pending deliveries and move its cursor, in one transaction. A webhook without a cursor (made
   * before the event log existed) gets one from the oldest event left. A disabled webhook's cursor
   * moves on without deliveries. Returns how many events were read (stats.fannedOut counts the
   * deliveries made of them).
   */
  async fanOut(): Promise<number> {
    const { system, clock } = this.conveyor;
    const last = await system.lastEventPosition();
    // Every tenant's consumers (a webhook's cursor belongs to its tenant), by tenant and name.
    const cursors = new Map((await system.listConsumers()).map((c) => [`${c.tenantId}\u0000${c.name}`, c.position]));
    let read = 0;
    // Only the webhooks of active tenants: a suspended tenant's keep their cursors and deliveries until it is back.
    for (const hook of await system.listAllWebhooks()) {
      const name = webhookConsumer(hook.id);
      const position = cursors.get(`${hook.tenantId}\u0000${name}`) ?? (await system.forTenant(hook.tenantId).registerConsumer(name, "start", clock.now())).position;
      if (position >= last) continue;
      const res = await this.fanOutTo(hook, name, position);
      read += res.read;
      this.stats.fannedOut += res.created;
    }
    return read;
  }

  private async fanOutTo(hook: Webhook, name: string, position: number): Promise<{ read: number; created: number }> {
    const { clock } = this.conveyor;
    // The webhook's tenant's view: it is handed that tenant's events only, and its deliveries are written for its webhooks only.
    const store = this.conveyor.system.forTenant(hook.tenantId);
    const batch = this.opts.batchSize ?? 200;
    for (let attempt = 0; attempt < 3; attempt++) {
      // The flows of the flow events ahead, read before the transaction (the handler can't read).
      const flows = await loadFlows(store, await store.listEvents({ after: position, limit: batch }));
      const now = clock.now();
      let made = 0; // set, not added to: the handler runs again if the transaction is retried
      try {
        const res = await store.consumeEvents(
          name,
          batch,
          (events) => {
            const deliveries = hook.enabled ? events.flatMap((e) => this.deliveryFor(hook, e, flows, now) ?? []) : [];
            made = deliveries.length;
            return { deliveries };
          },
          now,
        );
        return res.status === "consumed" ? { read: res.events.length, created: made } : { read: 0, created: 0 };
      } catch (err) {
        // Another dispatcher moved the cursor between the look ahead and the transaction, onto
        // flow events not looked at: look again.
        if (!(err instanceof MissingFlow)) throw err;
        position = (await store.listConsumers()).find((c) => c.name === name)?.position ?? position;
      }
    }
    return { read: 0, created: 0 };
  }

  /**
   * Whether `hook` wants `event`: one that is sent to webhooks at all, and that the webhook's
   * filter (its event types and queues) wants (eventMatches, as for the event stream).
   */
  private matches(hook: Webhook, e: StoredEvent, flows: Map<string, Job[]>): boolean {
    return (WEBHOOK_EVENTS as readonly string[]).includes(e.type) && eventMatches(hook, e, flows);
  }

  private deliveryFor(hook: Webhook, e: StoredEvent, flows: Map<string, Job[]>, now: number): WebhookDelivery | undefined {
    if (!this.matches(hook, e, flows)) return undefined;
    return {
      id: randomUUID(),
      webhookId: hook.id,
      event: e.type,
      body: deliveryBody(e, flows),
      status: "pending",
      attempts: 0,
      lastStatusCode: null,
      lastError: null,
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
      eventUid: e.uid,
      orderKey: e.orderKey,
      seq: e.position,
      traceparent: e.traceparent,
    };
  }

  /** One delivery pass: lease due deliveries, send them, record the outcomes. Returns how many were sent. */
  async deliverDue(): Promise<number> {
    const { system, clock, config } = this.conveyor;
    const token = randomUUID();
    // Across tenants (their active ones): each delivery comes with its webhook's tenant.
    const claimed = await system.claimDeliveries({
      now: clock.now(),
      limit: this.opts.claimSize ?? 20,
      leaseMs: this.leaseMs,
      leaseToken: token,
      maxAttempts: config.webhookMaxAttempts,
    });
    if (claimed.length === 0) return 0;
    const hooks = new Map((await system.listAllWebhooks()).map((h) => [h.id, h]));
    await Promise.all(claimed.map(({ tenantId: _tenant, ...d }) => this.attempt(hooks.get(d.webhookId), d, token)));
    return claimed.length;
  }

  /** Send one leased delivery (its attempt already counted) and record the outcome under the lease. */
  private async attempt(hook: Webhook | undefined, delivery: WebhookDelivery, token: string): Promise<void> {
    const { config, clock, system } = this.conveyor;
    if (!hook) return; // deleted since the claim: its deliveries went with it
    // The webhook's tenant's view: the outcome is written only for a delivery of its webhooks.
    const store = system.forTenant(hook.tenantId);
    const outcome = { ...delivery };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), config.webhookTimeoutMs);
    let ok = false;
    // The event's trace, with a span of this attempt's own.
    const traceparent = delivery.traceparent ? childTraceparent(delivery.traceparent) : null;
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
          ...(delivery.eventUid ? { [EVENT_ID_HEADER]: delivery.eventUid } : {}),
          ...(traceparent ? { traceparent } : {}),
        },
        body: delivery.body,
        signal: controller.signal,
        // A redirect counts as a failure: following it would send the signed body somewhere else.
        redirect: "manual",
      });
      // The body is never needed; release it (and its connection) now.
      await res.body?.cancel().catch(() => undefined);
      outcome.lastStatusCode = res.status;
      ok = res.status >= 200 && res.status <= 299;
      if (ok) outcome.lastError = null;
      else if (res.status >= 300 && res.status <= 399) outcome.lastError = `HTTP ${res.status}: redirects are not followed`;
      else outcome.lastError = `HTTP ${res.status}`;
    } catch (err) {
      outcome.lastError = deliveryError(err, controller.signal.aborted, config.webhookTimeoutMs);
    } finally {
      clearTimeout(timer);
    }
    const now = clock.now();
    outcome.updatedAt = now;
    if (ok) {
      outcome.status = "succeeded";
      outcome.nextAttemptAt = null;
      this.stats.succeeded++;
    } else if (delivery.attempts >= config.webhookMaxAttempts) {
      outcome.status = "dead";
      outcome.nextAttemptAt = null;
      this.stats.failed++;
    } else {
      const delay = backoffDelay(
        { type: "exponential", baseMs: config.webhookRetryBaseMs, maxMs: config.webhookRetryMaxMs, jitter: true },
        delivery.attempts,
        this.opts.random,
      );
      outcome.nextAttemptAt = now + delay;
      this.stats.failed++;
    }
    if (!(await store.finishDelivery(outcome, token, ok ? this.latency(hook.tenantId, delivery, now) : undefined))) {
      this.stats.leaseLost++;
      this.logger.warn("webhook delivery's lease was lost before its outcome was recorded; another dispatcher has it", {
        webhookId: hook.id,
        deliveryId: delivery.id,
      });
      return;
    }
    if (outcome.status === "dead") {
      this.stats.dead++;
      this.logger.warn("webhook delivery failed permanently", { webhookId: hook.id, deliveryId: delivery.id, attempts: delivery.attempts });
    }
  }

  /** A delivered event's latency (from the event to now), for the folded metrics; by the event's queue. */
  private latency(tenantId: TenantId, delivery: WebhookDelivery, now: number): MetricIncrements | undefined {
    let body: { createdAt?: string; data?: { queue?: unknown } };
    try {
      body = JSON.parse(delivery.body) as typeof body;
    } catch {
      return undefined;
    }
    const at = body.createdAt ? Date.parse(body.createdAt) : NaN;
    if (!delivery.eventUid || Number.isNaN(at)) return undefined; // made before the event log
    const queue = typeof body.data?.queue === "string" ? body.data.queue : "";
    return { samples: observe(METRICS.webhookLatency, tenantId, queue, (now - at) / 1000), maxQueues: this.conveyor.config.metricsMaxQueues };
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
    // Checked as a job list's tag filter is (repeats dropped: a tag filter is a set).
    const { tags, tagMatch } = checkTagFilter(input.tags, input.tagMatch);
    if (input.secret !== undefined) checkGivenSecret(input.secret);
    for (const e of input.events) {
      if (e === "*" || (WEBHOOK_EVENTS as readonly string[]).includes(e)) continue;
      if (ALL_EVENTS.includes(e as EventName)) {
        // A real event, but only job lifecycle events, flow verdicts and batch finishes are sent to webhooks.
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
      tags,
      tagMatch,
      enabled: true,
      createdAt: c.clock.now(),
      previousSecret: null,
      previousSecretExpiresAt: null,
    };
    // Events committed but not yet given positions (PostgreSQL) were made before this webhook:
    // number them first, so that its cursor starts after them. (Best effort: a round in progress
    // elsewhere may number some after the cursor is set.)
    if (!c.system.positionsOnInsert) await c.system.sequenceEvents(10_000);
    await c.store.insertWebhook(hook, { actor, action: "webhook.create", targetId: hook.id, at: hook.createdAt });
    return hook;
  }

  /**
   * Give a webhook a new secret. Deliveries are signed with both the new and the old secret until
   * the grace period ends, so a receiver can switch to the new secret whenever it likes within it.
   * Returns the webhook with its new secret. (Deliveries read the webhook when they are sent: the
   * new secret signs the next one.)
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
    return hook;
  }

  async remove(id: string, c: Conveyor = this.conveyor, actor: AuditActor = LIBRARY_ACTOR): Promise<void> {
    if (!(await c.store.deleteWebhook(id, { actor, action: "webhook.delete", targetId: id, at: c.clock.now() }))) throw new NotFoundError(`webhook ${id} not found`);
  }

  list(c: Conveyor = this.conveyor): Promise<Webhook[]> {
    return c.store.listWebhooks();
  }

  async deliveries(id: string, limit = 50, c: Conveyor = this.conveyor): Promise<WebhookDelivery[]> {
    if (!(await c.store.getWebhook(id))) throw new NotFoundError(`webhook ${id} not found`);
    return c.store.listDeliveries(id, limit);
  }

  /**
   * Send a delivery again, as a fresh delivery: a new id and its own attempts, due now, with the
   * same event (the same event id and body). Outside the webhook's ordering: it is a manual resend.
   * Only a delivery of one of `c`'s tenant's webhooks can be found.
   */
  async redeliver(webhookId: string, deliveryId: string, c: Conveyor = this.conveyor): Promise<WebhookDelivery> {
    const { store, clock } = c;
    if (!(await store.getWebhook(webhookId))) throw new NotFoundError(`webhook ${webhookId} not found`);
    const original = await store.getDelivery(webhookId, deliveryId);
    if (!original) throw new NotFoundError(`delivery ${deliveryId} of webhook ${webhookId} not found`);
    const now = clock.now();
    const fresh: WebhookDelivery = {
      ...original,
      id: randomUUID(),
      status: "pending",
      attempts: 0,
      lastStatusCode: null,
      lastError: null,
      nextAttemptAt: now,
      createdAt: now,
      updatedAt: now,
      orderKey: null,
    };
    await store.insertDelivery(fresh);
    this.wakeUp?.();
    return fresh;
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
      redeliver: (id, deliveryId) => this.redeliver(id, deliveryId, conveyor),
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

const iso = (ms: number) => new Date(ms).toISOString();

/**
 * The JSON a receiver gets: the event's stable id (its uid), type, position in the log and time,
 * and what happened. A job event shows the job as the event recorded it (its group only if it has
 * one); a flow verdict shows the verdict and the flow's jobs as they were when it was fanned out. A
 * job's `tags` are there only if it has any, last: a job without tags gets exactly the body it got
 * before tags existed.
 */
export function deliveryBody(e: StoredEvent, flows: Map<string, Job[]>): string {
  const base = { id: e.uid, event: e.type, position: e.position, createdAt: iso(e.at) };
  if (isFlowEvent(e.type)) {
    const o = e.data as { flowId: string; reason: string | null; jobId: string | null; at: number };
    const jobs = flows.get(o.flowId) ?? [];
    return JSON.stringify({
      ...base,
      data: {
        id: o.flowId,
        reason: o.reason,
        jobId: o.jobId,
        at: iso(o.at),
        status: flowStatus(jobs),
        counts: stateCounts(jobs),
        jobs: jobs.map((j) => ({ id: j.id, key: j.flowKey, queue: j.queue, name: j.name, state: j.state, ...withTags(j.tags) })),
      },
    });
  }
  if ((GROUP_EVENTS as readonly string[]).includes(e.type)) {
    // The group and its limit now and before (null: none), as the log has them (eventRow; an event
    // written before the rename comes in today's shape too: currentEventData in toStoredEvent).
    const g = e.data as { queue: string; concurrencyKey: string; limit: number | null; previousLimit: number | null };
    return JSON.stringify({ ...base, data: { queue: g.queue, concurrencyKey: g.concurrencyKey, limit: g.limit, previousLimit: g.previousLimit } });
  }
  if (e.type === "batch.retried") {
    const r = e.data as unknown as BatchRetried;
    return JSON.stringify({ ...base, data: { id: r.batchId, name: r.name, retried: r.retried, retriedAt: iso(r.at) } });
  }
  if (isBatchEvent(e.type)) {
    // The finish as recorded: the batch's final counts, its outcome, and the callback it enqueued.
    const f = e.data as unknown as BatchFinish;
    return JSON.stringify({
      ...base,
      data: { id: f.batchId, name: f.name, outcome: f.outcome, counts: f.counts, total: f.total, callbackJobId: f.callbackJobId, finishedAt: iso(f.at) },
    });
  }
  if (e.type.startsWith("worker.")) {
    // The worker as the change left it (workerEventData), its id as `id` like a job's.
    const { workerId, drainDeadline, lastHeartbeatAt, ...rest } = e.data as { workerId: string; drainDeadline: number | null; lastHeartbeatAt: number } & Record<string, Json>;
    return JSON.stringify({ ...base, data: { id: workerId, ...rest, drainDeadline: drainDeadline === null ? null : iso(drainDeadline), lastHeartbeatAt: iso(lastHeartbeatAt) } });
  }
  if (e.type === "queue.breaker_opened" || e.type === "queue.breaker_closed") {
    // The event as recorded (queue, reason; opened: failureRate, calls, failures, openUntil), with
    // openUntil as an ISO time like every time in a delivery.
    const d = e.data as { openUntil?: number | null };
    return JSON.stringify({ ...base, data: { ...(e.data as object), ...(d.openUntil !== undefined ? { openUntil: d.openUntil === null ? null : iso(d.openUntil) } : {}) } });
  }
  const { job, reason } = e.data as unknown as { job: Job; reason?: string };
  return JSON.stringify({
    ...base,
    data: {
      id: job.id,
      queue: job.queue,
      name: job.name,
      state: job.state,
      attempts: job.attempts,
      result: job.result ?? null,
      lastError: job.lastError,
      // Only when the job has one (docs/fairness.md), as on the job itself.
      ...(job.group !== undefined ? { group: job.group } : {}),
      // Only for a job in a batch: every other job's body is as it was.
      ...(job.batchId ? { batchId: job.batchId } : {}),
      // The worker running the job, or that last ran it (null: none yet).
      workerId: job.workerId ?? null,
      // job.released by the worker sweep: why (worker_stale, drain_deadline).
      ...(reason !== undefined ? { reason } : {}),
      // Its deadline, only for a job that has one; why it ended, for an expired one: the only way a
      // job expires is its deadline passing before it started.
      ...(job.expiresAt !== undefined && job.expiresAt !== null ? { expiresAt: iso(job.expiresAt) } : {}),
      ...(job.expireAfterMs !== undefined && job.expireAfterMs !== null ? { expireAfterMs: job.expireAfterMs } : {}),
      ...(e.type === "job.expired" ? { reason: "deadline_passed" } : {}),
      // Only for a job in a concurrency group: a job without one gets the body it always had. (The
      // snapshot has the key only when set; an event stored with an explicit null gets none either.)
      ...(job.concurrencyKey ? { concurrencyKey: job.concurrencyKey } : {}),
      ...withTags(job.tags),
    },
  });
}

/** `{ tags }` for a job with tags; nothing for one without (its body as before tags existed). */
function withTags(tags: string[] | undefined): { tags?: string[] } {
  return tags && tags.length > 0 ? { tags } : {};
}

/** One tenant's webhooks (see WebhookDispatcher.forTenant). */
export interface TenantWebhooks {
  create(input: WebhookInput, actor?: AuditActor): Promise<Webhook>;
  rotateSecret(id: string, input?: RotateSecretInput, actor?: AuditActor): Promise<Webhook>;
  remove(id: string, actor?: AuditActor): Promise<void>;
  list(): Promise<Webhook[]>;
  deliveries(id: string, limit?: number): Promise<WebhookDelivery[]>;
  redeliver(id: string, deliveryId: string): Promise<WebhookDelivery>;
}
