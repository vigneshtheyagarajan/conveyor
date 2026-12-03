import { randomBytes, randomUUID } from "node:crypto";
import type { Conveyor } from "../core/conveyor.js";
import { NotFoundError, ValidationError } from "../core/errors.js";
import type { EventName } from "../core/events.js";
import { ALL_EVENTS } from "../core/events.js";
import type { Logger } from "../core/logger.js";
import { flowStatus, stateCounts } from "../core/flow.js";
import type { Job, Webhook, WebhookDelivery } from "../core/types.js";
import { webhookConsumer, type MetricIncrements, type StoredEvent } from "../storage/store.js";
import { METRICS, observe } from "../metrics/fold.js";
import { childTraceparent } from "../util/traceparent.js";
import { eventMatches, isFlowEvent, loadFlows, MissingFlow } from "../events/filter.js";
import { backoffDelay } from "../util/backoff.js";
import { SIGNATURE_HEADER, sign } from "./signing.js";

export interface WebhookInput {
  url: string;
  events: string[];
  queues?: string[];
  secret?: string;
}

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;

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

/** The header with the event's stable id: the same for every delivery (and redelivery) of an event. */
export const EVENT_ID_HEADER = "conveyor-event-id";

export interface WebhookDispatcherOptions {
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

  constructor(
    private conveyor: Conveyor,
    private fetchImpl: FetchLike = fetch,
    private opts: WebhookDispatcherOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "webhooks" });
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
    const { store, clock } = this.conveyor;
    const last = await store.lastEventPosition();
    const cursors = new Map((await store.listConsumers()).map((c) => [c.name, c.position]));
    let read = 0;
    for (const hook of await store.listWebhooks()) {
      const name = webhookConsumer(hook.id);
      const position = cursors.get(name) ?? (await store.registerConsumer(name, "start", clock.now())).position;
      if (position >= last) continue;
      const res = await this.fanOutTo(hook, name, position);
      read += res.read;
      this.stats.fannedOut += res.created;
    }
    return read;
  }

  private async fanOutTo(hook: Webhook, name: string, position: number): Promise<{ read: number; created: number }> {
    const { store, clock } = this.conveyor;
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
    const { store, clock, config } = this.conveyor;
    const token = randomUUID();
    const claimed = await store.claimDeliveries({
      now: clock.now(),
      limit: this.opts.claimSize ?? 20,
      leaseMs: this.leaseMs,
      leaseToken: token,
      maxAttempts: config.webhookMaxAttempts,
    });
    if (claimed.length === 0) return 0;
    const hooks = new Map((await store.listWebhooks()).map((h) => [h.id, h]));
    await Promise.all(claimed.map((d) => this.attempt(hooks.get(d.webhookId), d, token)));
    return claimed.length;
  }

  /** Send one leased delivery (its attempt already counted) and record the outcome under the lease. */
  private async attempt(hook: Webhook | undefined, delivery: WebhookDelivery, token: string): Promise<void> {
    const { config, clock, store } = this.conveyor;
    if (!hook) return; // deleted since the claim: its deliveries went with it
    const outcome = { ...delivery };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), config.webhookTimeoutMs);
    let ok = false;
    // The event's trace, with a span of this attempt's own.
    const traceparent = delivery.traceparent ? childTraceparent(delivery.traceparent) : null;
    try {
      const ts = Math.floor(clock.now() / 1000);
      const res = await this.fetchImpl(hook.url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "user-agent": "conveyor-webhooks/1",
          [SIGNATURE_HEADER]: sign(hook.secret, delivery.body, ts),
          "conveyor-delivery": delivery.id,
          "conveyor-event": delivery.event,
          ...(delivery.eventUid ? { [EVENT_ID_HEADER]: delivery.eventUid } : {}),
          ...(traceparent ? { traceparent } : {}),
        },
        body: delivery.body,
        signal: controller.signal,
      });
      outcome.lastStatusCode = res.status;
      ok = res.ok;
      outcome.lastError = ok ? null : `HTTP ${res.status}`;
      // Read (and discard) the answer, so the connection can be reused.
      await res.arrayBuffer().catch(() => undefined);
    } catch (err) {
      outcome.lastError = (err as Error).message;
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
    if (!(await store.finishDelivery(outcome, token, ok ? this.latency(delivery, now) : undefined))) {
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
  private latency(delivery: WebhookDelivery, now: number): MetricIncrements | undefined {
    let body: { createdAt?: string; data?: { queue?: unknown } };
    try {
      body = JSON.parse(delivery.body) as typeof body;
    } catch {
      return undefined;
    }
    const at = body.createdAt ? Date.parse(body.createdAt) : NaN;
    if (!delivery.eventUid || Number.isNaN(at)) return undefined; // made before the event log
    const queue = typeof body.data?.queue === "string" ? body.data.queue : "";
    return { samples: observe(METRICS.webhookLatency, queue, (now - at) / 1000), maxQueues: this.conveyor.config.metricsMaxQueues };
  }

  async create(input: WebhookInput): Promise<Webhook> {
    let url: URL;
    try {
      url = new URL(input.url);
    } catch {
      throw new ValidationError("url must be a valid URL");
    }
    if (url.protocol !== "https:" && url.protocol !== "http:") {
      throw new ValidationError("url must be http or https");
    }
    if (!Array.isArray(input.events) || input.events.length === 0) {
      throw new ValidationError("events must be a non-empty array");
    }
    for (const e of input.events) {
      if (e === "*" || (WEBHOOK_EVENTS as readonly string[]).includes(e)) continue;
      if (ALL_EVENTS.includes(e as EventName)) {
        // A real event, but only job lifecycle events and flow verdicts are sent to webhooks.
        throw new ValidationError(`event ${e} is not delivered to webhooks; use one of ${WEBHOOK_EVENTS.join(", ")} or *`);
      }
      throw new ValidationError(`unknown event ${e}`);
    }
    const hook: Webhook = {
      id: randomUUID(),
      url: url.toString(),
      secret: input.secret ?? "whsec_" + randomBytes(24).toString("base64url"),
      events: input.events,
      queues: input.queues ?? [],
      enabled: true,
      createdAt: this.conveyor.clock.now(),
    };
    // Events committed but not yet given positions (PostgreSQL) were made before this webhook:
    // number them first, so that its cursor starts after them. (Best effort: a round in progress
    // elsewhere may number some after the cursor is set.)
    if (!this.conveyor.store.positionsOnInsert) await this.conveyor.store.sequenceEvents(10_000);
    await this.conveyor.store.insertWebhook(hook);
    return hook;
  }

  async remove(id: string): Promise<void> {
    if (!(await this.conveyor.store.deleteWebhook(id))) throw new NotFoundError(`webhook ${id} not found`);
  }

  list(): Promise<Webhook[]> {
    return this.conveyor.store.listWebhooks();
  }

  async deliveries(id: string, limit = 50): Promise<WebhookDelivery[]> {
    if (!(await this.conveyor.store.getWebhook(id))) throw new NotFoundError(`webhook ${id} not found`);
    return this.conveyor.store.listDeliveries(id, limit);
  }

  /**
   * Send a delivery again, as a fresh delivery: a new id and its own attempts, due now, with the
   * same event (the same event id and body). Outside the webhook's ordering: it is a manual resend.
   */
  async redeliver(webhookId: string, deliveryId: string): Promise<WebhookDelivery> {
    const { store, clock } = this.conveyor;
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
}

const iso = (ms: number) => new Date(ms).toISOString();

/**
 * The JSON a receiver gets: the event's stable id (its uid), type, position in the log and time,
 * and what happened. A job event shows the job as the event recorded it; a flow verdict shows the
 * verdict and the flow's jobs as they were when it was fanned out.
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
        jobs: jobs.map((j) => ({ id: j.id, key: j.flowKey, queue: j.queue, name: j.name, state: j.state })),
      },
    });
  }
  const { job } = e.data as unknown as { job: Job };
  return JSON.stringify({
    ...base,
    data: { id: job.id, queue: job.queue, name: job.name, state: job.state, attempts: job.attempts, result: job.result ?? null, lastError: job.lastError },
  });
}
