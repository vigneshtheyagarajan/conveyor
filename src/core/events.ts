import { EventEmitter } from "node:events";
import type { FlowOutcome, Job } from "./types.js";
import type { TenantId } from "./tenant.js";

export interface ConveyorEvents {
  "job.enqueued": [job: Job];
  "job.claimed": [job: Job, workerId: string];
  "job.completed": [job: Job];
  "job.failed": [job: Job, error: string];
  "job.retrying": [job: Job, error: string, delayMs: number];
  "job.dead": [job: Job, error: string];
  "job.cancelled": [job: Job];
  /**
   * A blocked job's dependencies have all settled; it is now waiting or delayed, after being
   * blocked for `blockedMs`. In-process only: not delivered to webhooks.
   */
  "job.unblocked": [job: Job, blockedMs: number];
  "job.reaped": [job: Job];
  "job.progress": [job: Job, progress: number];
  "queue.paused": [queue: string, tenantId: TenantId];
  "queue.resumed": [queue: string, tenantId: TenantId];
  "schedule.fired": [scheduleId: string, jobId: string, tenantId: TenantId];
  /**
   * A flow's verdict was recorded, in this process. Webhooks for these are delivered from the
   * database (see WebhookDispatcher), so they are sent whichever process recorded them.
   */
  "flow.completed": [outcome: FlowOutcome];
  "flow.failed": [outcome: FlowOutcome];
}

export type EventName = keyof ConveyorEvents;

/**
 * The tenant an event is about. Every event carries it: job events in their job, flow events in
 * their verdict, queue and schedule events as their last argument.
 */
export function eventTenant<E extends EventName>(event: E, args: ConveyorEvents[E]): TenantId {
  const a = args as unknown[];
  if (event === "queue.paused" || event === "queue.resumed") return a[1] as TenantId;
  if (event === "schedule.fired") return a[2] as TenantId;
  return (a[0] as { tenantId: TenantId }).tenantId;
}

/** One tenant's events on a shared bus: its listeners never see another tenant's. */
export interface TenantEvents {
  readonly tenantId: TenantId;
  on<E extends EventName>(event: E, listener: (...args: ConveyorEvents[E]) => void): () => void;
}

/**
 * Typed wrapper over EventEmitter. Listener errors are isolated: a listener that throws, or an
 * async listener whose promise rejects, is reported to onListenerError and never reaches the
 * emitter or the process.
 */
export class EventBus {
  private emitter = new EventEmitter();

  constructor() {
    this.emitter.setMaxListeners(100);
  }

  on<E extends EventName>(event: E, listener: (...args: ConveyorEvents[E]) => void): () => void {
    const report = (err: unknown) => this.emitter.emit("listenerError", err, event);
    const wrapped = (...args: unknown[]) => {
      try {
        const result: unknown = listener(...(args as ConveyorEvents[E]));
        if (isThenable(result)) result.then(undefined, report);
      } catch (err) {
        report(err);
      }
    };
    this.emitter.on(event, wrapped);
    return () => this.emitter.off(event, wrapped);
  }

  onAny(listener: (event: EventName, ...args: unknown[]) => void): () => void {
    const offs = (ALL_EVENTS as EventName[]).map((e) =>
      this.on(e, (...args: unknown[]) => listener(e, ...args)),
    );
    return () => offs.forEach((off) => off());
  }

  /**
   * Subscriptions that see only `tenantId`'s events. One bus serves every tenant of a process (the
   * sweeps act on rows of all of them): a listener that belongs to one tenant (a worker waking on
   * its queues, a tenant's metrics) subscribes through this.
   */
  forTenant(tenantId: TenantId): TenantEvents {
    return {
      tenantId,
      on: (event, listener) =>
        this.on(event, (...args) => {
          if (eventTenant(event, args) === tenantId) listener(...args);
        }),
    };
  }

  onListenerError(listener: (err: unknown, event: string) => void): void {
    this.emitter.on("listenerError", listener);
  }

  emit<E extends EventName>(event: E, ...args: ConveyorEvents[E]): void {
    this.emitter.emit(event, ...args);
  }
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return typeof (value as PromiseLike<unknown> | null)?.then === "function";
}

export const ALL_EVENTS: EventName[] = [
  "job.enqueued",
  "job.claimed",
  "job.completed",
  "job.failed",
  "job.retrying",
  "job.dead",
  "job.cancelled",
  "job.unblocked",
  "job.reaped",
  "job.progress",
  "queue.paused",
  "queue.resumed",
  "schedule.fired",
  "flow.completed",
  "flow.failed",
];
