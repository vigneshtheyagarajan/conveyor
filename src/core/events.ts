import { EventEmitter } from "node:events";
import type { GroupLimit, BatchEventName, BatchFinish, BatchRetried, BreakerClosed, BreakerOpened, FlowOutcome, Job, JobState, WorkerEventType, WorkerRecord } from "./types.js";
import type { TenantId, TenantJobLogCaps } from "./tenant.js";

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
  /**
   * A running job went back to waiting: handed back by its worker without using an attempt (e.g.
   * it shut down), or taken from its worker by the maintenance sweep (the attempt counts; the
   * logged event's data has the reason: "worker_stale", or "drain_deadline" for a worker that had
   * not finished draining by its deadline).
   */
  "job.released": [job: Job, workerId: string | null];
  /** A delayed job's run time came: it is waiting now. */
  "job.promoted": [job: Job];
  /** A waiting or delayed job's deadline passed before it started: it is expired and will never run. */
  "job.expired": [job: Job];
  /** In-process only: never written to the event log (progress changes too often for that). */
  "job.progress": [job: Job, progress: number];
  /** Tags were added to or removed from a job (its state is unchanged): the job with its new tags. */
  "job.tags_changed": [job: Job, added: string[], removed: string[]];
  "queue.paused": [queue: string, tenantId: TenantId];
  "queue.resumed": [queue: string, tenantId: TenantId];
  /** A queue's circuit breaker opened (see BreakerOpened for why, and with what numbers). */
  "queue.breaker_opened": [queue: string, tenantId: TenantId, opened: BreakerOpened];
  /** A queue's circuit breaker closed: its jobs are handed out again. */
  "queue.breaker_closed": [queue: string, tenantId: TenantId, closed: BreakerClosed];
  /**
   * A change of a queue's hours opened it (queue.opened) or closed it (queue.closed) at the moment
   * of the change. `reason` is what keeps it closed (hours: outside its weekly ranges; blackout):
   * for queue.closed what closes it now, for queue.opened what had closed it. Recorded by the change
   * itself (updateQueue, in its transaction), not when the clock crosses a boundary.
   */
  "queue.opened": [queue: string, tenantId: TenantId, reason: QueueHoursReason];
  "queue.closed": [queue: string, tenantId: TenantId, reason: QueueHoursReason];
  "schedule.fired": [scheduleId: string, jobId: string, tenantId: TenantId];
  /**
   * A flow's verdict was recorded, in this process. Webhooks for these are delivered from the
   * database (see WebhookDispatcher), so they are sent whichever process recorded them.
   */
  "flow.completed": [outcome: FlowOutcome];
  "flow.failed": [outcome: FlowOutcome];
  /**
   * A batch finished (once per finish: a batch reopened by a retry and finished again has a new
   * one), recorded in the transaction that finished it, with its callback job if it has one.
   */
  "batch.completed": [finish: BatchFinish];
  "batch.failed": [finish: BatchFinish];
  "batch.cancelled": [finish: BatchFinish];
  /** A batch's dead and cancelled jobs were retried at once (retryBatch): it runs again. */
  "batch.retried": [retry: BatchRetried];
  /** A worker registered (or registered again). */
  "worker.registered": [worker: WorkerRecord];
  /** An operator drained a worker: it takes no new work. */
  "worker.draining": [worker: WorkerRecord];
  /** A draining worker was put back in service. */
  "worker.resumed": [worker: WorkerRecord];
  /** A worker sent no heartbeat within workerTimeoutMs (its running jobs are taken back). */
  "worker.stale": [worker: WorkerRecord];
  /** A drained worker left: its jobs had finished, or its drain deadline had passed. */
  "worker.left": [worker: WorkerRecord];
  /**
   * A concurrency group's limit was set or changed: the limit as it is now, and the group's limit
   * before (null: it had none).
   */
  "group.limit_set": [limit: GroupLimit, previousLimit: number | null];
  /** A concurrency group's limit was removed (the group is unlimited now): the limit it had. */
  "group.limit_removed": [limit: GroupLimit];
  /** A tenant's own job log caps changed (null: the server's setting). Not delivered to webhooks. */
  "tenant.log_caps": [tenantId: TenantId, caps: TenantJobLogCaps, before: TenantJobLogCaps];
}

export type EventName = keyof ConveyorEvents;

/** Why the maintenance sweep took a running job from its worker. */
export type WorkerReleaseReason = "worker_stale" | "drain_deadline";
/** Why a queue's hours keep it closed: outside its weekly ranges, or in a blackout. */
export type QueueHoursReason = "hours" | "blackout";

/**
 * The tenant an event is about. Every event carries it: job events in their job, flow events in
 * their verdict, group events in their limit, queue and schedule events as their last argument.
 */
export function eventTenant<E extends EventName>(event: E, args: ConveyorEvents[E]): TenantId {
  const a = args as unknown[];
  if (event.startsWith("queue.")) return a[1] as TenantId;
  if (event === "schedule.fired") return a[2] as TenantId;
  if (event === "tenant.log_caps") return a[0] as TenantId;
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

  /** Emit a recorded event with the arguments its listeners take (see busArgs). */
  publish(event: DomainEvent): void {
    this.emitter.emit(event.type, ...busArgs(event));
  }
}

/**
 * What a change recorded: one entry of the event log (the `events` table), written in the same
 * transaction as the change (see eventsFor in storage/shared.ts). After the transaction commits,
 * the same entries are published on the EventBus, so the two never disagree. Every event except
 * job.progress is recorded.
 */
export type DomainEvent =
  | (JobEventBase & { type: "job.enqueued" | "job.completed" | "job.cancelled" | "job.reaped" | "job.promoted" | "job.expired" })
  | (JobEventBase & { type: "job.claimed"; workerId: string; /** Priority aging: taken because it had aged (docs/fairness.md); absent otherwise. */ aged?: true })
  | (JobEventBase & { type: "job.released"; workerId: string | null; reason?: WorkerReleaseReason })
  | (JobEventBase & { type: "job.failed"; error: string })
  /** `reason`: the job died because the worker sweep took it from its worker (out of attempts). */
  | (JobEventBase & { type: "job.dead"; error: string; reason?: WorkerReleaseReason })
  | (JobEventBase & { type: "job.retrying"; error: string; delayMs: number })
  | (JobEventBase & { type: "job.unblocked"; blockedMs: number })
  | (JobEventBase & { type: "job.tags_changed"; added: string[]; removed: string[] })
  | { type: "queue.paused" | "queue.resumed"; queue: string; tenantId: TenantId; at: number }
  | ({ type: "queue.breaker_opened"; queue: string; tenantId: TenantId } & BreakerOpened)
  | ({ type: "queue.breaker_closed"; queue: string; tenantId: TenantId } & BreakerClosed)
  | { type: "queue.opened" | "queue.closed"; queue: string; tenantId: TenantId; reason: QueueHoursReason; at: number }
  | { type: "schedule.fired"; scheduleId: string; job: Job; at: number }
  | { type: "flow.completed" | "flow.failed"; outcome: FlowOutcome; at: number }
  | { type: BatchEventName; batch: BatchFinish; at: number }
  | { type: "batch.retried"; retry: BatchRetried; at: number }
  | { type: WorkerEventType; worker: WorkerRecord; at: number }
  | { type: "group.limit_set"; limit: GroupLimit; previous: number | null; at: number }
  | { type: "group.limit_removed"; limit: GroupLimit; at: number }
  | { type: "tenant.log_caps"; tenantId: TenantId; caps: TenantJobLogCaps; before: TenantJobLogCaps; at: number };

/** Job events (DomainEvent) with what each one adds to the job: see eventRow for their data. */
export type JobDomainEvent = Extract<DomainEvent, { job: Job; from: unknown }>;

interface JobEventBase {
  /** When the change was made (ms since the epoch, the changing process's clock). */
  at: number;
  /** The job after the change. */
  job: Job;
  /** Its state before the change; null for a job that was just inserted. */
  from: JobState | null;
  /** The job whose change caused this one (a dependency), if any. */
  cause: string | null;
}

/** The names of recorded events: every event but job.progress. */
export type RecordedEventName = DomainEvent["type"];

/** A DomainEvent as written to the event log. */
export type RecordedEvent = DomainEvent & {
  /** Row id: insertion order. */
  id: number;
  /** The tenant the event is about (the log's tenant_id): events are only ever seen within it. */
  tenantId: TenantId;
  /** Public id, the same wherever the event is seen (webhooks, the stream). */
  uid: string;
  /**
   * Position in the log: the order events are read in, which is the order they committed. SQLite
   * assigns it on insert; PostgreSQL assigns it after commit (Store.sequenceEvents), so it is null
   * there until then.
   */
  position: number | null;
  traceparent: string | null;
};

/** The arguments EventBus listeners of `event.type` get. */
export function busArgs(event: DomainEvent): unknown[] {
  switch (event.type) {
    case "job.claimed":
    case "job.released":
      return [event.job, event.workerId];
    case "job.failed":
    case "job.dead":
      return [event.job, event.error];
    case "job.retrying":
      return [event.job, event.error, event.delayMs];
    case "job.unblocked":
      return [event.job, event.blockedMs];
    case "job.tags_changed":
      return [event.job, event.added, event.removed];
    case "queue.paused":
    case "queue.resumed":
      return [event.queue, event.tenantId];
    // Named field by field: a published event is a RecordedEvent, whose log fields (id, position,
    // uid, ...) are not the listener's.
    case "queue.breaker_opened":
      return [event.queue, event.tenantId, { reason: event.reason, failureRate: event.failureRate, calls: event.calls, failures: event.failures, openUntil: event.openUntil, at: event.at }];
    case "queue.breaker_closed":
      return [event.queue, event.tenantId, { reason: event.reason, at: event.at }];
    case "queue.opened":
    case "queue.closed":
      return [event.queue, event.tenantId, event.reason];
    case "schedule.fired":
      return [event.scheduleId, event.job.id, event.job.tenantId];
    case "flow.completed":
    case "flow.failed":
      return [event.outcome];
    case "batch.completed":
    case "batch.failed":
    case "batch.cancelled":
      return [event.batch];
    case "batch.retried":
      return [event.retry];
    case "worker.registered":
    case "worker.draining":
    case "worker.resumed":
    case "worker.stale":
    case "worker.left":
      return [event.worker];
    case "group.limit_set":
      return [event.limit, event.previous];
    case "group.limit_removed":
      return [event.limit];
    case "tenant.log_caps":
      return [event.tenantId, event.caps, event.before];
    default:
      return [event.job];
  }
}

/** The worker events, in their order of a worker's life. */
export const WORKER_EVENTS = ["worker.registered", "worker.draining", "worker.resumed", "worker.stale", "worker.left"] as const satisfies readonly WorkerEventType[];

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
  "job.released",
  "job.promoted",
  "job.expired",
  "job.progress",
  "job.tags_changed",
  "queue.paused",
  "queue.resumed",
  "queue.breaker_opened",
  "queue.breaker_closed",
  "queue.opened",
  "queue.closed",
  "schedule.fired",
  "flow.completed",
  "flow.failed",
  "batch.completed",
  "batch.failed",
  "batch.cancelled",
  "batch.retried",
  "worker.registered",
  "worker.draining",
  "worker.resumed",
  "worker.stale",
  "worker.left",
  "group.limit_set",
  "group.limit_removed",
  "tenant.log_caps",
];

/** The tenant a domain event is about: its job's, its verdict's, or (queue events) its own. */
export function domainEventTenant(event: DomainEvent): TenantId {
  switch (event.type) {
    case "queue.paused":
    case "queue.resumed":
    case "tenant.log_caps":
    case "queue.breaker_opened":
    case "queue.breaker_closed":
    case "queue.opened":
    case "queue.closed":
      return event.tenantId;
    case "flow.completed":
    case "flow.failed":
      return event.outcome.tenantId;
    case "batch.completed":
    case "batch.failed":
    case "batch.cancelled":
      return event.batch.tenantId;
    case "batch.retried":
      return event.retry.tenantId;
    case "worker.registered":
    case "worker.draining":
    case "worker.resumed":
    case "worker.stale":
    case "worker.left":
      return event.worker.tenantId;
    case "group.limit_set":
    case "group.limit_removed":
      return event.limit.tenantId;
    default:
      return event.job.tenantId;
  }
}
