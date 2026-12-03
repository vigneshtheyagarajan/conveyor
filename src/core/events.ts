import { EventEmitter } from "node:events";
import type { FlowOutcome, Job, JobState } from "./types.js";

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
  /** A running job was handed back without using an attempt (e.g. its worker shut down). */
  "job.released": [job: Job, workerId: string | null];
  /** A delayed job's run time came: it is waiting now. */
  "job.promoted": [job: Job];
  /** In-process only: never written to the event log (progress changes too often for that). */
  "job.progress": [job: Job, progress: number];
  "queue.paused": [queue: string];
  "queue.resumed": [queue: string];
  "schedule.fired": [scheduleId: string, jobId: string];
  /**
   * A flow's verdict was recorded, in this process. Webhooks for these are delivered from the
   * database (see WebhookDispatcher), so they are sent whichever process recorded them.
   */
  "flow.completed": [outcome: FlowOutcome];
  "flow.failed": [outcome: FlowOutcome];
}

export type EventName = keyof ConveyorEvents;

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
  | (JobEventBase & { type: "job.enqueued" | "job.completed" | "job.cancelled" | "job.reaped" | "job.promoted" })
  | (JobEventBase & { type: "job.claimed"; workerId: string })
  | (JobEventBase & { type: "job.released"; workerId: string | null })
  | (JobEventBase & { type: "job.failed" | "job.dead"; error: string })
  | (JobEventBase & { type: "job.retrying"; error: string; delayMs: number })
  | (JobEventBase & { type: "job.unblocked"; blockedMs: number })
  | { type: "queue.paused" | "queue.resumed"; queue: string; at: number }
  | { type: "schedule.fired"; scheduleId: string; job: Job; at: number }
  | { type: "flow.completed" | "flow.failed"; outcome: FlowOutcome; at: number };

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
    case "queue.paused":
    case "queue.resumed":
      return [event.queue];
    case "schedule.fired":
      return [event.scheduleId, event.job.id];
    case "flow.completed":
    case "flow.failed":
      return [event.outcome];
    default:
      return [event.job];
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
  "job.released",
  "job.promoted",
  "job.progress",
  "queue.paused",
  "queue.resumed",
  "schedule.fired",
  "flow.completed",
  "flow.failed",
];
