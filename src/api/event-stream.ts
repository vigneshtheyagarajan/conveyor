// GET /v1/events: the event log as Server-Sent Events.
//
// Each message is one event: `id` its position in the log, `event` its type, `data` the event as
// stored (JSON, one line). A client resumes with Last-Event-Id (EventSource sends it on reconnect)
// or ?after=<position>, and gets every event still in the log after that position, then the new
// ones as they come, with no gap and no duplicate between the two: positions only grow and become
// visible in order (on PostgreSQL after the sequencer gave them), and each stream keeps its cursor:
// the last position it looked at, matching its filters or not. A hole after the cursor can only
// be events that retention deleted: the stream then sends one `reset` event, with the oldest
// position it still has, and carries on from there.
//
// Tenancy: a stream carries the tenant of its token and is sent that tenant's events only, never
// another's. Positions are global (one order for every tenant's events), so a tenant sees gaps in
// them: a stream's cursor passes the other tenants' events without sending them, and the hole check
// looks at the log as a whole.
//
// One reader per process (the tail) reads new events (of every tenant) and hands each to the live
// streams of its tenant.
// A stream that starts behind (resuming) first reads the log itself, a page at a time at its
// client's pace, and joins the live ones once it has caught up with the tail. Reads are single
// queries: a stream never holds a transaction or a connection while it waits.
//
// Safety: a heartbeat comment every streamHeartbeatMs (with the stream's cursor as its id, so a
// client whose filters matched nothing for a while doesn't rescan on reconnect); at most
// streamMaxConnections streams per process (503 beyond), and streamMaxPerTenant of them for one
// tenant (429 beyond); a stream whose client doesn't read (its write buffer passes
// streamMaxBufferBytes) is closed; a stream whose tenant is suspended ends (checked through the
// tenant gate at every round of the tail and every page of a catch-up); a disconnect frees
// everything at once.
import type { Conveyor } from "../core/conveyor.js";
import { LimitExceededError, TenantUnavailableError, UnavailableError, ValidationError } from "../core/errors.js";
import { ALL_EVENTS } from "../core/events.js";
import type { Logger } from "../core/logger.js";
import type { TenantId } from "../core/tenant.js";
import type { Job } from "../core/types.js";
import { eventBatchId, eventMatches, isFlowEvent, loadFlows, type EventFilter } from "../events/filter.js";
import { checkTagFilter } from "../storage/shared.js";
import type { StoredEvent, TenantStore } from "../storage/store.js";
import { checkRegistryWorkerId, commaTags, NAME_PATTERN } from "../util/validate.js";
import { tenantOf, type HandlerResult, type RequestContext } from "./router.js";

export interface EventStreamsOptions {
  /** How often the tail looks for new events when not nudged. Default: the config's eventPollMs. */
  pollMs?: number;
  /** Events read per query. Default 200. */
  pageSize?: number;
}

/** Counters (for metrics). */
export interface EventStreamStats {
  /** Streams open now. */
  open: number;
  /** Streams opened since the start. */
  opened: number;
  /** Bytes written to streams. */
  bytesSent: number;
  /** Streams closed because their client was too slow. */
  closedSlow: number;
  /** `reset` events sent (the position asked for was older than the log's oldest). */
  resets: number;
}

interface Stream {
  res: RequestContext["res"];
  /** The token's tenant: the only one whose events it is sent. */
  tenantId: TenantId;
  /** That tenant's view of the store. */
  store: TenantStore;
  filter: EventFilter;
  /** The last position looked at (sent, or not matching the filter). */
  cursor: number;
  /** The last id written (an event's, a reset's, or a heartbeat's). */
  sentId: number;
  /** Served by the tail (caught up), rather than reading the log itself. */
  live: boolean;
  closed: boolean;
  heartbeat?: NodeJS.Timeout;
  /** Ends the request handler's wait. */
  done(): void;
  /** Ends a wait for the client to drain the buffer. */
  drained?: () => void;
}

/** Event types a stream can ask for: every recorded one (job.progress isn't recorded). */
const STREAM_EVENTS: readonly string[] = ALL_EVENTS.filter((e) => e !== "job.progress");

/**
 * The event as the stream sends it (`data`): the stored event, its uid as `id`; with `batchId` for
 * an event about a batch or one of its jobs (and only then, so every other event is as it was).
 */
export function streamEventData(e: StoredEvent) {
  const batchId = eventBatchId(e);
  return {
    id: e.uid,
    position: e.position,
    type: e.type,
    at: e.at,
    jobId: e.jobId,
    queue: e.queue,
    flowId: e.flowId,
    ...(batchId !== null ? { batchId } : {}),
    traceparent: e.traceparent,
    data: e.data,
  };
}

/** The streams of one process, and its tail. */
export class EventStreams {
  readonly stats: EventStreamStats = { open: 0, opened: 0, bytesSent: 0, closedSlow: 0, resets: 0 };
  private streams = new Set<Stream>();
  private logger: Logger;
  private closing = false;
  /** The last position the tail has handed to live streams; undefined while it isn't running. */
  private tailCursor?: number;
  private tailStarting?: Promise<void>;
  private tailLoop?: Promise<void>;
  private tailWake?: () => void;
  private offBus?: () => void;

  constructor(
    private conveyor: Conveyor,
    private opts: EventStreamsOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "event-stream" });
  }

  private get pageSize(): number {
    return this.opts.pageSize ?? 200;
  }

  /** New events may be readable (this process committed some, or its sequencer numbered some). */
  nudge(): void {
    this.tailWake?.();
  }

  /** The route handler: resolves once the stream has ended. */
  async handle(ctx: RequestContext): Promise<HandlerResult> {
    const { config } = this.conveyor;
    const { id: tenantId, conveyor: own } = tenantOf(ctx);
    const store = own.store;
    const filter = parseFilter(ctx.query);
    let after = parseAfter(ctx);
    if (this.closing) throw new UnavailableError("the server is shutting down");
    if (this.streams.size >= config.streamMaxConnections) {
      throw new UnavailableError(`too many event streams (at most ${config.streamMaxConnections} per process); try again later`);
    }
    // A tenant's share: one tenant can't take every stream of the process.
    const mine = [...this.streams].filter((x) => x.tenantId === tenantId).length;
    if (mine >= config.streamMaxPerTenant) {
      throw new LimitExceededError(
        "streamMaxPerTenant",
        config.streamMaxPerTenant,
        `too many event streams for tenant ${tenantId}: at most ${config.streamMaxPerTenant} open at once per process (CONVEYOR_STREAM_MAX_PER_TENANT); close one first`,
      );
    }
    let done!: () => void;
    const ended = new Promise<void>((r) => (done = r));
    const s: Stream = { res: ctx.res, tenantId, store, filter, cursor: 0, sentId: 0, live: false, closed: false, done };
    this.streams.add(s); // counted at once: the cap holds however many arrive together
    this.stats.open = this.streams.size;
    this.stats.opened++;
    ctx.res.on("close", () => this.end(s));
    try {
      const last = await store.lastEventPosition();
      ctx.res.writeHead(200, {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache",
        connection: "keep-alive",
        "x-accel-buffering": "no",
        "x-request-id": ctx.requestId,
      });
      this.write(s, ": conveyor event stream\n\n");
      if (after === undefined) after = last; // only what happens from now on
      else if (after > last) {
        // A position this log never gave (another database, or restored from an older backup).
        this.reset(s, after, last + 1);
        after = last;
      }
      s.cursor = s.sentId = after;
      s.heartbeat = setInterval(() => this.heartbeat(s), config.streamHeartbeatMs);
      s.heartbeat.unref();
      void this.catchUp(s);
    } catch (err) {
      this.end(s);
      throw err;
    }
    await ended;
    return { status: 200 };
  }

  /** End every stream (their clients reconnect elsewhere or later) and stop the tail. */
  async close(): Promise<void> {
    this.closing = true;
    for (const s of [...this.streams]) this.end(s);
    this.tailWake?.();
    await this.tailLoop;
  }

  /** Read the log after the stream's cursor at its client's pace, until caught up with the tail. */
  private async catchUp(s: Stream): Promise<void> {
    try {
      for (;;) {
        // The tenant is still active (cached, see storage/tenant-gate.ts): a suspended one's stream ends.
        await this.conveyor.system.assertTenant(s.tenantId);
        // Every tenant's events (to see the log's holes), but only this stream's tenant's are sent (deliver).
        const events = await this.conveyor.system.listEvents({ after: s.cursor, limit: this.pageSize });
        if (s.closed) return;
        const flows = s.filter.queues.length > 0 || s.filter.tags.length > 0 ? await loadFlows(s.store, events.filter((e) => e.tenantId === s.tenantId)) : new Map<string, Job[]>();
        for (const e of events) {
          if (!this.deliver(s, e, flows)) return;
          if (s.res.writableNeedDrain) await this.drain(s);
          if (s.closed) return;
        }
        if (events.length < this.pageSize) {
          await this.startTail();
          if (s.closed) return;
          // Synchronously with the check: from here on the tail hands it every event after its
          // cursor (and skips the ones it has). If the tail is ahead, read on from the log.
          if (s.cursor >= this.tailCursor!) {
            s.live = true;
            return;
          }
        }
      }
    } catch (err) {
      if (err instanceof TenantUnavailableError) this.logger.info("ending an event stream: its tenant is not active", { tenantId: s.tenantId, reason: err.reason });
      else this.logger.error("event stream failed", { err });
      this.end(s);
    }
  }

  /**
   * Hand one event to a stream: skip it if the stream has looked at it already; a hole before it
   * means retention deleted events (send `reset`); send it if it matches. False if the stream is
   * closed (now, or before).
   */
  private deliver(s: Stream, e: StoredEvent, flows: Map<string, Job[]>): boolean {
    if (s.closed) return false;
    const position = e.position!;
    if (position <= s.cursor) return true;
    if (position > s.cursor + 1) this.reset(s, s.cursor, position);
    s.cursor = position;
    if (e.tenantId !== s.tenantId) return true;
    if (!eventMatches(s.filter, e, flows)) return true;
    s.sentId = position;
    return this.write(s, `id: ${position}\nevent: ${e.type}\ndata: ${JSON.stringify(streamEventData(e))}\n\n`);
  }

  /** The events after `after` are gone from the log: carry on from `oldest`, the first one left. */
  private reset(s: Stream, after: number, oldest: number): void {
    this.stats.resets++;
    s.sentId = oldest - 1;
    this.write(s, `id: ${oldest - 1}\nevent: reset\ndata: ${JSON.stringify({ after, oldestPosition: oldest })}\n\n`);
  }

  private heartbeat(s: Stream): void {
    // The cursor as the id: the events up to it have been looked at, and the matching ones sent.
    const id = s.cursor > s.sentId ? `id: ${s.cursor}\n` : "";
    s.sentId = s.cursor;
    this.write(s, `: heartbeat\n${id}\n`);
  }

  /** Write to a stream; closes it (false) once its client lets more than streamMaxBufferBytes pile up. */
  private write(s: Stream, text: string): boolean {
    if (s.closed) return false;
    s.res.write(text);
    this.stats.bytesSent += Buffer.byteLength(text);
    if (s.res.writableLength > this.conveyor.config.streamMaxBufferBytes) {
      this.stats.closedSlow++;
      this.logger.warn("closing an event stream whose client doesn't keep up", { buffered: s.res.writableLength });
      this.end(s, true);
      return false;
    }
    return true;
  }

  private drain(s: Stream): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        s.res.off("drain", done);
        s.drained = undefined;
        resolve();
      };
      s.drained = done;
      s.res.once("drain", done);
    });
  }

  /** Free a stream: its timer, its place, the handler's wait. `abort`: drop what is buffered. */
  private end(s: Stream, abort = false): void {
    if (s.closed) return;
    s.closed = true;
    clearInterval(s.heartbeat);
    this.streams.delete(s);
    this.stats.open = this.streams.size;
    if (abort) s.res.destroy();
    // Before the stream's headers (its setup failed): the request's error answer is still to come.
    else if (s.res.headersSent && !s.res.writableEnded) s.res.end();
    s.drained?.();
    s.done();
    if (this.streams.size === 0) this.tailWake?.();
  }

  /**
   * End the live streams of tenants that are no longer active (suspended, or gone): checked at
   * every round of the tail, through the tenant gate's cache, so a suspension takes effect within
   * its interval (at once when made through this process's store). The client's reconnect is
   * then refused (403).
   */
  private async endSuspended(): Promise<void> {
    for (const tenantId of new Set([...this.streams].filter((x) => x.live).map((x) => x.tenantId))) {
      try {
        await this.conveyor.system.assertTenant(tenantId);
      } catch (err) {
        if (!(err instanceof TenantUnavailableError)) throw err;
        this.logger.info("ending event streams: their tenant is not active", { tenantId, reason: err.reason });
        for (const x of [...this.streams]) if (x.tenantId === tenantId) this.end(x);
      }
    }
  }

  /** Whether a live stream of the tenant is open (events nobody is waiting for are not looked into). */
  private hasLive(tenantId: TenantId): boolean {
    for (const s of this.streams) if (s.live && s.tenantId === tenantId) return true;
    return false;
  }

  /** Start the tail (if it isn't running) from the last position given; resolves once it has a cursor. */
  private startTail(): Promise<void> {
    this.tailStarting ??= (async () => {
      this.tailCursor = await this.conveyor.system.lastEventPosition();
      this.offBus = this.conveyor.events.onAny((event) => event !== "job.progress" && this.nudge());
      this.tailLoop = this.runTail();
    })();
    return this.tailStarting;
  }

  private async runTail(): Promise<void> {
    const { system, config } = this.conveyor;
    const pollMs = this.opts.pollMs ?? config.eventPollMs;
    for (;;) {
      let full = false;
      try {
        await this.endSuspended();
        const events = await system.listEvents({ after: this.tailCursor!, limit: this.pageSize });
        full = events.length === this.pageSize;
        const flows = new Map<string, Job[]>();
        for (const e of events) {
          // A flow verdict's jobs, for queue and tag filters (a verdict is one event per flow: cheap).
          if (isFlowEvent(e.type) && e.flowId && !flows.has(e.flowId) && this.hasLive(e.tenantId)) flows.set(e.flowId, await system.forTenant(e.tenantId).listFlowJobs(e.flowId));
          for (const s of [...this.streams]) if (s.live) this.deliver(s, e, flows);
          this.tailCursor = e.position!;
        }
      } catch (err) {
        this.logger.error("reading the event log for streams failed", { err });
      }
      if (!full && !this.closing && this.streams.size > 0) {
        await new Promise<void>((resolve) => {
          const done = () => {
            clearTimeout(t);
            this.tailWake = undefined;
            resolve();
          };
          const t = setTimeout(done, pollMs);
          t.unref();
          this.tailWake = done;
        });
      }
      // Checked and cleared in one step: a stream that arrives later starts a new tail.
      if (this.closing || this.streams.size === 0) {
        this.offBus?.();
        this.offBus = undefined;
        this.tailCursor = undefined;
        this.tailStarting = undefined;
        return;
      }
    }
  }
}

/**
 * `types` (comma list: "*", event types, or prefixes ending in "*"), `queue` and `jobId` (comma lists),
 * `batch` (a batch id), `worker` (repeated), `tags` (comma list) and `tagMatch`.
 */
function parseFilter(query: URLSearchParams): EventFilter {
  const list = (name: string) =>
    (query.get(name) ?? "")
      .split(",")
      .map((v) => v.trim())
      .filter(Boolean);
  const events = list("types");
  for (const t of events) {
    if (t === "*" || STREAM_EVENTS.includes(t)) continue;
    if (t.endsWith("*") && t.length > 1 && STREAM_EVENTS.some((e) => e.startsWith(t.slice(0, -1)))) continue;
    throw new ValidationError(`unknown event type ${t} in types (use event types, prefixes ending in *, or *)`);
  }
  const queues = list("queue");
  for (const q of queues) if (!NAME_PATTERN.test(q)) throw new ValidationError(`invalid queue name ${q}`);
  // One batch: its own events and its jobs'. (A batch id that doesn't exist, or another tenant's, matches nothing.)
  const batch = query.get("batch");
  if (batch !== null && (batch.trim() === "" || batch.length > 256)) throw new ValidationError("batch must be a batch id");
  // `worker`, repeated for several (a worker id may contain commas): only events about them.
  const workers = query.getAll("worker");
  if (workers.length > MAX_STREAM_WORKERS) throw new ValidationError(`a stream can name at most ${MAX_STREAM_WORKERS} workers`);
  for (const w of workers) checkRegistryWorkerId(w);
  const jobIds = list("jobId");
  if (jobIds.length > 100) throw new ValidationError("jobId can list at most 100 jobs");
  for (const id of jobIds) if (id.length > 128) throw new ValidationError(`invalid job id ${id.slice(0, 20)}...`);
  // As GET /v1/jobs takes them: a comma list (each tag checked, at most MAX_FILTER_TAGS), and all or any.
  const { tags, tagMatch } = checkTagFilter(commaTags(query.get("tags")), query.get("tagMatch") ?? undefined);
  return { events: events.length > 0 ? events : ["*"], queues, tags, tagMatch, ...(batch !== null ? { batchId: batch } : {}), workers, ...(jobIds.length > 0 ? { jobIds } : {}) };
}

/** The most workers one stream can filter on. */
const MAX_STREAM_WORKERS = 20;

/** Last-Event-Id (sent by EventSource when it reconnects) wins over ?after. */
function parseAfter(ctx: RequestContext): number | undefined {
  const header = ctx.req.headers["last-event-id"];
  const raw = (Array.isArray(header) ? header[0] : header) ?? ctx.query.get("after") ?? undefined;
  if (raw === undefined || raw === "") return undefined;
  if (!/^\d+$/.test(raw.trim()) || !Number.isSafeInteger(Number(raw))) {
    throw new ValidationError("Last-Event-Id and after must be an event position (a non-negative integer)");
  }
  return Number(raw);
}
