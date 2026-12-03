import type { Conveyor } from "../core/conveyor.js";
import type { Logger } from "../core/logger.js";
import type { QueueWatch } from "../storage/store.js";

export interface EventSequencerOptions {
  /** How often to look for events without being nudged. Default: the config's eventPollMs. */
  pollMs?: number;
  /** Events per round (one transaction). Default 500. */
  batchSize?: number;
  /**
   * The least time between the starts of two rounds, however often it is nudged (every commit
   * nudges it): its load on the database stays bounded whatever the commit rate. A full round is
   * followed at once by the next. Default 50.
   */
  minIntervalMs?: number;
}

/**
 * Gives events their positions in the log on PostgreSQL, where they are written without one
 * (see PostgresStore.sequenceEvents): a loop that runs a round whenever it is nudged, and at least
 * every `pollMs`, and goes on at once while rounds come back full. Nudges come from this process's
 * own commits (every event published on its EventBus) and from processes that run no sequencer of
 * their own, such as the CLI (their transactions that write events also NOTIFY, where LISTEN is
 * available); polling covers the rest, including other sequencing processes' commits. Rounds
 * start at most every `minIntervalMs` however often it is nudged, so its load on the database is
 * bounded by time, not by the commit rate.
 *
 * Any number of processes can run one (`serve` and every `conveyor worker` do): a round takes a
 * transaction-scoped advisory lock, and a round that finds it held does nothing. On SQLite
 * (positions given on insert) start() does nothing.
 */
export class EventSequencer {
  private running = false;
  private loopDone?: Promise<void>;
  private wakeUp?: () => void;
  /** Ends the current wait, nudgeable or not (stop()). */
  private stopWait?: () => void;
  private nudged = false;
  private watch?: Promise<QueueWatch | undefined>;
  private offBus?: () => void;
  private logger: Logger;
  private readonly pollMs: number;
  private readonly batchSize: number;
  private readonly minIntervalMs: number;
  private lastRound = 0;
  private sequencedListeners = new Set<(n: number) => void>();
  /** Events this sequencer gave positions to. */
  sequenced = 0;
  /** Rounds run (including those that found nothing, or the lock held). */
  rounds = 0;

  constructor(
    private conveyor: Conveyor,
    opts: EventSequencerOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "sequencer" });
    this.pollMs = opts.pollMs ?? conveyor.config.eventPollMs;
    this.batchSize = opts.batchSize ?? 500;
    this.minIntervalMs = opts.minIntervalMs ?? 50;
  }

  get active(): boolean {
    return this.running;
  }

  start(): void {
    const { system: store, events } = this.conveyor;
    if (this.running || store.positionsOnInsert) return;
    this.running = true;
    const nudge = () => this.nudge();
    // Every event this process publishes was just committed. (Progress isn't recorded.)
    this.offBus = events.onAny((event) => event !== "job.progress" && nudge());
    // This process's commits nudge it in-process: no need for them to NOTIFY (see the store).
    store.sequencerRunning?.(true);
    this.watch = store.watchEvents?.({ onEvents: nudge, onReconnect: nudge }).catch((err) => {
      this.logger.warn("no nudges from the database; sequencing by polling", { err });
      return undefined;
    });
    this.loopDone = this.loop();
  }

  /** Be told after each round that gave positions (readers of the log can look now). */
  onSequenced(listener: (n: number) => void): () => void {
    this.sequencedListeners.add(listener);
    return () => this.sequencedListeners.delete(listener);
  }

  /** Run a round soon (now, if the loop is waiting). */
  nudge(): void {
    this.nudged = true;
    this.wakeUp?.();
  }

  /** Stop the loop, and resolve once the round in progress (if any) has finished and the listener is closed. */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.offBus?.();
    this.stopWait?.();
    await this.loopDone;
    this.conveyor.system.sequencerRunning?.(false);
    await (await this.watch)?.close();
  }

  private async loop(): Promise<void> {
    let full = false;
    // Whether the next round is a retry of a nudged round that found nothing: it may have found
    // the lock held by another process's round, which started before this process's commit.
    let retry = false;
    let nudgedRound = true; // the first round looks at once
    while (this.running) {
      // Not sooner than minIntervalMs after the last round (unless that one was full): nudges
      // that arrive meanwhile are all served by the next round.
      const wait = full ? 0 : this.lastRound + this.minIntervalMs - Date.now();
      if (wait > 0) await this.idle(wait, false);
      if (!this.running) break;
      this.lastRound = Date.now();
      this.nudged = false;
      let n = 0;
      try {
        n = await this.conveyor.system.sequenceEvents(this.batchSize);
        this.rounds++;
        this.sequenced += n;
        if (n > 0) for (const l of this.sequencedListeners) l(n);
      } catch (err) {
        this.logger.error("sequencing events failed", { err });
      }
      if (!this.running) break;
      // A full round: there may be more. A nudge during the round: something committed since.
      full = n === this.batchSize;
      if (full || this.nudged) {
        nudgedRound = true;
        retry = false;
        continue;
      }
      // A nudged round that found nothing: once more, minIntervalMs later (the loop waits that).
      if (nudgedRound && n === 0 && !retry) {
        retry = true;
        continue;
      }
      retry = false;
      await this.idle(this.pollMs, true);
      nudgedRound = this.nudged;
    }
  }

  /** Wait `ms`; a nudge ends the wait early only if `nudgeable`. stop() always ends it. */
  private idle(ms: number, nudgeable: boolean): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.wakeUp = undefined;
        this.stopWait = undefined;
        resolve();
      };
      const timer = setTimeout(done, ms);
      timer.unref();
      this.stopWait = done;
      this.wakeUp = nudgeable ? done : undefined;
    });
  }
}
