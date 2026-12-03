import type { Conveyor } from "../core/conveyor.js";
import type { Logger } from "../core/logger.js";
import { foldEvents } from "./fold.js";

export interface MetricsFolderOptions {
  /** How often the loop folds new events (start()). Default 1000. */
  pollMs?: number;
  /** Events per transaction. Default 500. */
  batchSize?: number;
}

/**
 * The "metrics" consumer of the event log: folds events into the stored metric samples
 * (src/metrics/fold.ts), the increments and the move of its cursor in one transaction, so each
 * event is counted once whichever process folds it. It is a system consumer: it reads every
 * tenant's events, and each sample it writes carries the event's tenant. `serve` runs it in the background and before
 * each /metrics scrape (so a scrape is up to date); any number of processes can.
 */
export class MetricsFolder {
  static readonly CONSUMER = "metrics";
  private registered = false;
  private current?: Promise<number>;
  private running = false;
  private loopDone?: Promise<void>;
  private wakeUp?: () => void;
  private logger: Logger;

  constructor(
    private conveyor: Conveyor,
    private opts: MetricsFolderOptions = {},
  ) {
    this.logger = conveyor.logger.child({ component: "metrics" });
  }

  /**
   * Fold the events not folded yet; resolves with how many. A call while one is in progress
   * waits for it. Stops early if another process holds the cursor (it is folding them).
   */
  fold(): Promise<number> {
    this.current ??= this.foldAll().finally(() => (this.current = undefined));
    return this.current;
  }

  private async foldAll(): Promise<number> {
    const { system, clock, config } = this.conveyor;
    const batch = this.opts.batchSize ?? 500;
    if (!this.registered) {
      // From the oldest event left: events from before the first fold count too.
      await system.registerConsumer(MetricsFolder.CONSUMER, "start", clock.now());
      this.registered = true;
    }
    let folded = 0;
    for (;;) {
      const res = await system.consumeEvents(
        MetricsFolder.CONSUMER,
        batch,
        (events) => ({ metrics: { samples: foldEvents(events), maxQueues: config.metricsMaxQueues } }),
        clock.now(),
      );
      if (res.status !== "consumed") return folded;
      folded += res.events.length;
      if (res.events.length < batch) return folded;
    }
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loopDone = (async () => {
      while (this.running) {
        try {
          await this.fold();
        } catch (err) {
          this.logger.error("folding metrics failed", { err });
        }
        if (!this.running) break;
        await new Promise<void>((resolve) => {
          const done = () => {
            clearTimeout(t);
            this.wakeUp = undefined;
            resolve();
          };
          const t = setTimeout(done, this.opts.pollMs ?? 1000);
          t.unref();
          this.wakeUp = done;
        });
      }
    })();
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wakeUp?.();
    await this.loopDone;
    await this.current;
  }
}
