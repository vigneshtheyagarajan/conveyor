import { Broker } from "./broker/broker.js";
import { Maintenance } from "./broker/maintenance.js";
import { ApiServer } from "./api/server.js";
import { loadConfig, type ConveyorConfig } from "./core/config.js";
import { Conveyor } from "./core/conveyor.js";
import { createLogger, type Logger } from "./core/logger.js";
import { conveyorMetrics } from "./metrics/conveyor-metrics.js";
import type { MetricsRegistry } from "./metrics/registry.js";
import { MetricsFolder } from "./metrics/folder.js";
import { ClaimStatsFlusher } from "./metrics/claim-stats.js";
import { Scheduler } from "./scheduler/scheduler.js";
import { createStore, type StoreChoice } from "./storage/create-store.js";
import type { Store } from "./storage/store.js";
import { WebhookDispatcher } from "./webhooks/dispatcher.js";
import { EventSequencer } from "./events/sequencer.js";
import { EventStreams } from "./api/event-stream.js";

/** Everything `conveyor serve` runs, wired together. */
export interface Runtime {
  config: ConveyorConfig;
  store: Store;
  /** Which backend the configuration selected, and where. */
  backend: StoreChoice;
  logger: Logger;
  conveyor: Conveyor;
  broker: Broker;
  scheduler: Scheduler;
  maintenance: Maintenance;
  /** Gives events their positions (PostgreSQL; does nothing on SQLite). */
  sequencer: EventSequencer;
  webhooks: WebhookDispatcher;
  /** Folds the event log into the stored metrics (conveyor_jobs_*_total, histograms). */
  metricsFolder: MetricsFolder;
  metrics: MetricsRegistry;
  api: ApiServer;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export async function createRuntime(overrides: Partial<ConveyorConfig> = {}): Promise<Runtime> {
  const config = loadConfig(process.env, overrides);
  const logger = createLogger(config.logLevel, { service: "conveyor" });
  const { store, choice } = await createStore(config, { env: process.env, logger });
  const conveyor = new Conveyor({ store, config, logger });
  try {
    await conveyor.init();
  } catch (err) {
    await store.close();
    throw err;
  }
  logger.info("database ready", { backend: choice.backend, location: choice.location });
  const broker = new Broker(conveyor);
  const scheduler = new Scheduler(conveyor);
  const maintenance = new Maintenance(conveyor);
  const sequencer = new EventSequencer(conveyor);
  // Webhook delivery (fan-out from the event log, and sending) runs in `serve` only.
  const webhooks = new WebhookDispatcher(conveyor);
  // GET /v1/events: told when this process's sequencer gives events their positions (PostgreSQL).
  const streams = new EventStreams(conveyor);
  sequencer.onSequenced(() => streams.nudge());
  const metricsFolder = new MetricsFolder(conveyor);
  const metrics = conveyorMetrics(conveyor, { webhooks, streams, folder: metricsFolder });
  // What this process's claims (HTTP leases) ran into, into the database every few seconds.
  const claimStats = new ClaimStatsFlusher(store, logger);
  const api = new ApiServer({ conveyor, broker, scheduler, webhooks, metrics, streams });

  return {
    config,
    store,
    backend: choice,
    logger,
    conveyor,
    broker,
    scheduler,
    maintenance,
    sequencer,
    webhooks,
    metricsFolder,
    metrics,
    api,
    async start() {
      maintenance.start();
      sequencer.start();
      scheduler.start();
      webhooks.start();
      metricsFolder.start();
      claimStats.start();
      const addr = await api.listen(config.port, config.host);
      logger.info("conveyor listening", { url: `http://${addr.address}:${addr.port}` });
    },
    /**
     * Stop everything and release every handle: first nothing new starts (timers, new HTTP
     * connections), then the work in progress finishes (a scheduler tick, maintenance tasks,
     * requests, webhook deliveries), and only then is the store closed (for PostgreSQL: its
     * in-flight calls finish, then the pool is ended).
     */
    async stop() {
      await Promise.all([scheduler.stop(), maintenance.stop(), api.close()]);
      await Promise.all([webhooks.stop(), metricsFolder.stop(), claimStats.stop()]);
      // Last before the store: what the others committed while stopping gets its positions now
      // or from the next sequencer to run (here or in another process).
      await sequencer.stop();
      await store.close();
    },
  };
}
