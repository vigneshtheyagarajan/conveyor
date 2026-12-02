import { Broker } from "./broker/broker.js";
import { Maintenance } from "./broker/maintenance.js";
import { ApiServer } from "./api/server.js";
import { loadConfig, type ConveyorConfig } from "./core/config.js";
import { Conveyor } from "./core/conveyor.js";
import { createLogger, type Logger } from "./core/logger.js";
import { conveyorMetrics } from "./metrics/conveyor-metrics.js";
import type { MetricsRegistry } from "./metrics/registry.js";
import { Scheduler } from "./scheduler/scheduler.js";
import { createStore, type StoreChoice } from "./storage/create-store.js";
import type { Store } from "./storage/store.js";
import { WebhookDispatcher } from "./webhooks/dispatcher.js";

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
  webhooks: WebhookDispatcher;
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
  const webhooks = new WebhookDispatcher(conveyor);
  const metrics = conveyorMetrics(conveyor);
  const api = new ApiServer({ conveyor, broker, scheduler, webhooks, metrics });

  return {
    config,
    store,
    backend: choice,
    logger,
    conveyor,
    broker,
    scheduler,
    maintenance,
    webhooks,
    metrics,
    api,
    async start() {
      maintenance.start();
      scheduler.start();
      webhooks.start();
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
      await webhooks.stop();
      await store.close();
    },
  };
}
