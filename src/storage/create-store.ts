// The one place that decides which backend a process uses.
//
// CONVEYOR_DATABASE_URL set to a postgres:// or postgresql:// URL: PostgreSQL, in the schema
// CONVEYOR_DATABASE_SCHEMA, with CONVEYOR_DATABASE_POOL_SIZE connections. Not set: the SQLite file
// at CONVEYOR_DB (or --db), exactly as before. PostgreSQL's code, and with it the optional `pg`
// package, is only loaded when it is selected.
import { redactUrl, type ConveyorConfig } from "../core/config.js";
import type { Logger } from "../core/logger.js";
import { SqliteStore, type SqliteStoreOptions } from "./sqlite-store.js";
import type { Store } from "./store.js";

export interface StoreChoice {
  backend: "sqlite" | "postgres";
  /** Where, for logs and messages: the file, or the URL without its password and the schema. */
  location: string;
  /** Things the operator should know (say, a setting that is ignored). */
  warnings: string[];
}

/**
 * Which backend `config` selects. `dbPathGiven`: a SQLite path was given explicitly, on the
 * command line (--db), which can't go with a PostgreSQL URL. `env` is only used to warn about an
 * ignored CONVEYOR_DB.
 */
export function chooseStore(config: ConveyorConfig, opts: { dbPathGiven?: boolean; env?: NodeJS.ProcessEnv } = {}): StoreChoice {
  if (config.databaseUrl === null) return { backend: "sqlite", location: config.dbPath, warnings: [] };
  if (opts.dbPathGiven) {
    throw new Error("--db selects a SQLite file, but CONVEYOR_DATABASE_URL selects PostgreSQL: use one or the other");
  }
  const warnings = opts.env?.CONVEYOR_DB
    ? [`CONVEYOR_DB (${opts.env.CONVEYOR_DB}) is ignored: CONVEYOR_DATABASE_URL is set, so Conveyor uses PostgreSQL`]
    : [];
  return { backend: "postgres", location: `${redactUrl(config.databaseUrl)} (schema ${config.databaseSchema})`, warnings };
}

export interface CreateStoreOptions {
  /** See chooseStore. */
  dbPathGiven?: boolean;
  env?: NodeJS.ProcessEnv;
  /** Warnings, and PostgreSQL connection errors outside any call. */
  logger?: Logger;
  /** SQLite only: open read-only (see SqliteStoreOptions.readOnly). */
  sqlite?: SqliteStoreOptions;
}

/** Open the store `config` selects (see chooseStore). Fails, saying what to install, if PostgreSQL is selected and `pg` is missing. */
export async function createStore(config: ConveyorConfig, opts: CreateStoreOptions = {}): Promise<{ store: Store; choice: StoreChoice }> {
  const choice = chooseStore(config, opts);
  for (const w of choice.warnings) opts.logger?.warn(w);
  if (choice.backend === "sqlite") return { store: new SqliteStore(config.dbPath, opts.sqlite), choice };
  const { connectPostgresStore } = await import("./postgres/postgres-store.js");
  const store = await connectPostgresStore(config.databaseUrl!, {
    schema: config.databaseSchema,
    poolSize: config.databasePoolSize,
    connectTimeoutMs: config.databaseConnectTimeoutMs,
    statementTimeoutMs: config.databaseStatementTimeoutMs,
    idleInTransactionTimeoutMs: config.databaseIdleInTransactionTimeoutMs,
    listen: config.databaseListen,
    onError: (err) => opts.logger?.warn("database connection error", { err }),
    onRetry: (err, attempt) => opts.logger?.debug("transaction retried", { attempt, code: (err as { code?: string }).code }),
  });
  return { store, choice };
}
