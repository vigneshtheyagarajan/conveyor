// A Db over a `pg` (node-postgres) pool. `pg` is an optional peer dependency: it is imported here,
// dynamically, only when a PostgreSQL database is used, so SQLite users never need it.
import type { Pool, PoolClient, PoolConfig } from "pg";
import { INT8_OID, NUMERIC_OID, parseInt8, parseNumeric, quoteIdent, wrapDb, type Db, type Driver, type ListenHandlers, type Listener, type Queryable } from "./db.js";

export interface PgOptions {
  /** Most connections the pool opens. */
  poolSize?: number;
  /** Errors of idle connections (the server restarted, the network dropped). Ignored by default: the pool replaces them. */
  onError?: (err: Error) => void;
  /** Called when a transaction is run again after a deadlock or serialization failure. */
  onRetry?: (err: unknown, attempt: number) => void;
  /** How long to wait for a connection: to open one, or for one to be free in the pool. */
  connectTimeoutMs?: number;
  /** statement_timeout of every connection: the longest a statement may run. 0 or unset: no limit. */
  statementTimeoutMs?: number;
  /** idle_in_transaction_session_timeout of every connection (a server-side backstop). 0 or unset: no limit. */
  idleInTransactionTimeoutMs?: number;
}

/** The message for a missing `pg`, naming what to install. */
export const PG_MISSING =
  'PostgreSQL support needs the "pg" package, which is an optional peer dependency of conveyor-queue: run `npm install pg@^8.23.1`';

type PgModule = typeof import("pg");

/** Import `pg` (`importer` is for tests). Without it installed, an error saying what to install. */
export async function loadPg(importer: () => Promise<unknown> = () => import("pg")): Promise<PgModule> {
  try {
    const mod = (await importer()) as PgModule & { default?: PgModule };
    return mod.default ?? mod;
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (code === "ERR_MODULE_NOT_FOUND" || code === "MODULE_NOT_FOUND") throw new Error(PG_MISSING, { cause: err });
    throw err;
  }
}

export async function connectPg(url: string, options: PgOptions = {}, load: () => Promise<PgModule> = () => loadPg()): Promise<Db> {
  const pg = await load();
  const config: PoolConfig = {
    connectionString: url,
    max: options.poolSize ?? 10,
    connectionTimeoutMillis: options.connectTimeoutMs ?? 0,
    ...(options.statementTimeoutMs ? { statement_timeout: options.statementTimeoutMs } : {}),
    ...(options.idleInTransactionTimeoutMs ? { idle_in_transaction_session_timeout: options.idleInTransactionTimeoutMs } : {}),
    // int8 and numeric as numbers, not strings: for this pool only, not for every pg user in
    // the process (pg.types.setTypeParser would change them globally).
    types: {
      getTypeParser: ((oid: number, format?: string) => {
        if (format !== "binary" && oid === INT8_OID) return parseInt8;
        if (format !== "binary" && oid === NUMERIC_OID) return parseNumeric;
        return pg.types.getTypeParser(oid, format as never);
      }) as typeof pg.types.getTypeParser,
    },
  };
  const pool = new pg.Pool(config);
  const { max: _max, connectionTimeoutMillis, ...clientConfig } = config;
  // Without a listener, a connection's error (the server restarted, the connection was killed)
  // is an uncaught exception that crashes the process. The pool listens on idle connections only
  // ("error" on the pool); a connection that is checked out, in the middle of a transaction, needs
  // its own listener. The query that was running fails anyway, and the transaction with it.
  pool.on("error", (err) => options.onError?.(err));
  pool.on("connect", (client) => client.on("error", (err) => options.onError?.(err)));
  const driver: Driver = {
    ...poolDriver(pool),
    listen: (channel, handlers) => listen(pg, { ...clientConfig, connectionTimeoutMillis }, channel, handlers),
  };
  return wrapDb(driver, { onRetry: options.onRetry });
}

/** Reconnect waits: 100 ms doubling up to 5 s, with jitter. */
export function reconnectDelayMs(attempt: number, random = Math.random): number {
  return Math.min(5000, 100 * 2 ** attempt) * (0.5 + random() / 2);
}

/**
 * LISTEN on a client of its own (not from the pool). When the connection drops (the server
 * restarted, the backend was terminated, the network failed), it reconnects with backoff and
 * calls onReconnect: notifications sent while it was away are lost, and the caller should look
 * for work once. A first connection that fails is retried the same way; meanwhile the caller
 * keeps polling, as it would without LISTEN.
 */
async function listen(pg: PgModule, config: PoolConfig, channel: string, handlers: ListenHandlers): Promise<Listener> {
  let client: InstanceType<PgModule["Client"]> | undefined;
  let closed = false;
  let failures = 0;
  let timer: NodeJS.Timeout | undefined;

  const retry = () => {
    if (closed || timer) return;
    client = undefined;
    timer = setTimeout(() => {
      timer = undefined;
      void connect(true);
    }, reconnectDelayMs(failures++));
  };

  /** `afterLoss`: notifications may have been missed since the listener last worked (or tried to start). */
  const connect = async (afterLoss: boolean) => {
    const c = new pg.Client({ ...config, application_name: "conveyor listener", keepAlive: true });
    // Without listeners, the connection's errors would be uncaught exceptions.
    c.on("error", (err) => handlers.onError?.(err));
    c.on("end", () => {
      if (client === c) retry();
    });
    c.on("notification", (msg) => {
      if (msg.channel === channel) handlers.onNotify(msg.payload ?? "");
    });
    try {
      await c.connect();
      await c.query(`LISTEN ${quoteIdent(channel)}`);
    } catch (err) {
      handlers.onError?.(err as Error);
      await c.end().catch(() => {});
      retry();
      return;
    }
    if (closed) {
      await c.end().catch(() => {});
      return;
    }
    client = c;
    failures = 0;
    if (afterLoss) handlers.onReconnect?.();
  };

  await connect(false);
  return {
    async close() {
      closed = true;
      if (timer) clearTimeout(timer);
      timer = undefined;
      const c = client;
      client = undefined;
      await c?.end().catch(() => {});
    },
  };
}

function clientQueryable(client: Pool | PoolClient): Queryable {
  return {
    async query(sql, params) {
      const res = await client.query(sql, params as unknown[] | undefined);
      return { rows: res.rows, rowCount: res.rowCount ?? 0 };
    },
    async exec(sql) {
      // No parameters: the simple protocol, which runs several statements.
      await client.query(sql);
    },
  };
}

function poolDriver(pool: Pool): Driver {
  return {
    ...clientQueryable(pool),
    async transaction(fn) {
      const client = await pool.connect();
      // Whether the connection can be reused: not if BEGIN, ROLLBACK or COMMIT failed other than
      // with an error from the server (the connection broke, or is in an unknown state). An Error
      // passed to release() closes the connection instead of returning it to the pool.
      let discard: Error | undefined;
      try {
        try {
          await client.query("BEGIN");
        } catch (err) {
          discard = err as Error;
          throw err;
        }
        let result;
        try {
          result = await fn(clientQueryable(client));
        } catch (err) {
          try {
            await client.query("ROLLBACK");
          } catch (rollbackErr) {
            discard = rollbackErr as Error;
          }
          throw err;
        }
        try {
          await client.query("COMMIT");
        } catch (err) {
          // A server error at COMMIT (a serialization failure, say) has rolled the transaction
          // back and left the connection usable. Anything else: whether it committed is unknown.
          if (!fromServer(err)) discard = err as Error;
          throw err;
        }
        return result;
      } finally {
        client.release(discard ?? false);
      }
    },
    close: () => pool.end(),
  };
}

/** An error the server sent (it has a severity); not one from the connection (reset, closed). */
const fromServer = (err: unknown) => typeof (err as { severity?: unknown })?.severity === "string";
