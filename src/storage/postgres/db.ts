// What PostgresStore needs from a PostgreSQL connection: queries, and transactions on one
// connection. Implemented over a `pg` pool (pg-db.ts) and, in tests, over PGlite.
import { AsyncLocalStorage } from "node:async_hooks";

export type Row = Record<string, unknown>;

export interface QueryResult<R = Row> {
  rows: R[];
  /** Rows inserted, updated or deleted (or returned, for a SELECT). */
  rowCount: number;
}

export interface Queryable {
  /** One statement, with $1, $2, ... parameters. */
  query<R = Row>(sql: string, params?: readonly unknown[]): Promise<QueryResult<R>>;
  /** A script of several statements, without parameters (migrations). */
  exec(sql: string): Promise<void>;
}

/** What a listener reports. Notifications are hints: nothing should be read from them but "look". */
export interface ListenHandlers {
  /** A notification on the channel, with its payload. */
  onNotify(payload: string): void;
  /** The connection was lost and is back: notifications sent meanwhile were missed. */
  onReconnect?(): void;
  /** The connection failed or was lost (it is retried). */
  onError?(err: Error): void;
}

export interface Listener {
  /** Stop listening and close the connection (and any pending reconnect). */
  close(): Promise<void>;
}

export interface Db extends Queryable {
  /**
   * LISTEN on `channel` on a connection of its own, outside the pool (so it doesn't take one of
   * the pool's connections), reconnecting if it drops. Not every Db can (PGlite in tests can't).
   */
  listen?(channel: string, handlers: ListenHandlers): Promise<Listener>;
  /**
   * Run `fn` in a transaction on one connection: BEGIN, `fn`, COMMIT, or ROLLBACK if it throws.
   * The connection goes back to the pool whatever happens. A deadlock or serialization failure
   * (which PostgreSQL rolled back) runs the whole transaction again, a few times, so `fn` must
   * have no effects outside the transaction.
   */
  transaction<T>(fn: (tx: Queryable) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

/** What a driver provides; `wrapDb` adds the rest. */
export interface Driver extends Queryable {
  listen?(channel: string, handlers: ListenHandlers): Promise<Listener>;
  /** BEGIN, fn on one connection, COMMIT or ROLLBACK; always give the connection back. */
  transaction<T>(fn: (tx: Queryable) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

/** SQLSTATEs after which PostgreSQL has rolled the transaction back and it can run again. */
const RETRYABLE = new Set(["40001", "40P01"]); // serialization_failure, deadlock_detected
/** A transaction runs at most this many times; then the last error is thrown. */
export const MAX_ATTEMPTS = 5;

/**
 * Wait before running a transaction again, after `attempt` failed: exponential (5, 10, 20, 40 ms
 * ceilings) with full jitter, so transactions that collided don't collide again in step.
 */
export function retryDelayMs(attempt: number, random = Math.random): number {
  return random() * 5 * 2 ** (attempt - 1);
}

export const sqlState = (err: unknown): string | undefined => (err as { code?: unknown })?.code as string | undefined;

/**
 * Set, in the async context of a Db.transaction's `fn`, while that `fn` runs; cleared when it
 * returns (the transaction commits then), so code that outlives it sees it closed.
 */
const openTransaction = new AsyncLocalStorage<{ open: boolean }>();
/** Every Db made by wrapDb: its query runs on the pool, outside any transaction. */
const pools = new WeakSet<object>();

/**
 * Whether a query through `q` belongs to a transaction that is still open: the call runs inside a
 * Db.transaction's `fn`, before it returned, and `q` is not the pool. (A transaction's client,
 * or a wrapper of it, is the only other thing there; after the `fn` has returned, nothing is.)
 * What must be written in the same transaction as a change (its events) checks this first.
 */
export function isOpenTransaction(q: Queryable): boolean {
  return openTransaction.getStore()?.open === true && !pools.has(q);
}

/**
 * A Db over a driver, with two safeguards:
 * - Retries of transactions PostgreSQL rolled back because of a deadlock or serialization failure.
 * - A query on the pool (or a nested transaction) while a transaction is open in the same async
 *   context throws. It would run on another connection, outside the transaction, and while the
 *   transaction holds locks it may wait for them forever, or for a connection the transaction
 *   itself holds.
 */
export function wrapDb(driver: Driver, options: { onRetry?: (err: unknown, attempt: number) => void; sleep?: (ms: number) => Promise<void> } = {}): Db {
  const inTransaction = new AsyncLocalStorage<true>();
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  // Calls in progress, so that close() can let them finish before ending the pool.
  const active = new Set<Promise<unknown>>();
  let closing: Promise<void> | undefined;
  const track = <T>(p: Promise<T>): Promise<T> => {
    active.add(p);
    p.then(
      () => active.delete(p),
      () => active.delete(p),
    );
    return p;
  };
  const open = () => {
    if (closing) throw new Error("the database connection is closed");
  };
  const outside = (what: string) => {
    if (inTransaction.getStore()) {
      throw new Error(`${what} while a transaction is open in the same call: use the transaction's client (a bug in the store)`);
    }
  };
  const db: Db = {
    query: async (sql, params) => {
      outside("a query on the pool");
      open();
      return track(driver.query(sql, params));
    },
    exec: async (sql) => {
      outside("a script on the pool");
      open();
      return track(driver.exec(sql));
    },
    async transaction(fn) {
      outside("a nested transaction");
      open();
      return track(
        (async () => {
          for (let attempt = 1; ; attempt++) {
            try {
              return await driver.transaction((tx) =>
                inTransaction.run(true, () => {
                  const state = { open: true };
                  return openTransaction.run(state, async () => {
                    try {
                      return await fn(tx);
                    } finally {
                      state.open = false;
                    }
                  });
                }),
              );
            } catch (err) {
              if (!RETRYABLE.has(sqlState(err) ?? "") || attempt >= MAX_ATTEMPTS) throw err;
              options.onRetry?.(err, attempt);
              // The failed transaction has been rolled back and its connection given back: the
              // wait holds no connection and no lock.
              await sleep(retryDelayMs(attempt));
            }
          }
        })(),
      );
    },
    ...(driver.listen ? { listen: driver.listen.bind(driver) } : {}),
    /** Refuse new calls at once, let the ones in progress finish, then end the pool. */
    close: () =>
      (closing ??= (async () => {
        await Promise.allSettled([...active]);
        await driver.close();
      })()),
  };
  pools.add(db);
  return db;
}

/**
 * int8 (bigint, count(*)) as a JavaScript number. Every value Conveyor stores is a safe integer
 * (times in ms, counts), so anything else means the data can't be represented: refuse it rather
 * than round it.
 */
export function parseInt8(text: string): number {
  const n = Number(text);
  if (!Number.isSafeInteger(n)) throw new RangeError(`int8 value ${text} is outside JavaScript's safe integer range`);
  return n;
}

/** numeric (sum() of bigints, for instance) as a JavaScript number. */
export function parseNumeric(text: string): number {
  const n = Number(text);
  if (!Number.isFinite(n)) throw new RangeError(`numeric value ${text} can't be represented as a JavaScript number`);
  return n;
}

export const INT8_OID = 20;
export const NUMERIC_OID = 1700;

/**
 * Schema names Conveyor accepts: lowercase SQL identifiers (so they mean the same quoted or not),
 * not a system schema. PostgreSQL limits identifiers to 63 bytes.
 */
export const SCHEMA_NAME = /^(?!pg_)[a-z_][a-z0-9_]{0,62}$/;

export function checkSchemaName(name: string): string {
  if (typeof name !== "string" || !SCHEMA_NAME.test(name)) {
    throw new Error(
      `invalid PostgreSQL schema name ${JSON.stringify(name)}: use a lowercase identifier (a-z, 0-9 and _, not starting with a digit or "pg_", at most 63 characters)`,
    );
  }
  return name;
}

/** An identifier, quoted. Only for names that passed checkSchemaName (or are constants). */
export const quoteIdent = (name: string) => `"${name.replaceAll('"', '""')}"`;
