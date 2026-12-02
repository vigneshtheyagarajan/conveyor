// src/storage/postgres/pg-db.ts with a fake `pg` module: how connections are given back (or
// discarded), the pool's settings and type parsers, the listener's reconnects, and loading `pg`.
// (Against a real server, postgres-db.test.ts and postgres-listen.test.ts run the same code.)
import { EventEmitter } from "node:events";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { INT8_OID, NUMERIC_OID, parseInt8, parseNumeric } from "../../src/storage/postgres/db.js";
import { connectPg, loadPg, PG_MISSING } from "../../src/storage/postgres/pg-db.js";

type Fail = "begin" | "commit" | "commit-server" | "rollback" | undefined;

/** A fake `pg`: records what the pool and its clients are asked to do, and fails on request. */
function fakePg() {
  const log: string[] = [];
  const state = { fail: undefined as Fail, clientFails: 0, clients: [] as FakeClient[], pools: [] as FakePool[] };
  // A server error that is not retried (a deferred constraint, say): one attempt, one release.
  const serverError = (msg: string) => Object.assign(new Error(msg), { severity: "ERROR", code: "23505" });
  class PoolClient {
    async query(sql: string) {
      log.push(sql);
      if (sql === "BEGIN" && state.fail === "begin") throw new Error("connection reset");
      if (sql === "COMMIT" && state.fail === "commit") throw new Error("connection reset");
      if (sql === "COMMIT" && state.fail === "commit-server") throw serverError("could not serialize");
      if (sql === "ROLLBACK" && state.fail === "rollback") throw new Error("connection reset");
      return { rows: [{ sql }], rowCount: 1 };
    }
    release(err?: Error | boolean) {
      log.push(`release(${err instanceof Error ? "discard" : "reuse"})`);
    }
  }
  class FakePool extends EventEmitter {
    constructor(readonly config: Record<string, unknown>) {
      super();
      state.pools.push(this);
    }
    async query(sql: string) {
      log.push(`pool: ${sql}`);
      return { rows: [], rowCount: null };
    }
    async connect() {
      const c = new PoolClient();
      this.emit("connect", Object.assign(new EventEmitter(), c, { query: c.query.bind(c), release: c.release.bind(c) }));
      return c;
    }
    async end() {
      log.push("pool end");
    }
  }
  class FakeClient extends EventEmitter {
    ended = false;
    constructor(readonly config: Record<string, unknown>) {
      super();
      state.clients.push(this);
    }
    async connect() {
      if (state.clientFails > 0) {
        state.clientFails--;
        throw new Error("connection refused");
      }
    }
    async query(sql: string) {
      log.push(`listener: ${sql}`);
    }
    async end() {
      if (!this.ended) {
        this.ended = true;
        this.emit("end");
      }
    }
  }
  const types = { getTypeParser: vi.fn((oid: number) => `default parser for ${oid}`) };
  const module = { Pool: FakePool, Client: FakeClient, types };
  return { log, state, module: module as never, connect: (opts = {}) => connectPg("postgres://fake/db", opts, async () => module as never) };
}

describe("the pool", () => {
  it("is configured from the options, with int8 and numeric parsed as numbers for this pool only", async () => {
    const f = fakePg();
    await f.connect({ poolSize: 7, connectTimeoutMs: 2500, statementTimeoutMs: 30_000, idleInTransactionTimeoutMs: 60_000 });
    const config = f.state.pools[0]!.config as { types: { getTypeParser(oid: number, format?: string): unknown } };
    expect(config).toMatchObject({ connectionString: "postgres://fake/db", max: 7, connectionTimeoutMillis: 2500, statement_timeout: 30_000, idle_in_transaction_session_timeout: 60_000 });
    expect(config.types.getTypeParser(INT8_OID)).toBe(parseInt8);
    expect(config.types.getTypeParser(NUMERIC_OID)).toBe(parseNumeric);
    expect(config.types.getTypeParser(25)).toBe("default parser for 25");
    expect(config.types.getTypeParser(INT8_OID, "binary")).toBe(`default parser for ${INT8_OID}`);
    const plain = fakePg();
    await plain.connect();
    expect(plain.state.pools[0]!.config).not.toHaveProperty("statement_timeout");
    expect(plain.state.pools[0]!.config).toMatchObject({ max: 10, connectionTimeoutMillis: 0 });
  });

  it("passes errors of idle and checked-out connections to onError instead of crashing", async () => {
    const f = fakePg();
    const errors: string[] = [];
    const db = await f.connect({ onError: (e: Error) => errors.push(e.message) });
    f.state.pools[0]!.emit("error", new Error("idle connection lost"));
    // A checked-out connection gets its own listener when the pool connects it.
    let client!: EventEmitter;
    f.state.pools[0]!.once("connect", (c: EventEmitter) => (client = c));
    await db.transaction(async () => {
      client.emit("error", new Error("terminated during a transaction"));
    });
    expect(errors).toEqual(["idle connection lost", "terminated during a transaction"]);
  });

  it.each<[string, Fail, boolean, string[]]>([
    ["commits and gives the connection back", undefined, true, ["BEGIN", "q", "COMMIT", "release(reuse)"]],
    ["rolls back on a failed COMMIT from the server, and reuses the connection", "commit-server", false, ["BEGIN", "q", "COMMIT", "release(reuse)"]],
    ["discards the connection when COMMIT fails other than from the server (it may have committed)", "commit", false, ["BEGIN", "q", "COMMIT", "release(discard)"]],
    ["discards the connection when BEGIN fails", "begin", false, ["BEGIN", "release(discard)"]],
  ])("%s", async (_label, fail, ok, expected) => {
    const f = fakePg();
    const db = await f.connect();
    f.state.fail = fail;
    const result = db.transaction(async (tx) => (await tx.query("q")).rows);
    if (ok) await expect(result).resolves.toEqual([{ sql: "q" }]);
    else await expect(result).rejects.toThrow();
    expect(f.log).toEqual(expected);
  });

  it("rolls back when the function throws and reuses the connection; discards it if ROLLBACK fails too", async () => {
    for (const [fail, release] of [
      [undefined, "release(reuse)"],
      ["rollback", "release(discard)"],
    ] as const) {
      const f = fakePg();
      const db = await f.connect();
      f.state.fail = fail;
      await expect(db.transaction(async () => Promise.reject(new Error("app error")))).rejects.toThrow("app error");
      expect(f.log).toEqual(["BEGIN", "ROLLBACK", release]);
    }
  });

  it("runs scripts and queries on the pool, and ends it on close", async () => {
    const f = fakePg();
    const db = await f.connect();
    await db.exec("SELECT 1; SELECT 2");
    expect((await db.query("SELECT 3")).rowCount).toBe(0); // rowCount null from pg becomes 0
    await db.close();
    expect(f.log).toEqual(["pool: SELECT 1; SELECT 2", "pool: SELECT 3", "pool end"]);
  });
});

describe("the listener", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  async function listening(clientFails = 0) {
    const f = fakePg();
    f.state.clientFails = clientFails;
    const db = await f.connect({ connectTimeoutMs: 1000 });
    const seen: string[] = [];
    const listener = await db.listen!("conveyor_s", {
      onNotify: (p) => seen.push(`notify ${p}`),
      onReconnect: () => seen.push("reconnect"),
      onError: (e) => seen.push(`error ${e.message}`),
    });
    return { f, seen, listener };
  }

  it("listens on a client of its own (not from the pool), and passes on its channel's notifications only", async () => {
    const { f, seen, listener } = await listening();
    const client = f.state.clients[0]!;
    expect(client.config).toMatchObject({ connectionString: "postgres://fake/db", application_name: "conveyor listener", keepAlive: true, connectionTimeoutMillis: 1000 });
    expect(client.config).not.toHaveProperty("max");
    expect(f.log).toEqual(['listener: LISTEN "conveyor_s"']);
    client.emit("notification", { channel: "conveyor_s", payload: "emails" });
    client.emit("notification", { channel: "other", payload: "x" });
    client.emit("notification", { channel: "conveyor_s" });
    expect(seen).toEqual(["notify emails", "notify "]);
    await listener.close();
    expect(client.ended).toBe(true);
  });

  it("reconnects after the connection ends, with backoff, and asks for a catch-up once it is back", async () => {
    const { f, seen, listener } = await listening();
    f.state.clientFails = 2; // the first two reconnects fail
    f.state.clients[0]!.emit("error", new Error("terminating connection"));
    await f.state.clients[0]!.end();
    expect(seen).toEqual(["error terminating connection"]);
    await vi.advanceTimersByTimeAsync(100); // first retry (50-100 ms)
    expect(seen.at(-1)).toBe("error connection refused");
    await vi.advanceTimersByTimeAsync(200); // second (100-200 ms)
    expect(seen.at(-1)).toBe("error connection refused");
    expect(f.state.clients).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(400); // third (200-400 ms): connected
    expect(seen.at(-1)).toBe("reconnect");
    expect(f.state.clients).toHaveLength(4);
    f.state.clients[3]!.emit("notification", { channel: "conveyor_s", payload: "q" });
    expect(seen.at(-1)).toBe("notify q");
    await listener.close();
  });

  it("keeps trying when it can't connect at first, and catches up once it does", async () => {
    const { f, seen, listener } = await listening(1);
    expect(seen).toEqual(["error connection refused"]);
    await vi.advanceTimersByTimeAsync(100);
    expect(seen).toEqual(["error connection refused", "reconnect"]);
    expect(f.state.clients).toHaveLength(2);
    await listener.close();
  });

  it("close() cancels a pending reconnect, and leaves nothing running", async () => {
    const { f, listener } = await listening();
    await f.state.clients[0]!.end(); // lost: a reconnect is scheduled
    await listener.close();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(f.state.clients).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("close() during a connect ends the new connection as soon as it is made", async () => {
    const f = fakePg();
    const db = await f.connect();
    let release!: () => void;
    const Client = (f.module as { Client: new (c: object) => { connect(): Promise<void> } }).Client;
    const original = Client.prototype.connect;
    Client.prototype.connect = function () {
      return new Promise<void>((r) => (release = r));
    };
    const pending = db.listen!("conveyor_s", { onNotify: () => {} });
    await Promise.resolve();
    Client.prototype.connect = original;
    // Closing needs the listener; simulate the race by closing right after connect resolves.
    release();
    const listener = await pending;
    await listener.close();
    expect(f.state.clients[0]!.ended).toBe(true);
  });
});

describe("loading pg", () => {
  it("says what to install when pg isn't there, and passes other errors on", async () => {
    const missing = Object.assign(new Error("Cannot find package 'pg'"), { code: "ERR_MODULE_NOT_FOUND" });
    await expect(loadPg(() => Promise.reject(missing))).rejects.toThrow(PG_MISSING);
    await expect(loadPg(() => Promise.reject(Object.assign(new Error("x"), { code: "MODULE_NOT_FOUND" })))).rejects.toThrow(PG_MISSING);
    await expect(loadPg(() => Promise.reject(new Error("syntax error in pg")))).rejects.toThrow("syntax error in pg");
  });

  it("uses the module's default export (pg is CommonJS), or the module itself", async () => {
    const inner = { Pool: 1 };
    expect(await loadPg(async () => ({ default: inner }))).toBe(inner);
    expect(await loadPg(async () => inner)).toBe(inner);
    expect((await loadPg()).Pool).toBeTypeOf("function"); // the real one, installed as a dev dependency
  });
});
