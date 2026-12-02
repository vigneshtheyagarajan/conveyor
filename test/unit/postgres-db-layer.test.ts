// The Db layer's retries and closing (src/storage/postgres/db.ts), with a fake driver.
import { describe, expect, it } from "vitest";
import { MAX_ATTEMPTS, retryDelayMs, wrapDb, type Driver, type Queryable } from "../../src/storage/postgres/db.js";

const serverError = (code: string) => Object.assign(new Error(`server error ${code}`), { code, severity: "ERROR" });

/** A driver whose transactions fail with the given errors, in order, then succeed. */
function driver(failures: unknown[]) {
  const log: string[] = [];
  let open = 0;
  const d: Driver & { log: string[]; open: () => number } = {
    log,
    open: () => open,
    query: async (sql) => (log.push(`query ${sql}`), { rows: [], rowCount: 0 }),
    exec: async () => {},
    async transaction<T>(fn: (tx: Queryable) => Promise<T>) {
      open++;
      log.push("begin");
      try {
        const err = failures.shift();
        const result = await fn({ query: async () => ({ rows: [], rowCount: 0 }), exec: async () => {} });
        if (err) throw err;
        log.push("commit");
        return result;
      } catch (err) {
        log.push("rollback");
        throw err;
      } finally {
        open--; // the connection is given back before the error reaches wrapDb
      }
    },
    close: async () => void log.push("close"),
  };
  return d;
}

describe("transaction retries", () => {
  it.each([
    ["serialization_failure", "40001"],
    ["deadlock_detected", "40P01"],
  ])("runs the whole transaction again after %s, with backoff, holding no connection while it waits", async (_name, code) => {
    const d = driver([serverError(code), serverError(code)]);
    const waits: { ms: number; openConnections: number }[] = [];
    const retries: number[] = [];
    const db = wrapDb(d, {
      onRetry: (_err, attempt) => retries.push(attempt),
      sleep: async (ms) => void waits.push({ ms, openConnections: d.open() }),
    });
    let runs = 0;
    expect(await db.transaction(async () => ++runs)).toBe(3);
    expect(runs).toBe(3);
    expect(retries).toEqual([1, 2]);
    expect(d.log.filter((l) => l !== "begin")).toEqual(["rollback", "rollback", "commit"]);
    expect(waits.map((w) => w.openConnections)).toEqual([0, 0]);
    for (const [i, w] of waits.entries()) expect(w.ms).toBeLessThanOrEqual(5 * 2 ** i);
  });

  it(`gives up after ${MAX_ATTEMPTS} attempts and throws the last error`, async () => {
    const errors = Array.from({ length: MAX_ATTEMPTS + 2 }, (_, i) => serverError(i % 2 ? "40001" : "40P01"));
    const d = driver([...errors]);
    const retries: number[] = [];
    const db = wrapDb(d, { onRetry: (_e, a) => retries.push(a), sleep: async () => {} });
    let runs = 0;
    await expect(db.transaction(async () => ++runs)).rejects.toBe(errors[MAX_ATTEMPTS - 1]);
    expect(runs).toBe(MAX_ATTEMPTS);
    expect(retries).toEqual([1, 2, 3, 4]);
  });

  it("does not retry any other error (a constraint, a connection failure, the application's own)", async () => {
    for (const err of [serverError("23505"), Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }), new Error("app")]) {
      const d = driver([err]);
      let runs = 0;
      const db = wrapDb(d, { sleep: async () => {} });
      await expect(db.transaction(async () => ++runs)).rejects.toBe(err);
      expect(runs).toBe(1);
    }
  });

  it("waits a jittered, exponentially growing time: at most 5, 10, 20 and 40 ms", () => {
    expect([1, 2, 3, 4].map((a) => retryDelayMs(a, () => 1))).toEqual([5, 10, 20, 40]);
    expect(retryDelayMs(3, () => 0.5)).toBe(10);
    expect(retryDelayMs(1, () => 0)).toBe(0);
  });
});

describe("closing", () => {
  it("lets calls in progress finish, refuses new ones at once, then closes the driver, once", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const d = driver([]);
    const db = wrapDb(d);
    const running = db.transaction(async (tx) => {
      await gate;
      await tx.query("SELECT 1");
      return "finished";
    });
    const closing = db.close();
    await expect(db.query("SELECT 2")).rejects.toThrow("the database connection is closed");
    await expect(db.transaction(async () => 1)).rejects.toThrow("the database connection is closed");
    expect(d.log).not.toContain("close"); // still waiting for the transaction
    release();
    expect(await running).toBe("finished");
    await closing;
    expect(d.log.at(-1)).toBe("close");
    await db.close(); // a second close is the same close
    expect(d.log.filter((l) => l === "close")).toHaveLength(1);
  });
});
