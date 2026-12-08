// The writer behind ctx.log (src/worker/job-log-writer.ts), on its own: batching, the bounds on
// memory and on writes, what happens to lines when writes fail or the lease is lost, and that it
// never throws. The store is a fake `append`; timers are vitest's fake ones.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { LeaseLostError, NotFoundError } from "../../src/core/errors.js";
import { JOB_LOG_LINE_OVERHEAD_BYTES, JOB_LOG_MAX_DROPPED_BEFORE, JOB_LOG_MAX_FIELDS, jobLogSize, type JobLogCaps, type JobLogInput } from "../../src/core/job-logs.js";
import { checkJobLogWriterOptions, DEFAULT_JOB_LOG_WRITER, JobLogWriter, lineOf, type AppendLines, type JobLogWriterOptions } from "../../src/worker/job-log-writer.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const CAPS: JobLogCaps = { maxLineBytes: 1024, maxAttemptBytes: 1_000_000, maxJobBytes: 4_000_000, maxTenantBytes: 100_000_000 };
const OPTS: JobLogWriterOptions = { ...DEFAULT_JOB_LOG_WRITER, closeTimeoutMs: 1000 };

/** A fake store: records every write; answers as `answer` says (default: everything stored). */
function fakeStore(answer?: (lines: JobLogInput[], droppedBefore: number) => Promise<{ attempt: number; stored: number; dropped: number }>) {
  const writes: { lines: JobLogInput[]; droppedBefore: number }[] = [];
  const append: AppendLines = async (lines, droppedBefore) => {
    writes.push({ lines, droppedBefore });
    return answer ? answer(lines, droppedBefore) : { attempt: 1, stored: lines.length, dropped: 0 };
  };
  const stored = () => writes.flatMap((w) => w.lines.map((l) => l.message));
  return { writes, append, stored };
}

function deferred<T>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => ((resolve = res), (reject = rej)));
  return { promise, resolve, reject };
}

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

describe("batching", () => {
  it("writes a few lines once the delay has passed, in one write", async () => {
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    w.log("one");
    w.log.warn("two", { n: 2 });
    w.log.error("three");
    await vi.advanceTimersByTimeAsync(OPTS.flushMs - 1);
    expect(s.writes).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(s.writes).toEqual([
      {
        lines: [
          { level: "info", message: "one", at: T },
          { level: "warn", message: "two", fields: { n: 2 }, at: T },
          { level: "error", message: "three", at: T },
        ],
        droppedBefore: 0,
      },
    ]);
  });

  it("a loop of 250 lines makes two writes, not 250: a batch as soon as 100 wait, then what piled up meanwhile", async () => {
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    for (let i = 0; i < 250; i++) w.log.debug(`m${i}`);
    await vi.advanceTimersByTimeAsync(0);
    expect(s.writes.map((x) => x.lines.length)).toEqual([100, 150]);
    expect(s.stored()).toEqual(Array.from({ length: 250 }, (_, i) => `m${i}`));
  });

  it("one write at a time: lines that arrive during a write wait for it", async () => {
    const gate = deferred<{ attempt: number; stored: number; dropped: number }>();
    let calls = 0;
    const s = fakeStore((lines) => (++calls === 1 ? gate.promise : Promise.resolve({ attempt: 1, stored: lines.length, dropped: 0 })));
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    for (let i = 0; i < 100; i++) w.log(`a${i}`);
    await vi.advanceTimersByTimeAsync(0);
    for (let i = 0; i < 120; i++) w.log(`b${i}`);
    await vi.advanceTimersByTimeAsync(OPTS.flushMs * 4);
    expect(s.writes).toHaveLength(1);
    gate.resolve({ attempt: 1, stored: 100, dropped: 0 });
    await vi.advanceTimersByTimeAsync(0);
    expect(s.writes.map((x) => x.lines.length)).toEqual([100, 120]);
  });

  it("close() writes what is left in one last write; later lines are ignored", async () => {
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    w.log("before");
    await w.close();
    w.log("after");
    w.log.error("after", { x: 1 });
    await vi.advanceTimersByTimeAsync(OPTS.flushMs * 2);
    expect(s.stored()).toEqual(["before"]);
    expect(await w.close()).toBeUndefined();
    expect(s.writes).toHaveLength(1);
  });

  it("close() with nothing written and nothing lost writes nothing", async () => {
    const s = fakeStore();
    await new JobLogWriter(s.append, CAPS, () => T, OPTS).close();
    expect(s.writes).toEqual([]);
  });
});

describe("bounds", () => {
  it("holds at most maxLines lines and maxBytes bytes; the rest are dropped and counted, and told to the store with the next write", async () => {
    const gate = deferred<{ attempt: number; stored: number; dropped: number }>();
    let calls = 0;
    const s = fakeStore((lines) => (++calls === 1 ? gate.promise : Promise.resolve({ attempt: 1, stored: lines.length, dropped: 0 })));
    const w = new JobLogWriter(s.append, CAPS, () => T, { ...OPTS, maxLines: 300 });
    for (let i = 0; i < 5000; i++) w.log(`m${i}`);
    expect(w.held.lines).toBe(300);
    gate.resolve({ attempt: 1, stored: 100, dropped: 0 });
    await w.close();
    expect(s.writes.map((x) => [x.lines.length, x.droppedBefore])).toEqual([
      [100, 0],
      [200, 4700],
    ]);
    // By bytes: lines of 1000 bytes, 2 KiB held at most.
    const t = fakeStore(() => new Promise(() => {}));
    const big = new JobLogWriter(t.append, CAPS, () => T, { ...OPTS, maxBytes: 2048 });
    for (let i = 0; i < 10; i++) big.log("x".repeat(1000 - JOB_LOG_LINE_OVERHEAD_BYTES));
    expect(big.held).toEqual({ lines: 2, bytes: 2000 });
  });

  it("once the store refuses a line for lack of room, stops writing: later lines are only counted, and reported by the last write", async () => {
    const s = fakeStore(async (lines) => ({ attempt: 1, stored: Math.min(lines.length, 10), dropped: Math.max(0, lines.length - 10) }));
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    for (let round = 0; round < 100; round++) {
      for (let i = 0; i < 1000; i++) w.log(`r${round}-${i}`);
      await vi.advanceTimersByTimeAsync(OPTS.flushMs);
    }
    await w.close();
    // 100 000 lines: one write that found the room used up, then only the last one.
    expect(s.writes.map((x) => [x.lines.length, x.droppedBefore])).toEqual([
      [100, 0],
      [0, 100_000 - 100],
    ]);
  });

  it("cuts a message to the line cap (at a character boundary, marked), and drops a line whose fields alone don't fit", () => {
    const cap = 200;
    const long = lineOf("info", "é".repeat(500), { k: "v" }, T, cap)!;
    expect(long.bytes).toBeLessThanOrEqual(cap);
    expect(long.bytes).toBe(jobLogSize(long.line));
    expect(long.line.message.endsWith(" [truncated]")).toBe(true);
    expect(long.line.message).toMatch(/^é+ \[truncated\]$/);
    expect(lineOf("info", "short", { k: "v".repeat(200) }, T, cap)).toBeUndefined();
    // NUL becomes U+FFFD (3 bytes) before the size is counted, as the store will store it.
    expect(lineOf("info", "a\u0000b", undefined, T, cap)).toEqual({ line: { level: "info", message: "a\uFFFDb", at: T }, bytes: JOB_LOG_LINE_OVERHEAD_BYTES + 5 });
  });
});

describe("never throws, whatever it is given", () => {
  it("turns what isn't a string or a flat field into something storable", async () => {
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    const throwing = Object.defineProperty({}, "bad", { enumerable: true, get: () => { throw new Error("getter"); } }); // prettier-ignore
    const many = Object.fromEntries(Array.from({ length: JOB_LOG_MAX_FIELDS + 5 }, (_, i) => [`f${i}`, i]));
    const calls: [unknown, unknown][] = [
      [undefined, undefined],
      [42, { ok: true }],
      [{ toString: () => { throw new Error("no"); } }, null], // prettier-ignore
      ["fields", { nested: { a: [1, 2] }, n: Number.NaN, big: 10n, sym: Symbol("s"), fn: () => 1, skip: undefined, "bad name": 1, circular }],
      ["many", many],
      ["throwing getter", throwing],
      ["not an object", "just text"],
      ["array", [1, 2]],
    ];
    for (const [message, fields] of calls) expect(() => w.log(message as string, fields as never)).not.toThrow();
    await w.close();
    expect(s.writes).toHaveLength(1);
    const [write] = s.writes;
    expect(write!.lines).toEqual([
      { level: "info", message: "undefined", at: T },
      { level: "info", message: "42", fields: { ok: true }, at: T },
      { level: "info", message: "[unprintable]", at: T },
      { level: "info", message: "fields", fields: { nested: '{"a":[1,2]}', n: "NaN", big: "10", sym: "Symbol(s)", fn: "() => 1", circular: "[object Object]" }, at: T },
      { level: "info", message: "many", fields: Object.fromEntries(Array.from({ length: JOB_LOG_MAX_FIELDS }, (_, i) => [`f${i}`, i])), at: T },
      { level: "info", message: "not an object", at: T },
      { level: "info", message: "array", at: T },
    ]);
    // The line with the throwing getter was dropped, and counted.
    expect(write!.droppedBefore).toBe(1);
  });
});

describe("when writes fail, and when the lease is lost", () => {
  it("a failed write's lines are counted as dropped (not retried), told with the next write; the writer goes on", async () => {
    let fail = true;
    const onError = vi.fn();
    const s = fakeStore(async (lines) => {
      if (fail) throw new Error("store down");
      return { attempt: 1, stored: lines.length, dropped: 0 };
    });
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS, onError);
    for (let i = 0; i < 3; i++) w.log(`lost${i}`);
    await vi.advanceTimersByTimeAsync(OPTS.flushMs);
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ message: "store down" }), 3);
    fail = false;
    w.log("kept");
    await w.close();
    expect(s.writes.map((x) => [x.lines.map((l) => l.message), x.droppedBefore])).toEqual([
      [["lost0", "lost1", "lost2"], 0],
      [["kept"], 3],
    ]);
  });

  it("an onError that throws doesn't get out either", async () => {
    const s = fakeStore(async () => {
      throw new Error("store down");
    });
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS, () => {
      throw new Error("bad handler of errors");
    });
    w.log("x");
    await expect(w.close()).resolves.toBeUndefined();
  });

  it("a lost lease (LeaseLostError): nothing more is written, and lines after it are ignored", async () => {
    const s = fakeStore(async () => {
      throw new LeaseLostError("job-1");
    });
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    for (let i = 0; i < 150; i++) w.log(`m${i}`);
    await vi.advanceTimersByTimeAsync(OPTS.flushMs);
    expect(s.writes).toHaveLength(1);
    for (let i = 0; i < 500; i++) w.log(`after${i}`);
    await w.close();
    expect(s.writes).toHaveLength(1);
    expect(w.held).toEqual({ lines: 0, bytes: 0 });
  });

  it("a job that is gone (NotFoundError: deleted, or not this tenant's) is a lost lease too", async () => {
    const s = fakeStore(async () => {
      throw new NotFoundError("job job-1 not found");
    });
    const errors: unknown[] = [];
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS, (err) => errors.push(err));
    for (let i = 0; i < 100; i++) w.log(`m${i}`);
    await vi.advanceTimersByTimeAsync(0);
    for (let i = 0; i < 100; i++) w.log(`after${i}`);
    await w.close();
    expect(s.writes).toHaveLength(1);
    // Not a failed write: nothing is reported.
    expect(errors).toEqual([]);
  });

  it("abandon() (the worker saw the lease lost): what waits is discarded, nothing more is written", async () => {
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    w.log("waiting");
    w.abandon();
    w.log("after");
    await vi.advanceTimersByTimeAsync(OPTS.flushMs * 2);
    await w.close();
    expect(s.writes).toEqual([]);
  });

  it("close() waits for a slow store at most closeTimeoutMs, and never rejects", async () => {
    const s = fakeStore(() => new Promise(() => {}));
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    w.log("stuck");
    let closed = false;
    void w.close().then(() => (closed = true));
    await vi.advanceTimersByTimeAsync(OPTS.closeTimeoutMs - 1);
    expect(closed).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(closed).toBe(true);
  });
});

describe("batchBytes (an HTTP worker's request size)", () => {
  it("a write carries at most batchBytes of lines (at least one line), and the rest follow at once, in order", async () => {
    const s = fakeStore();
    const size = JOB_LOG_LINE_OVERHEAD_BYTES + 100;
    const w = new JobLogWriter(s.append, CAPS, () => T, { ...OPTS, batchBytes: 3 * size });
    for (let i = 0; i < 10; i++) w.log(String(i).padEnd(100, "."));
    // A line larger than a batch goes alone.
    w.log("big".padEnd(500, "."));
    await vi.advanceTimersByTimeAsync(OPTS.flushMs);
    expect(s.writes.map((x) => x.lines.length)).toEqual([3, 3, 3, 1, 1]);
    expect(s.stored().map((m) => m.slice(0, 3).replace(/\.+$/, ""))).toEqual(["0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "big"]);
  });

  it("close() writes everything left, in as many writes as it takes; a failed one ends it", async () => {
    const size = JOB_LOG_LINE_OVERHEAD_BYTES + 100;
    const s = fakeStore();
    const w = new JobLogWriter(s.append, CAPS, () => T, { ...OPTS, batchBytes: 2 * size });
    for (let i = 0; i < 5; i++) w.log(String(i).padEnd(100, "."));
    await w.close();
    expect(s.writes.map((x) => x.lines.length)).toEqual([2, 2, 1]);
    let calls = 0;
    const failing = fakeStore(async (lines) => {
      if (++calls === 2) throw new Error("store down");
      return { attempt: 1, stored: lines.length, dropped: 0 };
    });
    const f = new JobLogWriter(failing.append, CAPS, () => T, { ...OPTS, batchBytes: 2 * size });
    for (let i = 0; i < 6; i++) f.log(String(i).padEnd(100, "."));
    await f.close();
    expect(failing.writes.map((x) => x.lines.length)).toEqual([2, 2]);
  });

  it("reports at most JOB_LOG_MAX_DROPPED_BEFORE dropped lines a write (what an append takes); the rest with the next, at close too", async () => {
    const s = fakeStore(async (lines) => ({ attempt: 1, stored: 0, dropped: lines.length }));
    const w = new JobLogWriter(s.append, CAPS, () => T, OPTS);
    w.log("fills the attempt");
    await vi.advanceTimersByTimeAsync(OPTS.flushMs);
    // Full: later lines are only counted. Pretend a run counted more than an append may report.
    (w as unknown as { lost: number }).lost = JOB_LOG_MAX_DROPPED_BEFORE + 5;
    await w.close();
    expect(s.writes.map((x) => x.droppedBefore)).toEqual([0, JOB_LOG_MAX_DROPPED_BEFORE, 5]);
  });
});

describe("options", () => {
  it("are positive whole numbers, at most one store batch held, a batch no more than that", () => {
    expect(() => checkJobLogWriterOptions(DEFAULT_JOB_LOG_WRITER)).not.toThrow();
    expect(() => checkJobLogWriterOptions({ ...DEFAULT_JOB_LOG_WRITER, flushMs: 0 })).toThrow("jobLogs.flushMs must be a positive integer, got 0");
    expect(() => checkJobLogWriterOptions({ ...DEFAULT_JOB_LOG_WRITER, maxLines: 1001 })).toThrow("jobLogs.maxLines must be at most 1000, got 1001");
    expect(() => checkJobLogWriterOptions({ ...DEFAULT_JOB_LOG_WRITER, batchLines: 500, maxLines: 100 })).toThrow("jobLogs.batchLines (500) must not be more than jobLogs.maxLines (100)");
    expect(() => checkJobLogWriterOptions({ ...DEFAULT_JOB_LOG_WRITER, batchBytes: 0 })).toThrow("jobLogs.batchBytes must be a positive integer, got 0");
  });
});
