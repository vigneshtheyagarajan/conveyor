// The job log contract (docs/job-logs.md): what every backend's job logs (TenantStore's
// appendJobLogs, listJobLogs, listJobLogAttempts) must do. Run with describeJobLogContract(spec)
// from a *.test.ts file (job-logs.test.ts), on SQLite, PGlite and a PostgreSQL server.
//
// Every test works in two non-default tenants, A and B. After each one, the counters the caps are
// checked against must agree with the lines actually stored (expectCountersMatchLines): an
// attempt's lines and bytes are its lines' count and sizes, and a tenant's usage is its attempts'
// bytes.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { JOB_LOG_LINE_OVERHEAD_BYTES, JOB_LOG_MAX_BATCH, JOB_LOG_MAX_FIELDS, jobLogSize, type JobLogCaps, type JobLogInput, type JobLogLevel } from "../../src/core/job-logs.js";
import { tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Store, TenantStore } from "../../src/storage/store.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

export const A = tenantId("acme");
export const B = tenantId("bravo");

/** Caps large enough not to matter, for the tests that are not about them. */
export const ROOMY: JobLogCaps = { maxLineBytes: 8192, maxAttemptBytes: 1_000_000, maxJobBytes: 4_000_000, maxTenantBytes: 100_000_000 };

type Logs = TenantStore;

/** A line whose size (jobLogSize) is exactly `bytes`. */
export function sized(bytes: number, over: Partial<JobLogInput> = {}): JobLogInput {
  expect(bytes).toBeGreaterThanOrEqual(JOB_LOG_LINE_OVERHEAD_BYTES);
  const line = { level: "info" as const, message: "x".repeat(bytes - JOB_LOG_LINE_OVERHEAD_BYTES), at: T, ...over };
  expect(jobLogSize(line)).toBe(bytes);
  return line;
}

const info = (message: string, at = T, over: Partial<JobLogInput> = {}): JobLogInput => ({ level: "info", message, at, ...over });

/** Raw counts, as numbers whatever the driver returns. */
async function rows(store: Store, sql: string): Promise<Record<string, number | string | null>[]> {
  return (await raw(store, sql)).map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, typeof v === "bigint" || (typeof v === "string" && /^\d+$/.test(v)) ? Number(v) : (v as string | number | null)])));
}

/** A tenant's usage counter (0 if it has none yet). */
export async function tenantUsage(store: Store, tenant: TenantId): Promise<number> {
  const r = await rows(store, `SELECT bytes FROM {job_log_usage} WHERE tenant_id = '${tenant}'`);
  return r.length === 0 ? 0 : Number(r[0]!.bytes);
}

/** The counters the caps are checked against agree with the lines stored. */
export async function expectCountersMatchLines(store: Store): Promise<void> {
  const attempts = await rows(
    store,
    `SELECT a.job_id, a.attempt, a.lines, a.bytes, a.debug_lines, a.info_lines, a.warn_lines, a.error_lines, a.pruned_at,
            (SELECT count(*) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt) AS counted_lines,
            (SELECT COALESCE(sum(l.bytes), 0) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt) AS counted_bytes,
            (SELECT count(*) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt AND l.level = 'debug') AS counted_debug,
            (SELECT count(*) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt AND l.level = 'info') AS counted_info,
            (SELECT count(*) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt AND l.level = 'warn') AS counted_warn,
            (SELECT count(*) FROM {job_logs} l WHERE l.job_id = a.job_id AND l.attempt = a.attempt AND l.level = 'error') AS counted_error
       FROM {job_log_attempts} a ORDER BY a.job_id, a.attempt`,
  );
  for (const a of attempts) {
    // A pruned attempt keeps its counters (what it wrote), and none of its lines.
    if (a.pruned_at !== null) {
      expect(a.counted_lines, `${String(a.job_id)} attempt ${String(a.attempt)} (pruned)`).toBe(0);
      continue;
    }
    expect(
      { lines: a.lines, bytes: a.bytes, levels: [a.debug_lines, a.info_lines, a.warn_lines, a.error_lines] },
      `${String(a.job_id)} attempt ${String(a.attempt)}`,
    ).toEqual({ lines: a.counted_lines, bytes: a.counted_bytes, levels: [a.counted_debug, a.counted_info, a.counted_warn, a.counted_error] });
  }
  const orphans = await rows(store, "SELECT count(*) AS n FROM {job_logs} l WHERE NOT EXISTS (SELECT 1 FROM {job_log_attempts} a WHERE a.job_id = l.job_id AND a.attempt = l.attempt)");
  expect(orphans[0]!.n, "lines without their attempt").toBe(0);
  const usage = await rows(
    store,
    `SELECT u.tenant_id, u.bytes, (SELECT COALESCE(sum(a.bytes), 0) FROM {job_log_attempts} a WHERE a.tenant_id = u.tenant_id AND a.pruned_at IS NULL) AS counted FROM {job_log_usage} u ORDER BY u.tenant_id`,
  );
  for (const u of usage) expect(u.bytes, `usage of ${String(u.tenant_id)}`).toBe(u.counted);
  // The metrics' counters: lines kept exactly; the lifetime totals at least what the attempts
  // still hold (deleted jobs took theirs, the totals keep them); a capped line is a dropped one.
  const totals = await rows(
    store,
    `SELECT u.tenant_id, u.lines, u.dropped_total, u.pruned_total, u.capped_jobs,
            (SELECT COALESCE(sum(a.lines), 0) FROM {job_log_attempts} a WHERE a.tenant_id = u.tenant_id AND a.pruned_at IS NULL) AS kept,
            (SELECT COALESCE(sum(a.dropped), 0) FROM {job_log_attempts} a WHERE a.tenant_id = u.tenant_id) AS dropped,
            (SELECT COALESCE(sum(a.lines), 0) FROM {job_log_attempts} a WHERE a.tenant_id = u.tenant_id AND a.pruned_at IS NOT NULL) AS pruned,
            (SELECT count(DISTINCT a.job_id) FROM {job_log_attempts} a WHERE a.tenant_id = u.tenant_id AND a.capped > 0) AS capped
       FROM {job_log_usage} u ORDER BY u.tenant_id`,
  );
  for (const u of totals) {
    expect(u.lines, `lines kept of ${String(u.tenant_id)}`).toBe(u.kept);
    expect(Number(u.dropped_total), `dropped of ${String(u.tenant_id)}`).toBeGreaterThanOrEqual(Number(u.dropped));
    expect(Number(u.pruned_total), `pruned of ${String(u.tenant_id)}`).toBeGreaterThanOrEqual(Number(u.pruned));
    expect(Number(u.capped_jobs), `capped jobs of ${String(u.tenant_id)}`).toBeGreaterThanOrEqual(Number(u.capped));
  }
  const overCapped = await rows(store, "SELECT count(*) AS n FROM {job_log_attempts} WHERE capped > dropped");
  expect(overCapped[0]!.n, "attempts with more capped than dropped lines").toBe(0);
  // The next seq comes from the attempts' counters: no line may be past them.
  const past = await rows(store, "SELECT count(*) AS n FROM {job_logs} l WHERE l.seq > (SELECT sum(a.lines) FROM {job_log_attempts} a WHERE a.job_id = l.job_id)");
  expect(past[0]!.n, "lines past their job's count").toBe(0);
}

export function describeJobLogContract(spec: StoreSpec): void {
  describe(`Job log contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let a: Logs;
    let b: Logs;
    let n = 0;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      await store.migrate();
      for (const id of [A, B]) await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
      a = store.forTenant(A);
      b = store.forTenant(B);
    });
    afterEach(async () => {
      await expectCountersMatchLines(store);
      await h.cleanup();
    });

    /** A job of `view`'s tenant, claimed: its id and its lease token. Each in its own queue. */
    async function running(view: Logs = a): Promise<{ id: string; token: string }> {
      const queue = `q${++n}`;
      const job = makeJob({ tenantId: view.tenantId, queue });
      await view.insertJob(job);
      return { id: job.id, token: await claim(view, queue) };
    }

    /** Claim the (only) job of `queue` with a new lease token. */
    async function claim(view: Logs, queue: string, now = T): Promise<string> {
      const token = `lease-${++n}`;
      const res = await view.claimNext({ queues: [queue], workerId: "w", leaseToken: token, leaseExpiresAt: now + 60_000, now });
      expect(res).toBeDefined();
      return token;
    }

    /** Fail the attempt with attempts left, make it due and claim it again: the next attempt's token. */
    async function failAndReclaim(view: Logs, id: string, token: string): Promise<string> {
      expect(await view.scheduleRetry(id, token, "boom", T, T)).toBeDefined();
      await store.promoteDelayed(T + 1, 100);
      return claim(view, (await view.getJob(id))!.queue);
    }

    const lines = async (view: Logs, id: string, q = {}) => (await view.listJobLogs(id, { limit: 500, ...q }))!.items;
    const messages = async (view: Logs, id: string, q = {}) => (await lines(view, id, q)).map((l) => l.message);

    describe("storing and reading", () => {
      it("stores each line with its level, message, fields, time and size, and reads them back in order", async () => {
        const { id, token } = await running();
        const input: JobLogInput[] = [
          { level: "info", message: "starting", at: T + 1 },
          { level: "warn", message: "slow: 5 s", fields: { host: "db-1", ms: 5012.5, retry: true, note: null }, at: T + 2 },
          { level: "error", message: "failed: naïve ✓ \u0000end", fields: {}, at: T + 3 },
        ];
        expect(await a.appendJobLogs(id, token, input, ROOMY)).toEqual({ attempt: 1, stored: 3, dropped: 0 });
        const stored = await lines(a, id);
        expect(stored).toEqual([
          { jobId: id, seq: 1, attempt: 1, level: "info", message: "starting", fields: null, at: T + 1, bytes: jobLogSize(input[0]!) },
          { jobId: id, seq: 2, attempt: 1, level: "warn", message: "slow: 5 s", fields: { host: "db-1", ms: 5012.5, retry: true, note: null }, at: T + 2, bytes: jobLogSize(input[1]!) },
          // NUL can't be stored on every backend: it becomes U+FFFD, as in error texts. No fields: null.
          { jobId: id, seq: 3, attempt: 1, level: "error", message: "failed: naïve ✓ \uFFFDend", fields: null, at: T + 3, bytes: jobLogSize({ message: "failed: naïve ✓ \uFFFDend" }) },
        ]);
        expect(await a.listJobLogs(id)).toEqual({ items: stored, nextCursor: null });
        expect(await a.listJobLogAttempts(id)).toEqual([
          { jobId: id, attempt: 1, jobAttempt: 1, startedAt: T, lines: 3, bytes: stored.reduce((sum, l) => sum + l.bytes, 0), dropped: 0, levels: { debug: 0, info: 1, warn: 1, error: 1 }, prunedAt: null },
        ]);
      });

      it("orders a job's lines by seq across appends and attempts; each job has its own", async () => {
        const { id, token } = await running();
        const other = await running();
        await a.appendJobLogs(id, token, [info("one"), info("two")], ROOMY);
        await a.appendJobLogs(other.id, other.token, [info("other")], ROOMY);
        await a.appendJobLogs(id, token, [info("three")], ROOMY);
        const next = await failAndReclaim(a, id, token);
        // Times don't order lines: the order they were stored in does.
        await a.appendJobLogs(id, next, [info("four", T - 5_000), info("five", T - 10_000)], ROOMY);
        expect((await lines(a, id)).map((l) => [l.seq, l.attempt, l.message])).toEqual([
          [1, 1, "one"],
          [2, 1, "two"],
          [3, 1, "three"],
          [4, 2, "four"],
          [5, 2, "five"],
        ]);
        expect((await lines(a, other.id)).map((l) => [l.seq, l.message])).toEqual([[1, "other"]]);
      });

      it("a job without lines has an empty log; a job that doesn't exist has none", async () => {
        const { id } = await running();
        expect(await a.listJobLogs(id)).toEqual({ items: [], nextCursor: null });
        expect(await a.listJobLogAttempts(id)).toEqual([]);
        expect(await a.listJobLogs("no-such-job")).toBeUndefined();
        expect(await a.listJobLogAttempts("no-such-job")).toBeUndefined();
      });
    });

    describe("paging and filters", () => {
      it("pages through the lines with after and limit, by seq", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, Array.from({ length: 7 }, (_, i) => info(`m${i + 1}`)), ROOMY);
        const page1 = (await a.listJobLogs(id, { limit: 3 }))!;
        expect([page1.items.map((l) => l.seq), page1.nextCursor]).toEqual([[1, 2, 3], 3]);
        const page2 = (await a.listJobLogs(id, { limit: 3, after: page1.nextCursor! }))!;
        expect([page2.items.map((l) => l.seq), page2.nextCursor]).toEqual([[4, 5, 6], 6]);
        const page3 = (await a.listJobLogs(id, { limit: 3, after: page2.nextCursor! }))!;
        expect([page3.items.map((l) => l.seq), page3.nextCursor]).toEqual([[7], null]);
        // A full last page has no next one.
        expect((await a.listJobLogs(id, { limit: 7 }))!.nextCursor).toBeNull();
        expect((await a.listJobLogs(id, { after: 7 }))!).toEqual({ items: [], nextCursor: null });
      });

      it("pages 100 lines by default, and at most 500", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, Array.from({ length: 1000 }, (_, i) => info(`m${i + 1}`)), ROOMY);
        const first = (await a.listJobLogs(id))!;
        expect([first.items.length, first.nextCursor]).toEqual([100, 100]);
        const big = (await a.listJobLogs(id, { limit: 10_000 }))!;
        expect([big.items.length, big.nextCursor]).toEqual([500, 500]);
      });

      it("filters by attempt and from a level up, and pages within the filter", async () => {
        const { id, token } = await running();
        const level = (l: JobLogLevel, message: string) => info(message, T, { level: l });
        await a.appendJobLogs(id, token, [level("debug", "1d"), level("info", "1i"), level("warn", "1w"), level("error", "1e")], ROOMY);
        const next = await failAndReclaim(a, id, token);
        await a.appendJobLogs(id, next, [level("error", "2e"), level("debug", "2d"), level("warn", "2w"), level("info", "2i")], ROOMY);

        expect(await messages(a, id, { attempt: 1 })).toEqual(["1d", "1i", "1w", "1e"]);
        expect(await messages(a, id, { attempt: 2 })).toEqual(["2e", "2d", "2w", "2i"]);
        expect(await messages(a, id, { attempt: 3 })).toEqual([]);
        expect(await messages(a, id, { minLevel: "debug" })).toEqual(["1d", "1i", "1w", "1e", "2e", "2d", "2w", "2i"]);
        expect(await messages(a, id, { minLevel: "info" })).toEqual(["1i", "1w", "1e", "2e", "2w", "2i"]);
        expect(await messages(a, id, { minLevel: "warn" })).toEqual(["1w", "1e", "2e", "2w"]);
        expect(await messages(a, id, { minLevel: "error" })).toEqual(["1e", "2e"]);
        expect(await messages(a, id, { attempt: 2, minLevel: "warn" })).toEqual(["2e", "2w"]);

        // Paging within a filter: the cursor is a seq, so it skips what the filter leaves out.
        const seen: string[] = [];
        let after = 0;
        for (let pages = 0; pages < 10; pages++) {
          const page = (await a.listJobLogs(id, { minLevel: "warn", limit: 1, after }))!;
          seen.push(...page.items.map((l) => l.message));
          if (page.nextCursor === null) break;
          after = page.nextCursor;
        }
        expect(seen).toEqual(["1w", "1e", "2e", "2w"]);
      });

      it("a page stops at maxBytes, before the line that would pass it, with a cursor to go on; always at least one line; 1 MiB by default", async () => {
        const { id, token } = await running();
        // 100, 100, 100, 500, 100, 100 bytes as counted, in seq order; a filter skips the odd ones.
        const sizes = [100, 100, 100, 500, 100, 100];
        await a.appendJobLogs(
          id,
          token,
          sizes.map((b, i) => sized(b, { message: `${i + 1}`.padEnd(b - 64, "."), level: i % 2 === 0 ? "warn" : "debug" })),
          ROOMY,
        );
        const page = async (q: { after?: number; minLevel?: JobLogLevel; maxBytes: number; limit?: number }) => {
          const p = (await a.listJobLogs(id, { limit: 500, ...q }))!;
          return [p.items.map((l) => l.seq), p.nextCursor];
        };
        expect(await page({ maxBytes: 250 })).toEqual([[1, 2], 2]);
        expect(await page({ maxBytes: 300 })).toEqual([[1, 2, 3], 3]);
        // A line larger than the budget comes alone.
        expect(await page({ after: 3, maxBytes: 300 })).toEqual([[4], 4]);
        expect(await page({ after: 4, maxBytes: 300 })).toEqual([[5, 6], null]);
        // The budget counts only what the filter keeps, and the line limit still applies.
        expect(await page({ minLevel: "warn", maxBytes: 200 })).toEqual([[1, 3], 3]);
        expect(await page({ maxBytes: 10_000, limit: 2 })).toEqual([[1, 2], 2]);
        expect(await page({ maxBytes: 10_000 })).toEqual([[1, 2, 3, 4, 5, 6], null]);
        // Without one, 1 MiB: 20 lines of 64 KiB are two pages (16, then 4).
        const big = await running();
        await a.appendJobLogs(big.id, big.token, Array.from({ length: 20 }, () => sized(64 * 1024)), { ...ROOMY, maxLineBytes: 1024 * 1024, maxAttemptBytes: 4_000_000 });
        const first = (await a.listJobLogs(big.id, { limit: 500 }))!;
        expect([first.items.length, first.nextCursor]).toEqual([16, 16]);
      });

      it("refuses a malformed query", async () => {
        const { id } = await running();
        for (const q of [{ after: -1 }, { after: 1.5 }, { limit: 0 }, { attempt: 0 }, { minLevel: "loud" as JobLogLevel }, { maxBytes: 0 }, { maxBytes: 1.5 }]) {
          await expect(a.listJobLogs(id, q), JSON.stringify(q)).rejects.toThrow(ValidationError);
        }
      });
    });

    describe("caps", () => {
      it("line cap: a line over it is dropped and counted, one exactly at it is stored, and the next line is checked on its own", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxLineBytes: 200 };
        // Fields count too: 70 bytes of message and 66 of fields, plus the overhead, is 200.
        const withFields = { level: "info" as const, message: "y".repeat(70), fields: { k: "z".repeat(58) }, at: T };
        expect(jobLogSize(withFields)).toBe(200);
        const res = await a.appendJobLogs(id, token, [sized(200), sized(201), withFields, { ...withFields, fields: { k: "z".repeat(59) } }, sized(64)], caps);
        expect(res).toEqual({ attempt: 1, stored: 3, dropped: 2 });
        // Dropped lines take no seq: the stored ones are numbered without gaps.
        expect((await lines(a, id)).map((l) => [l.seq, l.bytes])).toEqual([
          [1, 200],
          [2, 200],
          [3, 64],
        ]);
        expect(await a.listJobLogAttempts(id)).toMatchObject([{ attempt: 1, lines: 3, bytes: 464, dropped: 2 }]);
      });

      it("line cap: counts UTF-8 bytes, not characters", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxLineBytes: JOB_LOG_LINE_OVERHEAD_BYTES + 8 };
        // "é" is 2 bytes, "✓" 3, "😀" 4.
        const res = await a.appendJobLogs(id, token, [info("éééé"), info("ééééé"), info("✓✓"), info("✓✓✓"), info("😀😀"), info("😀😀x")], caps);
        expect(res).toEqual({ attempt: 1, stored: 3, dropped: 3 });
        expect(await messages(a, id)).toEqual(["éééé", "✓✓", "😀😀"]);
      });

      it("attempt cap: lines past it are dropped, a later line that fits is stored, and the next attempt starts empty", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxAttemptBytes: 300 };
        // 100 + 100, then 150 would make 350: dropped; 100 makes exactly 300: stored; then nothing fits.
        expect(await a.appendJobLogs(id, token, [sized(100, { message: "a".repeat(36) }), sized(100), sized(150), sized(100)], caps)).toEqual({ attempt: 1, stored: 3, dropped: 1 });
        expect(await a.appendJobLogs(id, token, [sized(64)], caps)).toEqual({ attempt: 1, stored: 0, dropped: 1 });
        const next = await failAndReclaim(a, id, token);
        expect(await a.appendJobLogs(id, next, [sized(300)], caps)).toEqual({ attempt: 2, stored: 1, dropped: 0 });
        expect(await a.listJobLogAttempts(id)).toMatchObject([
          { attempt: 1, lines: 3, bytes: 300, dropped: 2 },
          { attempt: 2, lines: 1, bytes: 300, dropped: 0 },
        ]);
      });

      it("job cap: counts every attempt of the job; another job of the tenant is not affected", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxAttemptBytes: 300, maxJobBytes: 500 };
        expect(await a.appendJobLogs(id, token, [sized(300)], caps)).toMatchObject({ stored: 1, dropped: 0 });
        const next = await failAndReclaim(a, id, token);
        // 300 + 200 = 500: stored; 100 more would pass the job's 500 (the attempt has room).
        expect(await a.appendJobLogs(id, next, [sized(200), sized(100)], caps)).toEqual({ attempt: 2, stored: 1, dropped: 1 });
        const other = await running();
        expect(await a.appendJobLogs(other.id, other.token, [sized(300)], caps)).toMatchObject({ stored: 1, dropped: 0 });
        expect((await a.listJobLogAttempts(id))!.map((x) => [x.attempt, x.bytes, x.dropped])).toEqual([
          [1, 300, 0],
          [2, 200, 1],
        ]);
      });

      it("tenant cap: counts every job of the tenant; another tenant is not affected", async () => {
        const caps = { ...ROOMY, maxTenantBytes: 500 };
        const one = await running();
        const two = await running();
        expect(await a.appendJobLogs(one.id, one.token, [sized(300)], caps)).toMatchObject({ stored: 1, dropped: 0 });
        expect(await a.appendJobLogs(two.id, two.token, [sized(200), sized(64)], caps)).toMatchObject({ stored: 1, dropped: 1 });
        expect(await tenantUsage(store, A)).toBe(500);
        const theirs = await running(b);
        expect(await b.appendJobLogs(theirs.id, theirs.token, [sized(300), sized(200)], caps)).toMatchObject({ stored: 2, dropped: 0 });
        expect(await tenantUsage(store, B)).toBe(500);
        // A new job of A has no room either: the tenant is full.
        const three = await running();
        expect(await a.appendJobLogs(three.id, three.token, [sized(64)], caps)).toMatchObject({ stored: 0, dropped: 1 });
      });

      it("checks each cap against what is stored now, not what the caller was told: caps can differ per call", async () => {
        const { id, token } = await running();
        expect(await a.appendJobLogs(id, token, [sized(300)], ROOMY)).toMatchObject({ stored: 1 });
        // Lowered caps apply to what is already there: the attempt holds 300.
        expect(await a.appendJobLogs(id, token, [sized(64)], { ...ROOMY, maxAttemptBytes: 300 })).toMatchObject({ stored: 0, dropped: 1 });
        expect(await a.appendJobLogs(id, token, [sized(64)], { ...ROOMY, maxJobBytes: 363 })).toMatchObject({ stored: 0, dropped: 1 });
        expect(await a.appendJobLogs(id, token, [sized(64)], { ...ROOMY, maxTenantBytes: 364 })).toMatchObject({ stored: 1, dropped: 0 });
      });

      it("counts dropped lines on their attempt, across appends, for a reader to see", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxLineBytes: 100 };
        expect(await a.appendJobLogs(id, token, [sized(101), sized(64), sized(500)], caps)).toEqual({ attempt: 1, stored: 1, dropped: 2 });
        expect(await a.appendJobLogs(id, token, [sized(101)], caps)).toEqual({ attempt: 1, stored: 0, dropped: 1 });
        const next = await failAndReclaim(a, id, token);
        expect(await a.appendJobLogs(id, next, [sized(64)], caps)).toEqual({ attempt: 2, stored: 1, dropped: 0 });
        expect((await a.listJobLogAttempts(id))!.map((x) => [x.attempt, x.lines, x.dropped])).toEqual([
          [1, 1, 3],
          [2, 1, 0],
        ]);
      });
    });

    describe("lines the caller dropped itself", () => {
      it("are added to the attempt's dropped count (not to the result's), also by an append without lines; only with the lease", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxLineBytes: 100 };
        expect(await a.appendJobLogs(id, token, [sized(64), sized(101)], caps, 5)).toEqual({ attempt: 1, stored: 1, dropped: 1 });
        expect(await a.appendJobLogs(id, token, [], caps, 3)).toEqual({ attempt: 1, stored: 0, dropped: 0 });
        expect(await a.appendJobLogs(id, token, [], caps)).toEqual({ attempt: 1, stored: 0, dropped: 0 });
        expect(await a.listJobLogAttempts(id)).toMatchObject([{ attempt: 1, lines: 1, dropped: 9 }]);
        expect(await a.appendJobLogs(id, "not-the-lease", [], caps, 7)).toBeUndefined();
        expect(await b.appendJobLogs(id, token, [], caps, 7)).toBeUndefined();
        expect(await a.listJobLogAttempts(id)).toMatchObject([{ attempt: 1, lines: 1, dropped: 9 }]);
        for (const bad of [-1, 1.5, Number.NaN]) await expect(a.appendJobLogs(id, token, [], caps, bad)).rejects.toThrow(ValidationError);
      });
    });

    describe("attempts", () => {
      it("keeps a retried job's lines apart: each attempt its own, also after a retry restarted the job's count", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, [info("first run")], ROOMY);
        const second = await failAndReclaim(a, id, token);
        await a.appendJobLogs(id, second, [info("second run")], ROOMY);
        // Out of attempts: dead. A manual retry brings it back with attempts = 0.
        expect(await a.markDead(id, second, "boom", T)).toBeDefined();
        expect(await a.retryJob(id, T)).toBeDefined();
        const third = await claim(a, (await a.getJob(id))!.queue);
        expect((await a.getJob(id))!.attempts).toBe(1);
        expect(await a.appendJobLogs(id, third, [info("after the retry")], ROOMY)).toMatchObject({ attempt: 3 });

        expect(await messages(a, id, { attempt: 1 })).toEqual(["first run"]);
        expect(await messages(a, id, { attempt: 2 })).toEqual(["second run"]);
        expect(await messages(a, id, { attempt: 3 })).toEqual(["after the retry"]);
        expect((await a.listJobLogAttempts(id))!.map((x) => [x.attempt, x.jobAttempt, x.lines])).toEqual([
          [1, 1, 1],
          [2, 2, 1],
          [3, 1, 1],
        ]);
      });

      it("numbers an attempt as the job does while its count only goes up, even when an earlier attempt wrote nothing", async () => {
        const { id, token } = await running();
        const second = await failAndReclaim(a, id, token); // attempt 1 writes nothing
        expect(await a.appendJobLogs(id, second, [info("second")], ROOMY)).toMatchObject({ attempt: 2 });
        expect(await a.listJobLogAttempts(id)).toMatchObject([{ attempt: 2, jobAttempt: 2 }]);
      });

      it("one attempt for every append of one lease", async () => {
        const { id, token } = await running();
        for (let i = 0; i < 3; i++) expect(await a.appendJobLogs(id, token, [info(`m${i}`)], ROOMY)).toMatchObject({ attempt: 1, stored: 1 });
        expect(await a.listJobLogAttempts(id)).toMatchObject([{ attempt: 1, lines: 3 }]);
      });

      it("writes only with the lease the job holds: not with another token, an old lease, or once the attempt ended", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, [info("mine")], ROOMY);
        expect(await a.appendJobLogs(id, "not-the-lease", [info("forged")], ROOMY)).toBeUndefined();
        const next = await failAndReclaim(a, id, token);
        // The first attempt's lease is over: its worker can't write, not even into the new attempt.
        expect(await a.appendJobLogs(id, token, [info("late")], ROOMY)).toBeUndefined();
        await a.appendJobLogs(id, next, [info("second")], ROOMY);
        expect(await a.completeJob(id, next, null, T)).toBeDefined();
        expect(await a.appendJobLogs(id, next, [info("after completion")], ROOMY)).toBeUndefined();
        expect(await a.appendJobLogs("no-such-job", next, [info("nowhere")], ROOMY)).toBeUndefined();
        expect(await messages(a, id)).toEqual(["mine", "second"]);
        expect((await a.listJobLogAttempts(id))!.map((x) => [x.attempt, x.lines, x.dropped])).toEqual([
          [1, 1, 0],
          [2, 1, 0],
        ]);
      });
    });

    describe("summary", () => {
      it("counts lines per level per attempt, with the dropped count, the bytes and the first and last line's times", async () => {
        const { id, token } = await running();
        const caps = { ...ROOMY, maxLineBytes: 200 };
        await a.appendJobLogs(id, token, [info("a", T + 5), { ...info("b", T + 1), level: "warn" }, { ...info("c", T + 9), level: "error" }, sized(201)], caps);
        const next = await failAndReclaim(a, id, token);
        await a.appendJobLogs(id, next, [{ ...info("d", T + 3), level: "debug" }, info("e", T + 7)], caps, 2);
        const other = await running();
        await a.appendJobLogs(other.id, other.token, [sized(150)], caps);
        const summary = (await a.jobLogSummary(id))!;
        expect(summary.attempts.map((x) => [x.attempt, x.lines, x.dropped, x.levels])).toEqual([
          [1, 3, 1, { debug: 0, info: 1, warn: 1, error: 1 }],
          [2, 2, 2, { debug: 1, info: 1, warn: 0, error: 0 }],
        ]);
        // First and last by seq, not the earliest and latest time.
        expect([summary.firstAt, summary.lastAt]).toEqual([T + 5, T + 7]);
        const jobBytes = summary.attempts.reduce((n, x) => n + x.bytes, 0);
        expect(jobBytes).toBe(5 * JOB_LOG_LINE_OVERHEAD_BYTES + 5);
        expect(summary.tenantBytes).toBe(jobBytes + 150);
        expect(summary.jobId).toBe(id);
      });

      it("a job without lines: no attempts, no times; no such job (or another tenant's): undefined", async () => {
        const { id } = await running();
        expect(await a.jobLogSummary(id)).toEqual({ jobId: id, attempts: [], firstAt: null, lastAt: null, tenantBytes: 0 });
        expect(await a.jobLogSummary("no-such-job")).toBeUndefined();
        expect(await b.jobLogSummary(id)).toBeUndefined();
      });
    });

    describe("retention (pruning lines, not jobs)", () => {
      const ALL = { jobs: 1000, lines: 100_000 };
      /** A job that logged `lines` lines (of 100 bytes) and then ended as `end` at `at`. */
      async function finished(lines: number, end: "completed" | "dead" | "cancelled", at: number, view: Logs = a) {
        const { id, token } = await running(view);
        if (lines > 0) await view.appendJobLogs(id, token, Array.from({ length: lines }, (_, i) => sized(100, { message: `m${i}`.padEnd(36, ".") })), ROOMY);
        if (end === "completed") expect(await view.completeJob(id, token, null, at)).toBeDefined();
        else if (end === "dead") expect(await view.markDead(id, token, "boom", at)).toBeDefined();
        else expect(await view.cancelJob(id, at)).toBeDefined();
        return id;
      }

      it("removes the lines of jobs that finished before the cutoff; keeps the jobs, every counter and dropped count; gives the tenant its bytes back", async () => {
        const { id: withDropped, token } = await running();
        await a.appendJobLogs(withDropped, token, [sized(100), sized(100)], { ...ROOMY, maxLineBytes: 150 }, 2);
        await a.appendJobLogs(withDropped, token, [sized(200)], { ...ROOMY, maxLineBytes: 150 });
        expect(await a.completeJob(withDropped, token, null, T + 10)).toBeDefined();
        const dead = await finished(2, "dead", T + 20);
        const cancelled = await finished(1, "cancelled", T + 30);
        const recent = await finished(1, "completed", T + 100);
        const { id: live, token: liveToken } = await running();
        await a.appendJobLogs(live, liveToken, [sized(100)], ROOMY);
        const theirs = await finished(2, "completed", T + 10, b);
        const before = { usage: await tenantUsage(store, A), attempts: await a.listJobLogAttempts(withDropped) };

        expect(await a.pruneJobLogs(T + 50, T + 60, ALL)).toEqual({ jobs: 3, attempts: 3, lines: 5, bytes: 500, more: false });
        // The jobs stay; their lines go; their attempts say what they wrote, and when they were pruned.
        for (const id of [withDropped, dead, cancelled]) {
          expect(await a.getJob(id), id).toBeDefined();
          expect(await a.listJobLogs(id), id).toEqual({ items: [], nextCursor: null });
        }
        expect(await a.listJobLogAttempts(withDropped)).toEqual(before.attempts!.map((x) => ({ ...x, prunedAt: T + 60 })));
        expect((await a.listJobLogAttempts(withDropped))![0]).toMatchObject({ lines: 2, bytes: 200, dropped: 3 });
        expect(await tenantUsage(store, A)).toBe(before.usage - 500);
        // Not finished long enough, not finished, or another tenant's: left alone.
        for (const id of [recent, live]) expect((await a.listJobLogs(id))!.items, id).toHaveLength(1);
        expect((await b.listJobLogs(theirs))!.items).toHaveLength(2);
        // Nothing left to do.
        expect(await a.pruneJobLogs(T + 50, T + 61, ALL)).toEqual({ jobs: 0, attempts: 0, lines: 0, bytes: 0, more: false });
        expect((await a.listJobLogAttempts(dead))![0]!.prunedAt).toBe(T + 60);
      });

      it("in bounded batches: at most `jobs` finished jobs looked at, lines up to `lines` (at least one job's), `more` until done", async () => {
        const ids: string[] = [];
        for (let i = 0; i < 6; i++) {
          ids.push(await finished(3, "completed", T + 10 + i));
          await finished(0, "completed", T + 10 + i); // no log: only looked at
        }
        const batches = [];
        for (let i = 0; i < 20; i++) {
          const res = await a.pruneJobLogs(T + 1000, T + 2000, { jobs: 100, lines: 7 });
          batches.push([res.jobs, res.lines, res.more]);
          if (!res.more) break;
        }
        // Two jobs' 6 lines fit 7; a third would make 9.
        expect(batches).toEqual([
          [2, 6, true],
          [2, 6, true],
          [2, 6, false],
        ]);
        // At most `jobs` looked at per batch (with or without logs).
        const more: string[] = [];
        for (let i = 0; i < 4; i++) more.push(await finished(1, "completed", T + 100 + i));
        expect(await a.pruneJobLogs(T + 1000, T + 2001, { jobs: 2, lines: 1000 })).toMatchObject({ jobs: 2, more: true });
        expect(await a.pruneJobLogs(T + 1000, T + 2001, { jobs: 2, lines: 1000 })).toMatchObject({ jobs: 2, more: true });
        expect(await a.pruneJobLogs(T + 1000, T + 2001, { jobs: 2, lines: 1000 })).toMatchObject({ jobs: 0, more: false });
        // A job with more lines than a batch may take is taken on its own.
        const big = await finished(5, "completed", T + 200);
        expect(await a.pruneJobLogs(T + 1000, T + 2002, { jobs: 10, lines: 1 })).toMatchObject({ jobs: 1, lines: 5 });
        for (const id of [...ids, ...more, big]) expect((await a.listJobLogAttempts(id))!.every((x) => x.prunedAt !== null), id).toBe(true);
        for (const bad of [{ jobs: 0, lines: 1 }, { jobs: 1, lines: 1.5 }]) await expect(a.pruneJobLogs(T, T, bad)).rejects.toThrow(ValidationError);
      });

      it("a retried job: left alone while unfinished; its new attempt and lines are numbered after the pruned ones, and pruned in turn once it has finished again", async () => {
        const caps = { ...ROOMY, maxJobBytes: 200 };
        const { id, token, queue } = await (async () => {
          const r = await running();
          return { ...r, queue: (await a.getJob(r.id))!.queue };
        })();
        await a.appendJobLogs(id, token, [sized(100), sized(100)], caps);
        expect(await a.markDead(id, token, "boom", T + 10)).toBeDefined();
        expect(await a.pruneJobLogs(T + 50, T + 60, ALL)).toMatchObject({ jobs: 1, lines: 2 });
        // Retried: unfinished, so not pruned, whatever the cutoff.
        expect(await a.retryJob(id, T + 70)).toBeDefined();
        const next = await claim(a, queue, T + 70);
        expect(await a.pruneJobLogs(T + 10_000, T + 10_001, ALL)).toMatchObject({ jobs: 0 });
        // The job cap counts the kept lines only: the pruned 200 bytes are free again.
        expect(await a.appendJobLogs(id, next, [sized(100), sized(100), sized(100)], caps)).toEqual({ attempt: 2, stored: 2, dropped: 1 });
        expect((await a.listJobLogs(id))!.items.map((l) => [l.seq, l.attempt])).toEqual([
          [3, 2],
          [4, 2],
        ]);
        expect(await a.completeJob(id, next, null, T + 200)).toBeDefined();
        // Finished again, later: past the cutoff only once its new finish time is.
        expect(await a.pruneJobLogs(T + 150, T + 300, ALL)).toMatchObject({ jobs: 0 });
        expect(await a.pruneJobLogs(T + 250, T + 300, ALL)).toMatchObject({ jobs: 1, attempts: 1, lines: 2 });
        expect((await a.listJobLogAttempts(id))!.map((x) => [x.attempt, x.lines, x.prunedAt])).toEqual([
          [1, 2, T + 60],
          [2, 2, T + 300],
        ]);
      });

      it("deleting a pruned job gives the tenant nothing back a second time", async () => {
        const pruned = await finished(2, "completed", T + 10);
        const kept = await finished(1, "completed", T + 500);
        await a.pruneJobLogs(T + 100, T + 100, ALL);
        const usage = await tenantUsage(store, A);
        expect(usage).toBe(100);
        expect(await store.deleteFinishedBefore(T + 1000, 100)).toBe(2);
        expect(await tenantUsage(store, A)).toBe(0);
        expect(await a.getJob(pruned)).toBeUndefined();
        expect(await a.getJob(kept)).toBeUndefined();
      });

      it("a tenant with no log has nothing to prune", async () => {
        expect(await a.pruneJobLogs(T + 10 ** 9, T, ALL)).toEqual({ jobs: 0, attempts: 0, lines: 0, bytes: 0, more: false });
      });
    });

    describe("per-tenant caps", () => {
      it("are read by the statement that stores a line: a tenant's own cap, where set, instead of the one given", async () => {
        const mine = await running();
        const theirs = await running(b);
        expect(await store.setTenantJobLogCaps(A, { attemptBytes: 300 }, T)).toBeDefined();
        // A is held to its 300, B to the 1 000 000 given.
        expect(await a.appendJobLogs(mine.id, mine.token, [sized(200), sized(200), sized(100)], ROOMY)).toMatchObject({ stored: 2, dropped: 1 });
        expect(await b.appendJobLogs(theirs.id, theirs.token, [sized(200), sized(200), sized(100)], ROOMY)).toMatchObject({ stored: 3, dropped: 0 });
        // Larger than the one given: the tenant's own wins too.
        await store.setTenantJobLogCaps(A, { lineBytes: 4000, attemptBytes: 5000, tenantBytes: 1_000_000 }, T);
        const other = await running();
        expect(await a.appendJobLogs(other.id, other.token, [sized(3000)], { ...ROOMY, maxLineBytes: 256 })).toMatchObject({ stored: 1 });
        // Back to the server's (null): the one given applies again.
        await store.setTenantJobLogCaps(A, { lineBytes: null }, T);
        expect(await a.appendJobLogs(other.id, other.token, [sized(3000)], { ...ROOMY, maxLineBytes: 256 })).toMatchObject({ stored: 0, dropped: 1 });
        // A tenant cap of its own.
        await store.setTenantJobLogCaps(A, { attemptBytes: null, tenantBytes: (await tenantUsage(store, A)) + 100 }, T);
        expect(await a.appendJobLogs(other.id, other.token, [sized(100), sized(64)], ROOMY)).toMatchObject({ stored: 1, dropped: 1 });
      });

      it("setting them: checked as a whole with those kept; tenant.log_caps recorded, and the audit entry written, only when they change", async () => {
        const audit = { actor: { kind: "cli" as const, tokenId: null, requestId: null }, action: "tenant.log_caps" as const, targetId: A, at: T };
        const res = (await store.setTenantJobLogCaps(A, { attemptBytes: 5000, jobBytes: 10_000 }, T + 1, audit))!;
        expect(res.tenant.jobLogCaps).toEqual({ lineBytes: null, attemptBytes: 5000, jobBytes: 10_000, tenantBytes: null });
        expect(res.events.map((e) => [e.type, e.tenantId, (e as { caps: unknown }).caps, (e as { before: unknown }).before])).toEqual([
          ["tenant.log_caps", A, { lineBytes: null, attemptBytes: 5000, jobBytes: 10_000, tenantBytes: null }, { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: null }],
        ]);
        expect((await store.getTenant(A))!.jobLogCaps).toEqual(res.tenant.jobLogCaps);
        // The same again: nothing recorded.
        expect((await store.setTenantJobLogCaps(A, { attemptBytes: 5000 }, T + 2, audit))!.events).toEqual([]);
        expect((await store.listAudit({ tenantId: A, action: "tenant.log_caps" })).items).toHaveLength(1);
        await store.sequenceEvents(1000); // (PostgreSQL: events get their positions after commit)
        expect((await a.listEvents()).filter((e) => e.type === "tenant.log_caps").map((e) => e.data)).toEqual([
          { tenantId: A, caps: { lineBytes: null, attemptBytes: 5000, jobBytes: 10_000, tenantBytes: null }, before: { lineBytes: null, attemptBytes: null, jobBytes: null, tenantBytes: null } },
        ]);
        // Refused, changing nothing: out of range, or out of order with what is kept.
        for (const bad of [{ lineBytes: 255 }, { lineBytes: 2_000_000 }, { attemptBytes: 0 }, { jobBytes: 1.5 }, { jobBytes: 4000 }, { lineBytes: 6000 }]) {
          await expect(store.setTenantJobLogCaps(A, bad as never, T + 3), JSON.stringify(bad)).rejects.toThrow(ValidationError);
        }
        expect((await store.getTenant(A))!.jobLogCaps).toEqual(res.tenant.jobLogCaps);
        expect(await store.setTenantJobLogCaps(tenantId("nobody"), { jobBytes: 1 }, T)).toBeUndefined();
        // A suspended tenant's can be set too.
        await store.setTenantStatus(B, "suspended", T);
        expect((await store.setTenantJobLogCaps(B, { tenantBytes: 1_000_000 }, T))!.tenant.jobLogCaps.tenantBytes).toBe(1_000_000);
        await store.setTenantStatus(B, "active", T);
      });
    });

    describe("the tenant's counters (for /metrics)", () => {
      it("lines and bytes kept, and over the tenant's life lines dropped, lines pruned and jobs that hit a cap (once per job)", async () => {
        expect(await a.jobLogUsage()).toEqual({ lines: 0, bytes: 0, droppedTotal: 0, prunedTotal: 0, cappedJobs: 0 });
        const caps = { ...ROOMY, maxAttemptBytes: 200 };
        const one = await running();
        // Two lines fit, one is refused (a cap), and the writer says it dropped 3 itself.
        await a.appendJobLogs(one.id, one.token, [sized(100), sized(100), sized(100)], caps, 3);
        const next = await failAndReclaim(a, one.id, one.token);
        await a.appendJobLogs(one.id, next, [sized(100), sized(100), sized(100)], caps); // capped again: the same job
        const two = await running();
        await a.appendJobLogs(two.id, two.token, [sized(100)], caps, 2); // only the writer's drops: not a cap
        expect(await a.jobLogUsage()).toEqual({ lines: 5, bytes: 500, droppedTotal: 1 + 3 + 1 + 2, prunedTotal: 0, cappedJobs: 1 });
        expect(await b.jobLogUsage()).toEqual({ lines: 0, bytes: 0, droppedTotal: 0, prunedTotal: 0, cappedJobs: 0 });
        // Pruned: kept goes down, pruned up.
        expect(await a.completeJob(two.id, two.token, null, T + 5)).toBeDefined();
        await a.pruneJobLogs(T + 10, T + 10, { jobs: 10, lines: 100 });
        expect(await a.jobLogUsage()).toEqual({ lines: 4, bytes: 400, droppedTotal: 7, prunedTotal: 1, cappedJobs: 1 });
        // A job deleted: its kept lines go; the lifetime totals stay.
        await raw(store, `DELETE FROM {jobs} WHERE id = '${one.id}'`);
        expect(await a.jobLogUsage()).toEqual({ lines: 0, bytes: 0, droppedTotal: 7, prunedTotal: 1, cappedJobs: 1 });
      });
    });

    describe("tenants", () => {
      it("another tenant's job behaves exactly like one that doesn't exist, and is left as it was", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, [info("secret")], ROOMY);
        const before = { lines: await a.listJobLogs(id), attempts: await a.listJobLogAttempts(id), usage: await tenantUsage(store, A) };
        const outcome = async (jobId: string) => ({
          append: await b.appendJobLogs(jobId, token, [info("from b")], ROOMY),
          lines: await b.listJobLogs(jobId),
          attempts: await b.listJobLogAttempts(jobId),
          summary: await b.jobLogSummary(jobId),
        });
        expect(await outcome(id)).toEqual(await outcome("no-such-job"));
        expect(await outcome(id)).toEqual({ append: undefined, lines: undefined, attempts: undefined, summary: undefined });
        expect({ lines: await a.listJobLogs(id), attempts: await a.listJobLogAttempts(id), usage: await tenantUsage(store, A) }).toEqual(before);
        expect(await tenantUsage(store, B)).toBe(0);
      });
    });

    describe("removal", () => {
      it("lines and attempts go with their job (retention), and the tenant gets their bytes back", async () => {
        const caps = { ...ROOMY, maxTenantBytes: 500 };
        const old = await running();
        const kept = await running();
        await a.appendJobLogs(old.id, old.token, [sized(200), sized(100)], caps);
        await a.appendJobLogs(kept.id, kept.token, [sized(200)], caps);
        expect(await a.appendJobLogs(kept.id, kept.token, [sized(64)], caps)).toMatchObject({ dropped: 1 });
        expect(await a.completeJob(old.id, old.token, null, T)).toBeDefined();
        expect(await store.deleteFinishedBefore(T + 1, 100)).toBe(1);

        expect(await a.listJobLogs(old.id)).toBeUndefined();
        expect(await rows(store, `SELECT count(*) AS n FROM {job_logs} WHERE job_id = '${old.id}'`)).toEqual([{ n: 0 }]);
        expect(await rows(store, `SELECT count(*) AS n FROM {job_log_attempts} WHERE job_id = '${old.id}'`)).toEqual([{ n: 0 }]);
        expect(await tenantUsage(store, A)).toBe(200);
        // The room is usable again.
        expect(await a.appendJobLogs(kept.id, kept.token, [sized(300)], caps)).toMatchObject({ stored: 1, dropped: 0 });
        expect(await messages(a, kept.id)).toHaveLength(2);
      });

      it("however the job is deleted (the foreign key's cascade)", async () => {
        const one = await running();
        const two = await running(b);
        await a.appendJobLogs(one.id, one.token, [sized(100), sized(100)], ROOMY);
        await b.appendJobLogs(two.id, two.token, [sized(100)], ROOMY);
        await raw(store, `DELETE FROM {jobs} WHERE id = '${one.id}'`);
        expect(await tenantUsage(store, A)).toBe(0);
        expect(await tenantUsage(store, B)).toBe(100);
      });

      it("lines never change", async () => {
        const { id, token } = await running();
        await a.appendJobLogs(id, token, [info("as written")], ROOMY);
        await expect(raw(store, `UPDATE {job_logs} SET message = 'rewritten' WHERE job_id = '${id}'`)).rejects.toThrow(/job_logs is append-only/);
        await expect(raw(store, `UPDATE {job_log_attempts} SET tenant_id = 'bravo' WHERE job_id = '${id}'`)).rejects.toThrow(/job_log_attempts\.tenant_id can not change/);
        expect(await messages(a, id)).toEqual(["as written"]);
      });
    });

    describe("validation", () => {
      it("refuses a malformed line, storing nothing of its append", async () => {
        const { id, token } = await running();
        const bad: unknown[] = [
          { level: "loud", message: "x", at: T },
          { level: "info", message: 42, at: T },
          { level: "info", message: "x", at: -1 },
          { level: "info", message: "x", at: 1.5 },
          { level: "info", message: "x", at: T, fields: [] },
          { level: "info", message: "x", at: T, fields: { nested: { a: 1 } } },
          { level: "info", message: "x", at: T, fields: { list: [1] } },
          { level: "info", message: "x", at: T, fields: { n: Number.NaN } },
          { level: "info", message: "x", at: T, fields: { "bad name": 1 } },
          { level: "info", message: "x", at: T, fields: { ["k".repeat(65)]: 1 } },
          { level: "info", message: "x", at: T, fields: Object.fromEntries(Array.from({ length: JOB_LOG_MAX_FIELDS + 1 }, (_, i) => [`f${i}`, i])) },
          null,
        ];
        for (const line of bad) {
          await expect(a.appendJobLogs(id, token, [info("fine"), line as JobLogInput], ROOMY), JSON.stringify(line)).rejects.toThrow(ValidationError);
        }
        await expect(a.appendJobLogs(id, token, Array.from({ length: JOB_LOG_MAX_BATCH + 1 }, () => info("x")), ROOMY)).rejects.toThrow(ValidationError);
        for (const caps of [{ ...ROOMY, maxLineBytes: 0 }, { ...ROOMY, maxJobBytes: Number.NaN }, { ...ROOMY, maxTenantBytes: 1.5 }]) {
          await expect(a.appendJobLogs(id, token, [info("x")], caps)).rejects.toThrow(ValidationError);
        }
        expect(await a.listJobLogs(id)).toEqual({ items: [], nextCursor: null });
        expect(await a.listJobLogAttempts(id)).toEqual([]);
        // The largest valid line is fine.
        const widest = { level: "info" as const, message: "", at: T, fields: Object.fromEntries(Array.from({ length: JOB_LOG_MAX_FIELDS }, (_, i) => [`f${i}`, i])) };
        expect(await a.appendJobLogs(id, token, [widest], ROOMY)).toMatchObject({ stored: 1 });
      });
    });
  });
}
