// The pure rules of job deadlines, branch by branch: the deadline a job is inserted with, the
// deadline a retry gives it, the usage view's capped counts, the import's consistency checks, and
// what a webhook body shows of a deadline. (The stores' use of them is in expiry-contract.ts.)
import { describe, expect, it } from "vitest";
import { ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { RetryConflict, deadlineUsageOf, insertDeadline, retriedExpiresAt, retryDeadline, retryDeadlinePassed } from "../../src/storage/shared.js";
import type { StoredEvent } from "../../src/storage/store.js";
import { deadlineProblem } from "../../src/storage/transfer.js";
import { deliveryBody } from "../../src/webhooks/dispatcher.js";

const T = 1_000_000;

describe("insertDeadline", () => {
  const job = (state: string, o: { runAt?: number; createdAt?: number; expiresAt?: number | null; expireAfterMs?: number | null } = {}) =>
    insertDeadline({ state: state as never, runAt: o.runAt ?? T, createdAt: o.createdAt ?? T, expiresAt: o.expiresAt ?? null, expireAfterMs: o.expireAfterMs ?? null });

  it("relative: from its creation if waiting (a run time in the past doesn't count), from its run time if delayed, none while blocked", () => {
    expect(job("waiting", { runAt: T - 50, expireAfterMs: 10 })).toBe(T + 10);
    expect(job("delayed", { runAt: T + 100, expireAfterMs: 10 })).toBe(T + 110);
    expect(job("blocked", { expireAfterMs: 10, expiresAt: T + 5 })).toBeNull();
  });

  it("relative, in a state that isn't runnable (a row copied as it was, an import): the deadline as given", () => {
    expect(job("active", { expireAfterMs: 10, expiresAt: T + 10 })).toBe(T + 10);
    expect(job("expired", { expireAfterMs: 10, expiresAt: T + 10 })).toBe(T + 10);
    expect(job("completed", { expireAfterMs: 10 })).toBeNull();
  });

  it("absolute or none: as given, whatever the state", () => {
    expect(job("waiting", { expiresAt: T + 7 })).toBe(T + 7);
    expect(job("blocked", { expiresAt: T + 7 })).toBe(T + 7);
    expect(job("waiting")).toBeNull();
  });
});

describe("retryDeadline and retriedExpiresAt", () => {
  const job = (o: { expireAfterMs?: number | null; expiresAt?: number | null }) => ({ id: "j", expireAfterMs: o.expireAfterMs ?? null, expiresAt: o.expiresAt ?? null });

  it("a given deadline replaces the job's own, checked as the store checks it (both, not positive, not ahead)", () => {
    expect(retryDeadline(job({ expiresAt: T - 1 }), { expireAfterMs: 5, expiresAt: null }, T)).toEqual({ expireAfterMs: 5, expiresAt: null });
    expect(retryDeadline(job({}), { expireAfterMs: null, expiresAt: null }, T)).toEqual({ expireAfterMs: null, expiresAt: null });
    expect(() => retryDeadline(job({}), { expireAfterMs: 5, expiresAt: T + 5 }, T)).toThrow(new ValidationError("give expireAfterMs or expiresAt, not both"));
    for (const bad of [0, -1, 1.5]) expect(() => retryDeadline(job({}), { expireAfterMs: bad, expiresAt: null }, T)).toThrow(new ValidationError("expireAfterMs must be a positive integer"));
    expect(() => retryDeadline(job({}), { expireAfterMs: null, expiresAt: T }, T)).toThrow(new ValidationError("expiresAt must be later than now"));
  });

  it("without one: a relative deadline counts again, an absolute one ahead is kept, one that has passed is refused", () => {
    expect(retryDeadline(job({ expireAfterMs: 10, expiresAt: T - 100 }), undefined, T)).toEqual({ expireAfterMs: 10, expiresAt: null });
    expect(retryDeadline(job({ expiresAt: T + 1 }), undefined, T)).toEqual({ expireAfterMs: null, expiresAt: T + 1 });
    expect(() => retryDeadline(job({ expiresAt: T }), undefined, T)).toThrow(new RetryConflict("deadline", retryDeadlinePassed("j", T)));
    expect(retryDeadline(job({}), undefined, T)).toEqual({ expireAfterMs: null, expiresAt: null });
  });

  it("the stored expires_at: relative from now if it comes back waiting, none if blocked; absolute as it is", () => {
    expect(retriedExpiresAt({ expireAfterMs: 10, expiresAt: null }, "waiting", T)).toBe(T + 10);
    expect(retriedExpiresAt({ expireAfterMs: 10, expiresAt: null }, "blocked", T)).toBeNull();
    expect(retriedExpiresAt({ expireAfterMs: null, expiresAt: T + 9 }, "blocked", T)).toBe(T + 9);
  });
});

describe("deadlineUsageOf", () => {
  it("each count only when there are some, at most 1000, and the flag when either went past it", () => {
    expect(deadlineUsageOf(0, 0)).toEqual({});
    expect(deadlineUsageOf(3, 0)).toEqual({ expiredJobs: 3 });
    expect(deadlineUsageOf(1_000, 1_000)).toEqual({ expiredJobs: 1_000, jobsWithDeadline: 1_000 });
    expect(deadlineUsageOf(2, 1_001)).toEqual({ expiredJobs: 2, jobsWithDeadline: 1_000, deadlineCountsCapped: true });
    expect(deadlineUsageOf(1_001, 0)).toEqual({ expiredJobs: 1_000, deadlineCountsCapped: true });
  });
});

describe("deadlineProblem (the import's checks)", () => {
  const JOB = ["id", "state", "run_at", "worker_id", "lease_token", "expires_at", "expire_after_ms"];
  const jobRow = (o: Record<string, unknown>) => JOB.map((c) => (c in o ? o[c] : c === "id" ? "j" : c === "state" ? "waiting" : c === "run_at" ? T : null)) as never[];

  it("accepts a job without a deadline, and an absolute deadline at or before the run time (a retry scheduled past it)", () => {
    expect(deadlineProblem("jobs", JOB, jobRow({}))).toBeUndefined();
    expect(deadlineProblem("jobs", JOB, jobRow({ state: "delayed", expires_at: T - 1 }))).toBeUndefined();
    expect(deadlineProblem("jobs", JOB, jobRow({ state: "waiting", expires_at: T }))).toBeUndefined();
  });

  it("refuses a fractional expires_at, an expired job with a lease but no worker, and details that aren't text", () => {
    expect(deadlineProblem("jobs", JOB, jobRow({ expires_at: 1.5 }))).toBe("expires_at 1.5 is not a whole number of ms");
    expect(deadlineProblem("jobs", JOB, jobRow({ state: "expired", expires_at: T, lease_token: "l" }))).toBe("it is expired but has a worker or a lease");
    expect(deadlineProblem("audit_log", ["id", "details"], [1, 5] as never[])).toBe("its details are not JSON");
    expect(deadlineProblem("audit_log", ["id", "details"], [1, '{"a":1}'] as never[])).toBeUndefined();
    expect(deadlineProblem("queues", ["name", "default_expire_after_ms"], ["q", 0] as never[])).toBeUndefined();
  });
});

describe("deliveryBody (a webhook's job event) and deadlines", () => {
  const event = (type: string, job: Record<string, unknown>): StoredEvent => ({
    tenantId: DEFAULT_TENANT,
    id: 1,
    position: 1,
    uid: "u",
    type,
    jobId: "j",
    queue: "q",
    flowId: null,
    orderKey: "job:j",
    data: { job: { id: "j", queue: "q", name: "n", state: "waiting", attempts: 0, result: null, lastError: null, ...job }, from: null, cause: null },
    traceparent: null,
    at: T,
  });
  const data = (e: StoredEvent) => (JSON.parse(deliveryBody(e, new Map())) as { data: Record<string, unknown> }).data;

  it("shows an absolute deadline alone, a relative one with its duration, and the reason only on job.expired", () => {
    expect(data(event("job.enqueued", { expiresAt: T + 5 }))).toEqual({ id: "j", queue: "q", name: "n", state: "waiting", attempts: 0, result: null, lastError: null, workerId: null, expiresAt: new Date(T + 5).toISOString() });
    expect(data(event("job.enqueued", { expiresAt: T + 5, expireAfterMs: 5 }))).toMatchObject({ expiresAt: new Date(T + 5).toISOString(), expireAfterMs: 5 });
    expect(data(event("job.enqueued", { expiresAt: T + 5 }))).not.toHaveProperty("reason");
    expect(data(event("job.expired", { state: "expired", expiresAt: T + 5 }))).toMatchObject({ state: "expired", reason: "deadline_passed" });
    expect(Object.keys(data(event("job.completed", {})))).toEqual(["id", "queue", "name", "state", "attempts", "result", "lastError", "workerId"]);
  });
});
