import { describe, expect, it } from "vitest";
import { jobView, queueView, scheduleView, tokenView, webhookView } from "../../src/api/serialize.js";
import type { ApiToken, Job, Schedule, Webhook } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ISO = "2026-01-05T12:00:00.000Z";

const job: Job = {
  tenantId: DEFAULT_TENANT,
  id: "j1",
  queue: "q",
  name: "n",
  payload: { a: 1 },
  state: "active",
  priority: 5,
  attempts: 1,
  maxAttempts: 3,
  backoff: { type: "fixed", delayMs: 10 },
  timeoutMs: 0,
  runAt: T,
  expiresAt: null,
  expireAfterMs: null,
  createdAt: T,
  updatedAt: T,
  startedAt: T,
  finishedAt: null,
  workerId: "w1",
  leaseToken: "secret-lease-token",
  leaseExpiresAt: T + 30_000,
  progress: 0.5,
  result: null,
  lastError: null,
  uniqueKey: "u",
  concurrencyKey: null,
  flowId: null,
  flowKey: null,
  terminatedBy: null,
  scheduleId: null,
  traceparent: null,
  batchId: null,
  tags: [],
};

describe("jobView", () => {
  it("renders times as ISO strings and keeps nulls", () => {
    const v = jobView(job);
    expect(v.runAt).toBe(ISO);
    expect(v.createdAt).toBe(ISO);
    expect(v.startedAt).toBe(ISO);
    expect(v.finishedAt).toBeNull();
    expect(v.leaseExpiresAt).toBe("2026-01-05T12:00:30.000Z");
  });

  it("never exposes the lease token", () => {
    // Anyone with jobs:read could otherwise complete or fail another worker's job.
    expect(jobView(job)).not.toHaveProperty("leaseToken");
    expect(JSON.stringify(jobView(job))).not.toContain("secret-lease-token");
  });

  it("has exactly the documented fields", () => {
    expect(Object.keys(jobView(job)).sort()).toEqual(
      [
        "id", "queue", "name", "state", "payload", "priority", "attempts", "maxAttempts", "progress",
        "result", "lastError", "uniqueKey", "concurrencyKey", "scheduleId", "timeoutMs", "runAt", "createdAt",
        "startedAt", "finishedAt", "workerId", "leaseExpiresAt", "flowId", "flowKey", "terminatedBy", "traceparent", "tags",
      ].sort(),
    );
  });
});

describe("deadlines in views", () => {
  it("jobView shows expireAfterMs and expiresAt (ISO) only for a job that has them", () => {
    expect(jobView({ ...job, expireAfterMs: 5_000, expiresAt: T + 5_000 })).toMatchObject({ expireAfterMs: 5_000, expiresAt: "2026-01-05T12:00:05.000Z" });
    const absolute = jobView({ ...job, expiresAt: T + 5_000 });
    expect(absolute).toMatchObject({ expiresAt: "2026-01-05T12:00:05.000Z" });
    expect(absolute).not.toHaveProperty("expireAfterMs");
    // A relative deadline of a blocked job: the duration, no time yet.
    const blocked = jobView({ ...job, state: "blocked", expireAfterMs: 5_000 });
    expect(blocked).toMatchObject({ expireAfterMs: 5_000 });
    expect(blocked).not.toHaveProperty("expiresAt");
  });

  it("queueView shows defaultExpireAfterMs only when the queue has one (not 0)", () => {
    const q = { name: "q", paused: false, concurrency: 0, rateLimitMax: 0, rateLimitIntervalMs: 0, defaultMaxAttempts: 3, defaultExpireAfterMs: 0, hours: null, breaker: null, createdAt: T, updatedAt: T };
    expect(queueView(q)).toEqual({ name: "q", paused: false, concurrency: 0, rateLimitMax: 0, rateLimitIntervalMs: 0, defaultMaxAttempts: 3, hours: null, breaker: null, createdAt: T, updatedAt: T });
    expect(queueView({ ...q, defaultExpireAfterMs: 60_000 })).toEqual({ ...q, defaultExpireAfterMs: 60_000 });
    // Stats keep their counts.
    expect(queueView({ ...q, counts: { waiting: 1 } })).toMatchObject({ counts: { waiting: 1 } });
  });
});

describe("scheduleView", () => {
  it("renders times as ISO strings", () => {
    const s: Schedule = {
      tenantId: DEFAULT_TENANT,
      id: "s1", name: "nightly", queue: "q", jobName: "j", payload: null, cron: "0 0 * * *", timezone: "UTC",
      enabled: true, overlap: "allow", concurrencyKey: "customer:1", nextRunAt: T, lastRunAt: null, lastJobId: null, createdAt: T, updatedAt: T, tags: ["report"],
    };
    const { tenantId: _tenant, ...columns } = s; // the API doesn't show tenants yet
    expect(scheduleView(s)).toEqual({ ...columns, nextRunAt: ISO, lastRunAt: null, createdAt: ISO, updatedAt: ISO });
  });
});

describe("webhookView", () => {
  const w: Webhook = { tenantId: DEFAULT_TENANT, id: "w1", url: "https://x.test/h", secret: "whsec_x", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: true, createdAt: T, previousSecret: "whsec_old", previousSecretExpiresAt: null };

  it("hides the secret by default, and the previous secret always", () => {
    expect(webhookView(w)).toEqual({ id: "w1", url: "https://x.test/h", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: true, createdAt: ISO, previousSecretExpiresAt: null });
    expect(JSON.stringify(webhookView(w, true))).not.toContain("whsec_old");
  });

  it("includes the secret when asked (at creation and rotation), and when the previous one stops signing", () => {
    expect(webhookView(w, true).secret).toBe("whsec_x");
    expect(webhookView({ ...w, previousSecretExpiresAt: T }).previousSecretExpiresAt).toBe(ISO);
  });
});

describe("tokenView", () => {
  it("never exposes the hash and renders times as ISO strings", () => {
    const t: ApiToken = { tenantId: DEFAULT_TENANT, id: "t1", name: "ops", hash: "deadbeef", scopes: ["admin"], createdAt: T, lastUsedAt: null, revokedAt: T, expiresAt: T, replacedBy: "t2" };
    expect(tokenView(t)).toEqual({ id: "t1", name: "ops", scopes: ["admin"], createdAt: ISO, lastUsedAt: null, revokedAt: ISO, expiresAt: ISO, replacedBy: "t2" });
  });
});
