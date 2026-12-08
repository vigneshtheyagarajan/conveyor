// A SQLite database with one of everything, for the export/import tests.
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { ManualClock } from "../../src/util/clock.js";

export const T = Date.UTC(2026, 0, 5, 12, 0, 0);

/**
 * A SQLite database with one of everything, made through Conveyor: jobs in every state (a
 * blocked flow job among them), history, dependencies, a finished flow with its verdict, queues,
 * a schedule, a job in a concurrency group with its group's limit, webhooks, deliveries and tokens; two jobs with
 * tags. Returns what the tests look for afterwards.
 */
export async function richSource(file: string) {
  const store = new SqliteStore(file);
  const clock = new ManualClock(T);
  const conveyor = new Conveyor({ store, clock });
  await conveyor.init();
  const broker = new Broker(conveyor, { random: () => 0.5 });
  await conveyor.updateQueue("emails", { concurrency: 3, rateLimitMax: 10, rateLimitIntervalMs: 1000, paused: true });
  const waiting = await conveyor.enqueue({ queue: "q", name: "x", payload: { ünïcode: "✓", n: [1, 2.5] }, uniqueKey: "user:1", priority: 7, tags: ["customer:42", "spring-sale"] });
  const delayed = await conveyor.enqueue({ queue: "q", name: "x", delayMs: 60_000 });
  // A flow half done: its first job completed, the second waiting, the last blocked on it.
  const flow = await conveyor.enqueueFlow({
    jobs: [
      { key: "a", queue: "flow", name: "step" },
      { key: "b", queue: "flow", name: "step", dependsOn: ["a"], tags: ["spring-sale", "Campaign.B"] },
      { key: "c", queue: "flow", name: "step", dependsOn: ["b"] },
    ],
  });
  const a = (await broker.claim(["flow"], "w"))!;
  await broker.complete(a.job.id, a.token, { step: "a" });
  // A finished flow, with its verdict recorded.
  const done = await conveyor.enqueueFlow({ jobs: [{ key: "only", queue: "fin", name: "x" }] });
  const d = (await broker.claim(["fin"], "w"))!;
  await broker.complete(d.job.id, d.token, "ok");
  // Dead, cancelled (by its dependency) and active jobs.
  const doomed = await conveyor.enqueue({ queue: "die", name: "x", maxAttempts: 1 });
  const dependent = await conveyor.enqueue({ queue: "die", name: "x", dependsOn: [doomed.id] });
  const dl = (await broker.claim(["die"], "w"))!;
  await broker.fail(doomed.id, dl.token, "boom");
  clock.advance(1000);
  const running = await conveyor.enqueue({ queue: "run", name: "x" });
  const lease = (await broker.claim(["run"], "old-worker"))!;
  const schedule = await new Scheduler(conveyor).create({ name: "nightly", queue: "sched", jobName: "report", cron: "* * * * *", payload: { p: 1 }, tags: ["nightly"] });
  // A job in a concurrency group (in a queue no worker of the tests runs), its group's limit and another group's.
  // Tags changed after the job was enqueued (a history row and an event of their own).
  await conveyor.addTags(delayed.id, ["changed:later", "vip"]);
  await conveyor.removeTags(delayed.id, ["vip"]);
  const grouped = await conveyor.enqueue({ queue: "grouped", name: "x", concurrencyKey: "customer:ä" });
  await conveyor.store.setGroupLimit("grouped", "customer:ä", 2, T);
  await conveyor.store.setGroupLimit("grouped", "api:stripe", 5, T + 1);
  await conveyor.store.insertWebhook({ id: "hook-1", url: "https://example.test/h", secret: "s3cret", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: true, createdAt: T, previousSecret: "old-s3cret", previousSecretExpiresAt: T + 86_400_000 });
  await conveyor.store.insertWebhook({ id: "hook-2", url: "https://example.test/off", secret: "x", events: ["job.dead"], queues: ["q"], tags: ["customer:42", "vip"], tagMatch: "any", enabled: false, createdAt: T, previousSecret: null, previousSecretExpiresAt: null });
  await conveyor.store.insertDelivery({ id: "del-1", webhookId: "hook-1", event: "job.completed", body: "{}", status: "pending", attempts: 1, lastStatusCode: 503, lastError: "HTTP 503", nextAttemptAt: T + 5, createdAt: T, updatedAt: T, eventUid: null, orderKey: null, seq: null, traceparent: null });
  await conveyor.store.insertDelivery({ id: "del-2", webhookId: "hook-1", event: "job.dead", body: "{}", status: "failed", attempts: 5, lastStatusCode: null, lastError: "timeout", nextAttemptAt: null, createdAt: T, updatedAt: T, eventUid: null, orderKey: null, seq: null, traceparent: null });
  await conveyor.store.insertToken({ id: "tok-1", name: "ci", hash: "h1", scopes: ["jobs:read", "admin"], createdAt: T, lastUsedAt: T + 1, revokedAt: null, expiresAt: T + 3_600_000, replacedBy: "tok-2" });
  await conveyor.store.insertToken({ id: "tok-2", name: "old", hash: "h2", scopes: ["workers"], createdAt: T, lastUsedAt: null, revokedAt: T + 2, expiresAt: null, replacedBy: null });
  // The event log, part processed and pruned: one consumer partway through, one at the end, and
  // the first events (processed by both) deleted, so positions start above 1. (System consumers:
  // they read every tenant's events; the webhooks' own are in the tenant's.)
  await store.registerConsumer("webhooks", "start", T);
  await store.consumeEvents("webhooks", 6, () => {}, T);
  await store.registerConsumer("metrics", "end", T);
  await store.pruneEvents(T + 10 ** 9, 4, 0);
  const eventLog = await store.eventLogStats();
  await store.close();
  return { waiting, delayed, flow, done, doomed, dependent, running, lease, schedule, grouped, eventLog };
}

