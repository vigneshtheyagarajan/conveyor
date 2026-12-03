// Races over the tenant controls, on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL): each
// "process" is a store with its own pool, its transactions' statements jittered (see
// postgres-races.test.ts), and each test counts the rounds in which the competing calls overlapped.
//
//   - the last quota slot, contested by a single enqueue, a bulk, a retry and a schedule firing;
//   - a quota change racing enqueues: a write that starts once the change has returned sees it;
//   - a tenant suspension racing claims and enqueues through three API servers: a request that
//     starts once the suspension has returned is refused (403);
//   - token rotation racing token creation at the token limit.
//
// Rounds: CONVEYOR_RACE_ROUNDS (default 50).
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createSystemToken, createToken, rotateToken } from "../../src/api/auth.js";
import { ApiServer } from "../../src/api/server.js";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { tenantId, type TenantId, type TenantQuotas } from "../../src/core/tenant.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 50);
const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);
const T = Date.UTC(2026, 0, 5, 12, 0, 0);

function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

type Call = { ok: boolean; code?: string; error?: string; value?: unknown; start: number; end: number };
async function timed(fn: () => Promise<unknown>): Promise<Call> {
  const start = performance.now();
  try {
    const value = await fn();
    return { ok: true, value, start, end: performance.now() };
  } catch (err) {
    return { ok: false, code: (err as { code?: string }).code, error: String(err), start, end: performance.now() };
  }
}
const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};
const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe.runIf(TEST_DATABASE_URL)(`tenant control races on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  const report: string[] = [];

  async function processes(count: number): Promise<PostgresStore[]> {
    const schema = testSchema("trace");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < count; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 3 })), schema }));
    await stores[0]!.migrate();
    open.push(...stores);
    return stores;
  }
  async function tenant(store: PostgresStore, id: string, quotas: Partial<TenantQuotas> = {}): Promise<TenantId> {
    const t = tenantId(id);
    await store.insertTenant({ id: t, name: id, status: "active", createdAt: T, updatedAt: T, quotas });
    return t;
  }

  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 1 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
    console.log(`[tenant races] ${report.join(" | ")}`);
  });

  it("the last job slot, contested by a single enqueue, a bulk, a retry and a schedule firing: exactly one takes it", async () => {
    const stores = await processes(4);
    let overlapped = 0;
    const wins: Record<string, number> = { single: 0, bulk: 0, retry: 0, fire: 0 };
    for (let round = 0; round < ROUNDS; round++) {
      const t = await tenant(stores[0]!, `slot${round}`);
      const c = stores.map((s) => new Conveyor({ store: s }).sibling(t));
      await c[0]!.enqueue({ queue: "q", name: "x" });
      const dead = await c[0]!.enqueue({ queue: "q", name: "x" });
      await c[0]!.cancel(dead.id);
      const schedule = await new Scheduler(c[0]!).create({ name: "s", queue: "q", jobName: "x", cron: "* * * * *" });
      await stores[0]!.updateTenant(t, { quotas: { maxUnfinishedJobs: 2 } }, T); // one slot left
      const job = await c[3]!.buildJob({ queue: "q", name: "x", scheduleId: schedule.id });
      const calls = await Promise.all([
        timed(() => c[0]!.enqueue({ queue: "q", name: "x" })),
        timed(() => c[1]!.enqueueBulk([{ queue: "q", name: "x" }])),
        timed(() => c[2]!.retry(dead.id)),
        timed(async () => {
          const { outcome } = await c[3]!.store.fireSchedule({ scheduleId: schedule.id, slot: schedule.nextRunAt, cron: schedule.cron, timezone: schedule.timezone, nextRunAt: schedule.nextRunAt + 60_000, now: Date.now(), job });
          if (outcome === "quota") throw Object.assign(new Error("quota"), { code: "quota_exceeded" });
          return outcome;
        }),
      ]);
      if (overlapping(calls)) overlapped++;
      const winners = ["single", "bulk", "retry", "fire"].filter((_, i) => calls[i]!.ok);
      for (const w of winners) wins[w]!++;
      expect({
        round,
        winners: winners.length,
        others: calls.filter((x) => !x.ok && x.code !== "quota_exceeded").map((x) => x.error),
        unfinished: (await stores[0]!.tenantUsage(t, Date.now())).unfinishedJobs,
      }).toEqual({ round, winners: 1, others: [], unfinished: 2 });
    }
    report.push(`last slot overlapped ${overlapped}/${ROUNDS} (won by single ${wins.single}, bulk ${wins.bulk}, retry ${wins.retry}, fire ${wins.fire})`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 180_000);

  it("a quota change racing enqueues on other connections: every enqueue that starts after the change returned sees it", async () => {
    const stores = await processes(4);
    let overlapped = 0;
    let after = 0;
    let before = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const t = await tenant(stores[0]!, `change${round}`, { maxUnfinishedJobs: 100 });
      const c = stores.map((s) => new Conveyor({ store: s }).sibling(t));
      // Each server has written for the tenant already (so anything it could cache is warm): 3 jobs.
      for (const conv of c.slice(1)) await conv.enqueue({ queue: "q", name: "x" });
      const change = timed(() => stores[0]!.updateTenant(t, { quotas: { maxUnfinishedJobs: 3 } }, T));
      // Starts spread over about twice the change's own duration: some before it returns, some after.
      const enqueues = c.slice(1).flatMap((conv) => [0, 1].map(() => delay(Math.random() * 20).then(() => timed(() => conv.enqueue({ queue: "q", name: "x" })))));
      const [changed, ...calls] = await Promise.all([change, ...enqueues]);
      // The change was in flight together with at least one enqueue.
      if (calls.some((x) => x.start < changed!.end && changed!.start < x.end)) overlapped++;
      const late = calls.filter((x) => x.start > changed!.end);
      after += late.length;
      before += calls.length - late.length;
      expect({ round, lateAccepted: late.filter((x) => x.ok).length, others: calls.filter((x) => !x.ok && x.code !== "quota_exceeded").map((x) => x.error) }).toEqual({
        round,
        lateAccepted: 0,
        others: [],
      });
    }
    report.push(`quota change in flight with an enqueue in ${overlapped}/${ROUNDS} rounds (${after} enqueues started after the change returned, ${before} before)`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(after).toBeGreaterThanOrEqual(ROUNDS);
  }, 180_000);

  it("a suspension racing claims and enqueues through three API servers: every request that starts after it returned gets 403", async () => {
    const stores = await processes(3);
    const servers = await Promise.all(
      stores.map(async (store) => {
        const conveyor = new Conveyor({ store, config: { allowedHosts: ["*"] } });
        const api = new ApiServer({ conveyor, broker: new Broker(conveyor), scheduler: new Scheduler(conveyor), webhooks: new WebhookDispatcher(conveyor) });
        const { port } = await api.listen(0);
        return { api, base: `http://127.0.0.1:${port}` };
      }),
    );
    const ops = (await createSystemToken(stores[0]!, "ops", Date.now())).secret;
    const call = (server: number, method: string, path: string, token: string, body?: unknown) =>
      timed(async () => {
        const res = await fetch(servers[server]!.base + path, {
          method,
          headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        const text = await res.text();
        if (res.status >= 400) throw Object.assign(new Error(`${res.status} ${text}`), { code: String(res.status) });
        return res.status;
      });
    let overlapped = 0;
    let after = 0;
    let before = 0;
    try {
      for (let round = 0; round < ROUNDS; round++) {
        const t = await tenant(stores[0]!, `susp${round}`);
        const token = (await createToken(stores[0]!.forTenant(t), "w", ["jobs:write", "workers"], Date.now())).secret;
        for (let i = 0; i < 6; i++) await new Conveyor({ store: stores[0]! }).sibling(t).enqueue({ queue: "q", name: "x" });
        // Both other servers have served the tenant already (their tenant checks are cached as active).
        for (const s of [1, 2]) expect((await call(s, "POST", "/v1/jobs", token, { queue: "warm", name: "x" })).ok).toBe(true);
        const suspension = call(0, "PATCH", `/v1/tenants/${t}`, ops, { status: "suspended" });
        // Starts spread over about twice the suspension's own duration (an HTTP request and its transaction).
        const requests = [1, 2].flatMap((s) => [
          delay(Math.random() * 60).then(() => call(s, "POST", "/v1/leases", token, { queues: ["q"], workerId: `w${s}` })),
          delay(Math.random() * 60).then(() => call(s, "POST", "/v1/jobs", token, { queue: "q", name: "x" })),
          delay(Math.random() * 60).then(() => call(s, "POST", "/v1/leases", token, { queues: ["q"], workerId: `v${s}` })),
        ]);
        const [suspended, ...calls] = await Promise.all([suspension, ...requests]);
        expect(suspended!.ok).toBe(true);
        // The suspension was in flight together with at least one request (the starts are spread on
        // purpose, so "all at once" isn't the measure; see the quota change test).
        if (calls.some((x) => x.start < suspended!.end && suspended!.start < x.end)) overlapped++;
        const late = calls.filter((x) => x.start > suspended!.end);
        after += late.length;
        before += calls.length - late.length;
        expect({
          round,
          lateServed: late.filter((x) => x.code !== "403").map((x) => x.error ?? "served"),
          unexpected: calls.filter((x) => !x.ok && x.code !== "403").map((x) => x.error),
        }).toEqual({ round, lateServed: [], unexpected: [] });
      }
    } finally {
      for (const s of servers) await s.api.close();
    }
    report.push(`suspension in flight with a request in ${overlapped}/${ROUNDS} rounds (${after} requests started after it returned, all 403; ${before} before)`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    expect(after).toBeGreaterThanOrEqual(ROUNDS);
  }, 300_000);

  it("token rotation racing two token creations at the token limit: the rotation always succeeds, exactly one creation does", async () => {
    const stores = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const t = await tenant(stores[0]!, `tok${round}`);
      const first = await createToken(stores[0]!.forTenant(t), "first", ["admin"], T);
      await stores[0]!.updateTenant(t, { quotas: { maxTokens: 2 } }, T);
      // One fixed time for all three: the rotated token stops at T (no grace), so it isn't usable at T.
      const calls = await Promise.all([
        timed(() => rotateToken(stores[0]!.forTenant(t), first.token.id, T, { graceSeconds: 0 })),
        timed(() => createToken(stores[1]!.forTenant(t), "a", ["jobs:read"], T)),
        timed(() => createToken(stores[2]!.forTenant(t), "b", ["jobs:read"], T)),
      ]);
      if (overlapping(calls)) overlapped++;
      expect({
        round,
        rotated: calls[0]!.ok ? "ok" : calls[0]!.error,
        created: calls.slice(1).filter((x) => x.ok).length,
        refusedByQuota: calls.slice(1).filter((x) => x.code === "quota_exceeded").length,
        usable: (await stores[0]!.tenantUsage(t, T)).tokens,
      }).toEqual({ round, rotated: "ok", created: 1, refusedByQuota: 1, usable: 2 });
    }
    report.push(`rotation vs creation overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 180_000);
});
