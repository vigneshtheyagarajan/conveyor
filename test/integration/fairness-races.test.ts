// Races between connections on a real PostgreSQL server (CONVEYOR_TEST_DATABASE_URL) for the
// fairness features (docs/fairness.md). Each "process" is a store with its own pool, and every
// statement in a transaction first waits a random 0-2 ms (test/claim-backends.ts), so a read and
// the write that depends on it are far apart. Each test counts the rounds in which the competing
// calls really overlapped in time, and fails if that never happened.
//
// What is checked is what must hold whoever wins: a rate limit's tokens are spent once each; a
// group never has more jobs running than its limit; a claim sees a settings change whole (before
// or after, never a mix) and the audit entry says exactly what changed; and aged jobs that are
// released, retried and reaped while claims run are never leased twice or lost.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { AuditInput, Job } from "../../src/core/types.js";
import type { ClaimResult, Store, TenantStore } from "../../src/storage/store.js";
import { overlapping, serverBackend } from "../claim-backends.js";
import { raw } from "../raw-sql.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 10);
const MINUTE = 60_000;

/** A call's result and when it ran. */
async function timed<R>(fn: () => Promise<R>): Promise<{ value: R; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}

describe.runIf(TEST_DATABASE_URL)(`fairness races between connections on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  const backend = TEST_DATABASE_URL ? serverBackend(TEST_DATABASE_URL) : undefined;
  let stores: Store[];
  const views = () => stores.map((s) => s.forTenant(DEFAULT_TENANT));
  const report: string[] = [];
  let n = 0;
  const claim = (t: TenantStore, queue: string, now = T) => t.claimNext({ queues: [queue], workerId: `w${++n}`, leaseToken: `lt-${n}`, leaseExpiresAt: now + MINUTE, now });

  beforeAll(async () => {
    await backend!.prepare?.();
    stores = await backend!.open(8);
  }, 60_000);
  afterAll(async () => {
    await backend!.cleanup();
    await backend!.teardown?.();
    console.log(`[fairness races] ${report.join(" | ")}`);
  });

  it("many claimers on one rate-limited queue: claims never exceed the bucket, and no token is spent twice", async () => {
    const [setup] = views();
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `rated-${round}`;
      await setup!.updateQueue(queue, { rateLimitMax: 5, rateLimitIntervalMs: MINUTE }, T);
      for (let i = 0; i < 20; i++) await setup!.insertJob(makeJob({ queue }));
      // Sixteen claims at once for five tokens; then, 12 s later, for the one token that refilled.
      for (const [at, tokens, left] of [[T, 5, 0], [T + 12_000, 1, 0]] as const) {
        const calls = await Promise.all(views().flatMap((t) => [0, 1].map(() => timed(() => claim(t, queue, at)))));
        if (overlapping(calls)) overlapped++;
        const leased = calls.map((c) => c.value?.job.id).filter((id): id is string => id !== undefined);
        const bucket = await raw(stores[0]!, `SELECT tokens FROM {rate_limit_buckets} WHERE queue = '${queue}' AND tenant_id = 'default'`);
        expect({ round, at: at - T, leased: leased.length, distinct: new Set(leased).size, tokensLeft: Number(bucket[0]!.tokens) }).toEqual({
          round,
          at: at - T,
          leased: tokens,
          distinct: tokens,
          tokensLeft: left,
        });
      }
      expect(await setup!.countActive(queue)).toBe(6);
    }
    report.push(`rate limit overlapped ${overlapped}/${2 * ROUNDS}`);
    expect(overlapped).toBeGreaterThan(0);
  }, 120_000);

  it("many claimers on grouped jobs with a group limit, with completions in between: a group never has more running than its limit", async () => {
    const [setup] = views();
    let overlapped = 0;
    let maxSeen = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `grouped-${round}`;
      const LIMIT = 2;
      await setup!.updateQueue(queue, { groupConcurrency: LIMIT }, T);
      for (const group of ["a", "b", "c"]) for (let i = 0; i < 8; i++) await setup!.insertJob(makeJob({ queue, group }));
      const leased: string[] = [];
      // Each connection: claim, look at how many of that group are running now, and complete
      // every other job it holds, four times over; all connections at once.
      const runs = await Promise.all(
        views().map((t) =>
          timed(async () => {
            const held: ClaimResult[] = [];
            for (let i = 0; i < 4; i++) {
              const c = await claim(t, queue);
              if (c) {
                leased.push(c.job.id);
                held.push(c);
                const [{ n: running }] = (await raw(stores[0]!, `SELECT count(*) AS n FROM {jobs} WHERE queue = '${queue}' AND group_key = '${c.job.group}' AND state = 'active'`)) as [{ n: number }];
                maxSeen = Math.max(maxSeen, Number(running));
                expect({ round, group: c.job.group, running: Number(running) <= LIMIT }).toEqual({ round, group: c.job.group, running: true });
              }
              if (i % 2 === 1) for (const h of held.splice(0)) await t.completeJob(h.job.id, h.job.leaseToken!, null, T);
            }
          }),
        ),
      );
      if (overlapping(runs)) overlapped++;
      expect({ round, leasedTwice: leased.length - new Set(leased).size }).toEqual({ round, leasedTwice: 0 });
      for (const group of ["a", "b", "c"]) {
        const [{ n: running }] = (await raw(stores[0]!, `SELECT count(*) AS n FROM {jobs} WHERE queue = '${queue}' AND group_key = '${group}' AND state = 'active'`)) as [{ n: number }];
        expect(Number(running)).toBeLessThanOrEqual(LIMIT);
      }
    }
    report.push(`group limit overlapped ${overlapped}/${ROUNDS}, most running in a group ${maxSeen}`);
    expect(overlapped).toBeGreaterThan(0);
  }, 120_000);

  it("a claim racing a settings change (group limit and aging) sees the old or the new settings, never a mix; the audit entry has the right before and after", async () => {
    const [setup, changer, claimer] = views();
    const outcomes: Record<string, number> = {};
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `changing-${round}`;
      await setup!.updateQueue(queue, { groupConcurrency: 1 }, T);
      // a is served first and has a job running (at its limit of 1); then b is served and done.
      await setup!.insertJob(makeJob({ queue, group: "a" }));
      await claim(setup!, queue);
      const b = makeJob({ queue, group: "b" });
      await setup!.insertJob(b);
      const bLease = (await claim(setup!, queue))!;
      expect(bLease.job.id).toBe(b.id);
      await setup!.completeJob(b.id, bLease.job.leaseToken!, null, T);
      // Waiting: in each group an old low-priority job (aged under the new settings) and a fresh high-priority one.
      const jobs: Record<string, Job> = {
        "a-old": makeJob({ queue, group: "a", priority: -5, runAt: T - 2 * MINUTE }),
        "a-new": makeJob({ queue, group: "a", priority: 5 }),
        "b-old": makeJob({ queue, group: "b", priority: -5, runAt: T - 2 * MINUTE }),
        "b-high": makeJob({ queue, group: "b", priority: 5 }),
      };
      for (const j of Object.values(jobs)) await setup!.insertJob(j);
      // Old settings (a at its limit, no aging): b-high. New (limit 2, aging): a-old. The mixes
      // would give a-new (limit 2 without aging) or b-old (limit 1 with aging).
      const entry: AuditInput = { actor: { kind: "library", tokenId: null, requestId: null }, action: "queue.update", targetId: queue, at: T };
      const [change, claimed] = await Promise.all([
        timed(() => changer!.updateQueue(queue, { groupConcurrency: 2, agingMs: MINUTE }, T, entry)),
        timed(() => claim(claimer!, queue)),
      ]);
      if (overlapping([change, claimed])) overlapped++;
      const got = Object.entries(jobs).find(([, j]) => j.id === claimed.value?.job.id)?.[0] ?? "none";
      outcomes[got] = (outcomes[got] ?? 0) + 1;
      expect({ round, got: ["b-high", "a-old"].includes(got) ? "old or new" : got }).toEqual({ round, got: "old or new" });
      const audited = (await setup!.listAudit({ limit: 100 })).items.filter((e) => e.targetId === queue && e.changes?.agingMs);
      expect(audited.map((e) => e.changes)).toEqual([{ groupConcurrency: { from: 1, to: 2 }, agingMs: { from: null, to: MINUTE } }]);
    }
    report.push(`settings change overlapped ${overlapped}/${ROUNDS}, claims saw ${JSON.stringify(outcomes)}`);
    expect(overlapped).toBeGreaterThan(0);
  }, 120_000);

  it("claims racing a release, retries and a lease expiry of aged jobs: no job is leased twice or lost", async () => {
    const [setup, releaser, retrier, reaper, failer, ...claimers] = views();
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const queue = `aged-${round}`;
      const now = T + 10_000;
      await setup!.updateQueue(queue, { agingMs: MINUTE }, T);
      // Four aged jobs, all leased; one dead aged job; and a fresh high-priority one waiting.
      const aged = Array.from({ length: 4 }, () => makeJob({ queue, runAt: T - 2 * MINUTE, createdAt: T - 2 * MINUTE }));
      for (const j of aged) await setup!.insertJob(j);
      const leases: ClaimResult[] = [];
      for (let i = 0; i < 4; i++) leases.push((await claim(setup!, queue, T))!);
      const dead = makeJob({ queue, state: "dead", runAt: T - 2 * MINUTE, attempts: 3, finishedAt: T, lastError: "boom" });
      const fresh = makeJob({ queue, priority: 5, runAt: now });
      for (const j of [dead, fresh]) await setup!.insertJob(j);
      const [released, expired, failed, untouched] = leases.map((l) => l.job);
      const calls = await Promise.all([
        timed(() => releaser!.releaseLease(released!.id, released!.leaseToken!, now)),
        timed(() => retrier!.retryJob(dead.id, now)),
        timed(() => reaper!.expireLease({ id: expired!.id, leaseToken: expired!.leaseToken, leaseExpiresAt: expired!.leaseExpiresAt!, now, error: "lease expired", retryAt: now, event: {} })),
        timed(() => failer!.scheduleRetry(failed!.id, failed!.leaseToken!, "boom", now, now)),
        ...claimers.flatMap((t) => [0, 1].map(() => timed(() => claim(t, queue, now)))),
      ]);
      if (overlapping(calls)) overlapped++;
      for (const c of calls.slice(0, 4)) expect(c.value).toBeDefined(); // each transition happened
      const claimed = calls.slice(4).flatMap((c) => ((c.value as ClaimResult | undefined) ? [(c.value as ClaimResult).job] : []));
      const rows = await raw(stores[0]!, `SELECT id, state, lease_token FROM {jobs} WHERE queue = '${queue}' ORDER BY id`);
      const byId = new Map(rows.map((r) => [String(r.id), r]));
      // Nothing lost: all six jobs are there, each in a state it can be in now.
      expect(rows.length).toBe(6);
      expect({ round, expired: byId.get(expired!.id)!.state, failed: byId.get(failed!.id)!.state, untouched: [byId.get(untouched!.id)!.state, byId.get(untouched!.id)!.lease_token] }).toEqual({
        round,
        expired: "delayed",
        failed: "delayed",
        untouched: ["active", untouched!.leaseToken],
      });
      // Never leased twice: claims got different jobs, each now active with the token of that claim.
      expect({ round, leasedTwice: claimed.length - new Set(claimed.map((j) => j.id)).size }).toEqual({ round, leasedTwice: 0 });
      for (const j of claimed) expect({ round, id: j.id, state: byId.get(j.id)!.state, token: byId.get(j.id)!.lease_token }).toEqual({ round, id: j.id, state: "active", token: j.leaseToken });
      // Only the released, the retried and the fresh job could be claimed, and what wasn't is waiting.
      expect(claimed.every((j) => [released!.id, dead.id, fresh.id].includes(j.id))).toBe(true);
      for (const id of [released!.id, dead.id, fresh.id]) {
        if (!claimed.some((j) => j.id === id)) expect({ round, id, state: byId.get(id)!.state }).toEqual({ round, id, state: "waiting" });
      }
    }
    report.push(`release/retry/expiry vs claims overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThan(0);
  }, 120_000);
});
