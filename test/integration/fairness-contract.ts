// The fairness features every Store must have the same way (docs/fairness.md): turns across job
// groups, per-group concurrency and rate limits, the queue rate limit, priority aging (including
// across queues and for a released job), the settings and their audit entry, and tenant isolation
// for each. Run with describeFairnessContract(spec) from the store test files, so SQLite, PGlite and
// a real PostgreSQL server run the same cases. Time is the `now` each call is given (fake time).
//
// Only one store (connection) per case: what holds with several connections at once is in the
// race tests (fairness-races.test.ts, and the backend-specific files).
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { QuotaExceededError, TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import type { AuditInput, Job } from "../../src/core/types.js";
import type { ClaimResult, QueuePatch, Store, TenantStore } from "../../src/storage/store.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

const MINUTE = 60_000;
const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");

/** An audit entry as a caller would write it. */
const audit = (targetId: string, at = T): AuditInput => ({ actor: { kind: "library", tokenId: null, requestId: null }, action: "queue.update", targetId, at });

export function describeFairnessContract(spec: StoreSpec): void {
  describe(`Fairness contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let store: TenantStore;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      system = h.store;
      store = system.forTenant(DEFAULT_TENANT);
      await system.migrate();
    });
    afterEach(async () => {
      await h.cleanup();
    });

    let n = 0;
    /** One claim of `queues` at `now`, a new lease token each time. */
    const claim = (t: TenantStore, now: number, queues = ["q"]) => t.claimNext({ queues, workerId: "w", leaseToken: `lt-${++n}`, leaseExpiresAt: now + 60 * MINUTE, now });
    /** What a claim leased: the job's payload (its name in these tests), or "none". */
    const label = (r: ClaimResult | undefined) => (r ? String(r.job.payload) : "none");
    /** `count` claims at `now`, their labels. */
    const claims = async (t: TenantStore, count: number, now = T, queues = ["q"]) => {
      const out: string[] = [];
      for (let i = 0; i < count; i++) out.push(label(await claim(t, now, queues)));
      return out;
    };
    /** Jobs in queue q (unless over.queue), each named (payload) as given. */
    const add = async (t: TenantStore, jobs: (Partial<Job> & { name: string })[]) => {
      const made = jobs.map(({ name, ...over }) => makeJob({ queue: "q", payload: name, tenantId: t.tenantId, ...over }));
      await t.insertJobs(made, []);
      return made;
    };
    const tenant = async (id: TenantId) => {
      await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
      return system.forTenant(id);
    };
    const update = (t: TenantStore, patch: QueuePatch, queue = "q") => t.updateQueue(queue, patch, T, audit(queue));

    describe("turns across groups", () => {
      it("a group with 500 waiting jobs doesn't make a group with 3 jobs wait for all of them", async () => {
        await add(store, Array.from({ length: 500 }, (_, i) => ({ name: `big${i}`, group: "big" })));
        await add(store, [0, 1, 2].map((i) => ({ name: `small${i}`, group: "small" })));
        expect(await claims(store, 6)).toEqual(["big0", "small0", "big1", "small1", "big2", "small2"]);
        expect(await claims(store, 2)).toEqual(["big3", "big4"]);
      });

      it("jobs without a group are one more group; priority still applies inside a group", async () => {
        await add(store, [{ name: "a1", group: "a" }, { name: "a2", group: "a", priority: 5 }, { name: "plain" }, { name: "b", group: "b" }]);
        // Nobody served yet: the best job first (a2), then the groups not served yet in job order.
        expect(await claims(store, 5)).toEqual(["a2", "plain", "b", "a1", "none"]);
      });

      it("a flow job with a group is claimed in its group's turn", async () => {
        await add(store, [0, 1, 2].map((i) => ({ name: `big${i}`, group: "big" })));
        const flowJob = makeJob({ queue: "q", payload: "flow", group: "small", flowId: "f1", flowKey: "only" });
        await store.insertFlow({ id: "f1", jobs: [flowJob], dependencies: [], events: [] });
        expect(await claims(store, 4)).toEqual(["big0", "flow", "big1", "big2"]);
      });

      it("a claim of several queues takes the best job across them; the grouped queue keeps its turns", async () => {
        await add(store, [{ name: "a1", group: "a" }, { name: "a2", group: "a" }, { name: "b1", group: "b" }]);
        await add(store, [{ name: "urgent", queue: "plain", priority: 5 }, { name: "later", queue: "plain" }]);
        expect(await claims(store, 5, T, ["q", "plain"])).toEqual(["urgent", "a1", "b1", "a2", "later"]);
      });

      it("tenant isolation: each tenant's turns are its own, for the same queue and group names", async () => {
        const [acme, bravo] = [await tenant(ACME), await tenant(BRAVO)];
        await add(acme, [{ name: "x1", group: "x" }, { name: "x2", group: "x" }, { name: "y1", group: "y" }]);
        await add(bravo, [{ name: "x1", group: "x" }, { name: "y1", group: "y" }, { name: "y2", group: "y" }]);
        expect(await claims(acme, 1)).toEqual(["x1"]);
        expect(await claims(bravo, 1)).toEqual(["x1"]); // x was served in acme, not in bravo
        expect(await claims(acme, 2)).toEqual(["y1", "x2"]);
        expect(await claims(bravo, 2)).toEqual(["y1", "y2"]);
      });
    });

    describe("per-group limits", () => {
      it("a group at its concurrency limit doesn't hold up another group", async () => {
        await update(store, { groupConcurrency: 1 });
        await add(store, ["a", "a", "b", "b", "c", "c"].map((group, i) => ({ name: `${group}${i % 2}`, group })));
        const leases: ClaimResult[] = [];
        for (let i = 0; i < 3; i++) leases.push((await claim(store, T))!);
        expect(leases.map(label)).toEqual(["a0", "b0", "c0"]);
        expect(await claims(store, 1)).toEqual(["none"]); // all three at 1
        const b = leases[1]!.job;
        await store.completeJob(b.id, b.leaseToken!, null, T);
        // a was served longest ago but is at its limit: b, which has room again, goes instead.
        expect(await claims(store, 2)).toEqual(["b1", "none"]);
      });

      it("a group rate limit is a bucket per group, refilled with time", async () => {
        await update(store, { groupRateLimitMax: 1, groupRateLimitIntervalMs: MINUTE });
        await add(store, [{ name: "a0", group: "a" }, { name: "a1", group: "a" }, { name: "a2", group: "a" }, { name: "b0", group: "b" }, { name: "b1", group: "b" }]);
        expect(await claims(store, 3, T)).toEqual(["a0", "b0", "none"]);
        expect(await claims(store, 1, T + MINUTE / 2)).toEqual(["none"]); // half a token each
        expect(await claims(store, 3, T + MINUTE)).toEqual(["a1", "b1", "none"]);
      });

      it("jobs without a group are held to the queue's own limits only", async () => {
        await update(store, { groupConcurrency: 1, groupRateLimitMax: 1, groupRateLimitIntervalMs: MINUTE });
        await add(store, [{ name: "n0" }, { name: "n1" }, { name: "n2" }, { name: "a0", group: "a" }, { name: "a1", group: "a" }]);
        expect(await claims(store, 5)).toEqual(["n0", "a0", "n1", "n2", "none"]);
      });

      it("lists a queue's groups a page at a time, with counts, limits reached and when each was last served", async () => {
        await update(store, { groupConcurrency: 1, groupRateLimitMax: 1, groupRateLimitIntervalMs: MINUTE });
        await add(store, [{ name: "a0", group: "a" }, { name: "a1", group: "a" }, { name: "b0", group: "b" }, { name: "none" }]);
        await claim(store, T + 10);
        expect(await store.listGroups("q", { now: T + 10 })).toEqual({
          items: [
            { group: "a", waiting: 1, running: 1, atConcurrencyLimit: true, atRateLimit: true, lastServedAt: T + 10 },
            { group: "b", waiting: 1, running: 0, atConcurrencyLimit: false, atRateLimit: false, lastServedAt: null },
          ],
          nextCursor: null,
        });
        const first = await store.listGroups("q", { now: T + 10, limit: 1 });
        expect([first.items.map((g) => g.group), first.nextCursor]).toEqual([["a"], "a"]);
        const second = await store.listGroups("q", { now: T + 10, limit: 1, after: "a" });
        expect([second.items.map((g) => g.group), second.nextCursor]).toEqual([["b"], null]);
        expect((await store.listGroups("q", { now: T + 10 + MINUTE })).items[0]).toMatchObject({ atRateLimit: false });
      });

      it("tenant isolation: limits, buckets and the group listing are each tenant's own", async () => {
        const [acme, bravo] = [await tenant(ACME), await tenant(BRAVO)];
        for (const t of [acme, bravo]) {
          await update(t, { groupConcurrency: 1, groupRateLimitMax: 1, groupRateLimitIntervalMs: MINUTE });
          await add(t, [{ name: "a0", group: "a" }, { name: "a1", group: "a" }]);
        }
        expect(await claims(acme, 2)).toEqual(["a0", "none"]);
        expect(await claims(bravo, 2)).toEqual(["a0", "none"]);
        expect((await acme.listGroups("q", { now: T })).items).toMatchObject([{ group: "a", waiting: 1, running: 1, atConcurrencyLimit: true, atRateLimit: true }]);
        await update(bravo, { groupConcurrency: 0, groupRateLimitMax: 0 });
        expect(await claims(bravo, 1)).toEqual(["a1"]);
        expect(await claims(acme, 1)).toEqual(["none"]);
      });
    });

    describe("queue rate limit", () => {
      it("a claim takes one token; the bucket refills with time, and a clock behind it adds nothing", async () => {
        await update(store, { rateLimitMax: 2, rateLimitIntervalMs: 1000 });
        await add(store, [0, 1, 2, 3, 4].map((i) => ({ name: `j${i}` })));
        expect(await claims(store, 3, T)).toEqual(["j0", "j1", "none"]);
        expect(await claims(store, 1, T + 499)).toEqual(["none"]); // 0.998 tokens
        expect(await claims(store, 1, T + 500)).toEqual(["j2"]);
        expect(await claims(store, 1, T + 100)).toEqual(["none"]); // behind the bucket: no refill, and it stays at T + 500
        expect(await claims(store, 1, T + 1000)).toEqual(["j3"]);
      });

      it("a throttled queue doesn't block the others in the claim, and a claim that leases nothing takes no token", async () => {
        await update(store, { rateLimitMax: 1, rateLimitIntervalMs: MINUTE }, "a");
        expect(await claims(store, 1, T, ["a"])).toEqual(["none"]); // empty
        await add(store, [{ name: "b-urgent", queue: "b", priority: 10 }, { name: "a0", queue: "a" }, { name: "a1", queue: "a" }]);
        expect(await claims(store, 3, T, ["a", "b"])).toEqual(["b-urgent", "a0", "none"]);
      });

      it("a new limit keeps the tokens left (no fresh burst); removing the limit lifts it", async () => {
        await update(store, { rateLimitMax: 2, rateLimitIntervalMs: MINUTE });
        await add(store, [0, 1, 2, 3, 4, 5].map((i) => ({ name: `j${i}` })));
        expect(await claims(store, 2)).toEqual(["j0", "j1"]);
        await update(store, { rateLimitMax: 10 });
        expect(await claims(store, 1)).toEqual(["none"]);
        expect(await claims(store, 2, T + 6000)).toEqual(["j2", "none"]); // 10 a minute: one token in 6 s
        await update(store, { rateLimitMax: 0, rateLimitIntervalMs: 0 });
        expect(await claims(store, 2, T + 6000)).toEqual(["j3", "j4"]);
      });

      it("tenant isolation: each tenant has its own bucket for a queue of the same name", async () => {
        const [acme, bravo] = [await tenant(ACME), await tenant(BRAVO)];
        for (const t of [acme, bravo]) {
          await update(t, { rateLimitMax: 1, rateLimitIntervalMs: MINUTE });
          await add(t, [{ name: "j0" }, { name: "j1" }]);
        }
        expect(await claims(acme, 2)).toEqual(["j0", "none"]);
        expect(await claims(bravo, 2)).toEqual(["j0", "none"]);
      });
    });

    describe("priority aging", () => {
      it("a low-priority job is claimed once it has been ready for agingMs while high-priority jobs keep arriving, and not before", async () => {
        await update(store, { agingMs: MINUTE });
        await add(store, [{ name: "low", priority: -5 }]);
        const seen: string[] = [];
        for (let i = 0; i < 6; i++) {
          const now = T + i * 10_000;
          await add(store, [{ name: `high${i}`, priority: 5, runAt: now, createdAt: now }]);
          seen.push(label(await claim(store, now))); // T .. T + 50 s: not aged yet
        }
        expect(seen).toEqual(["high0", "high1", "high2", "high3", "high4", "high5"]);
        await add(store, [{ name: "high6", priority: 5, runAt: T + MINUTE, createdAt: T + MINUTE }]);
        expect(await claims(store, 2, T + MINUTE)).toEqual(["low", "high6"]); // ready for a minute
      });

      it("aged jobs go oldest first; the others keep the priority order", async () => {
        await update(store, { agingMs: MINUTE });
        await add(store, [
          { name: "old-low", priority: -5 },
          { name: "later-lower", priority: -10, runAt: T + 1000 },
          { name: "fresh-mid", priority: 1, runAt: T + MINUTE + 1000 },
          { name: "fresh-high", priority: 5, runAt: T + MINUTE + 1000 },
        ]);
        expect(await claims(store, 4, T + MINUTE + 1000)).toEqual(["old-low", "later-lower", "fresh-high", "fresh-mid"]);
      });

      it("a queue without aging keeps strict priority, however long a job has waited", async () => {
        await add(store, [{ name: "low", priority: -5 }, { name: "high", priority: 5, runAt: T + 24 * 60 * MINUTE }]);
        expect(await claims(store, 2, T + 24 * 60 * MINUTE)).toEqual(["high", "low"]);
      });

      it("in a grouped queue, an aged job still waits for its group's turn and its group's limits", async () => {
        await update(store, { agingMs: MINUTE, groupConcurrency: 1 });
        const at = T + MINUTE;
        await add(store, [
          { name: "a-low", priority: -5, group: "a" },
          { name: "a-high", priority: 5, group: "a", runAt: at },
          { name: "b-1", group: "b", runAt: at },
          { name: "b-2", group: "b", runAt: at },
        ]);
        const first = (await claim(store, at))!;
        expect(label(first)).toBe("a-low"); // a's turn (its best job, a-high, is first), and a offers its aged job
        expect(await claims(store, 2, at)).toEqual(["b-1", "none"]); // a is at its limit, then b is too
        await store.completeJob(first.job.id, first.job.leaseToken!, null, at);
        expect(await claims(store, 1, at)).toEqual(["a-high"]);
      });

      it("across queues: an aged job comes before another queue's fresher, higher-priority job; aged ones oldest first", async () => {
        await update(store, { agingMs: MINUTE }, "slow");
        await update(store, { agingMs: MINUTE }, "other");
        await add(store, [
          { name: "slow-old", queue: "slow", priority: -5 },
          { name: "other-older", queue: "other", priority: -9, runAt: T - 1 },
          { name: "fast-1", queue: "fast", priority: 5, runAt: T + MINUTE / 2 },
          { name: "fast-2", queue: "fast", priority: 5, runAt: T + MINUTE },
        ]);
        const queues = ["fast", "slow", "other"];
        expect(await claims(store, 1, T + MINUTE / 2, queues)).toEqual(["fast-1"]); // T + 30 s: nothing aged yet
        expect(await claims(store, 3, T + MINUTE, queues)).toEqual(["other-older", "slow-old", "fast-2"]);
      });

      it("a released job doesn't come back aged: the time it was leased doesn't count as waiting", async () => {
        await update(store, { agingMs: MINUTE });
        await add(store, [{ name: "low", priority: -5 }]);
        const lease = (await claim(store, T + 40_000))!; // ready for 40 s
        await store.releaseLease(lease.job.id, lease.job.leaseToken!, T + 70_000); // leased for 30 s
        expect((await store.getJob(lease.job.id))!.runAt).toBe(T + 30_000);
        await add(store, [{ name: "high-1", priority: 5, runAt: T + 70_000 }]);
        expect(await claims(store, 1, T + 70_000)).toEqual(["high-1"]); // it has waited 40 s, not 70
        await add(store, [{ name: "high-2", priority: 5, runAt: T + 90_000 }]);
        expect(await claims(store, 1, T + 90_000)).toEqual(["low"]); // now 60 s
      });

      it("without aging, a released job keeps its place exactly", async () => {
        await add(store, [{ name: "j" }]);
        const lease = (await claim(store, T + 40_000))!;
        await store.releaseLease(lease.job.id, lease.job.leaseToken!, T + 70_000);
        expect((await store.getJob(lease.job.id))!.runAt).toBe(T);
      });

      it("the worked example of docs/fairness.md: u1, b1, a2, nothing, then a1", async () => {
        const at = (hh: number, mm: number) => Date.UTC(2026, 0, 5, hh, mm);
        await update(store, { groupConcurrency: 1, agingMs: 10 * MINUTE });
        // acme was served at 11:58; bravo and the jobs without a group never were.
        await add(store, [{ name: "a0", group: "acme", runAt: at(11, 50) }]);
        const a0 = (await claim(store, at(11, 58)))!;
        await store.completeJob(a0.job.id, a0.job.leaseToken!, null, at(11, 59));
        await add(store, [
          { name: "a1", group: "acme", priority: 5, runAt: at(12, 0) },
          { name: "a2", group: "acme", priority: 0, runAt: at(11, 45) },
          { name: "b1", group: "bravo", priority: 0, runAt: at(11, 59) },
          { name: "u1", priority: 9, runAt: at(12, 0) },
        ]);
        const leases: ClaimResult[] = [];
        for (let i = 0; i < 4; i++) {
          const c = await claim(store, at(12, 0));
          if (c) leases.push(c);
        }
        expect(leases.map(label)).toEqual(["u1", "b1", "a2"]); // and the fourth claim took nothing
        const a2 = leases[2]!.job;
        await store.completeJob(a2.id, a2.leaseToken!, null, at(12, 1));
        expect(await claims(store, 1, at(12, 1))).toEqual(["a1"]);
      });

      it("tenant isolation: one tenant's aging doesn't change another's order on the same queue name", async () => {
        const [acme, bravo] = [await tenant(ACME), await tenant(BRAVO)];
        await update(acme, { agingMs: MINUTE });
        for (const t of [acme, bravo]) await add(t, [{ name: "old-low", priority: -5 }, { name: "new-high", priority: 5, runAt: T + MINUTE }]);
        expect(await claims(acme, 1, T + MINUTE)).toEqual(["old-low"]);
        expect(await claims(bravo, 1, T + MINUTE)).toEqual(["new-high"]);
      });
    });

    describe("settings, audit, quotas and suspension", () => {
      it("the fairness settings are checked, read back only when set, and a queue.update entry shows old and new values", async () => {
        const plain = await update(store, { concurrency: 1 });
        expect(["groupConcurrency", "groupRateLimitMax", "groupRateLimitIntervalMs", "agingMs"].filter((k) => k in plain.after)).toEqual([]);
        const set = await update(store, { groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: 1000, agingMs: MINUTE });
        expect(set.after).toMatchObject({ groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: 1000, agingMs: MINUTE });
        expect(await store.getQueue("q")).toEqual(set.after);
        const cleared = await update(store, { groupConcurrency: 0, agingMs: 0 });
        expect(["groupConcurrency", "agingMs"].filter((k) => k in cleared.after)).toEqual([]);
        for (const patch of [{ groupRateLimitIntervalMs: 0 }, { groupConcurrency: -1 }, { agingMs: 1.5 }] as QueuePatch[]) {
          await expect(update(store, patch)).rejects.toThrow(ValidationError);
        }
        const entries = (await store.listAudit({ limit: 10 })).items.reverse();
        expect(entries.map((e) => e.changes)).toEqual([
          { concurrency: { from: 0, to: 1 } },
          { groupConcurrency: { from: null, to: 2 }, groupRateLimitMax: { from: null, to: 5 }, groupRateLimitIntervalMs: { from: null, to: 1000 }, agingMs: { from: null, to: MINUTE } },
          { groupConcurrency: { from: 2, to: null }, agingMs: { from: MINUTE, to: null } },
        ]);
      });

      it("a grouped job counts toward the unfinished-job quota like any other job", async () => {
        const acme = await tenant(ACME);
        await system.updateTenant(ACME, { quotas: { maxUnfinishedJobs: 2 } }, T);
        await add(acme, [{ name: "a", group: "a" }, { name: "plain" }]);
        await expect(add(acme, [{ name: "b", group: "b" }])).rejects.toThrow(QuotaExceededError);
        expect((await acme.countJobs("q")).waiting).toBe(2);
      });

      it("a suspended tenant's group listing, settings changes and claims are refused", async () => {
        const acme = await tenant(ACME);
        await update(acme, { groupConcurrency: 1 });
        await add(acme, [{ name: "a", group: "a" }]);
        await system.updateTenant(ACME, { status: "suspended" }, T);
        await expect(acme.listGroups("q", { now: T })).rejects.toThrow(TenantUnavailableError);
        await expect(update(acme, { agingMs: MINUTE })).rejects.toThrow(TenantUnavailableError);
        await expect(claim(acme, T)).rejects.toThrow(TenantUnavailableError);
        await system.updateTenant(ACME, { status: "active" }, T);
        expect(await acme.getQueue("q")).toMatchObject({ groupConcurrency: 1 });
        expect("agingMs" in (await acme.getQueue("q"))!).toBe(false);
      });
    });
  });
}
