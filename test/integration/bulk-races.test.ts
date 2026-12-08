// Bulk actions racing the rest of the system, between connections on a real PostgreSQL server
// (CONVEYOR_TEST_DATABASE_URL; scripts/pg-dev.sh starts one). See docs/tags.md, "Bulk actions".
//
// As in postgres-races.test.ts: each "process" is a PostgresStore with its own pool, the competing
// calls of a round start together, and every statement inside their transactions first waits a
// random 0-2 ms, so that a missing lock or check shows. Each test counts the rounds in which the
// calls really overlapped, and fails if they didn't often enough to mean anything. Every round
// works on jobs of its own (a tag and a queue of its own).
//
// Where a test must tell a stale decision from a fresh one, the bulk action is run as its two
// store steps: bulkCandidates first (so what it matched is known), then applyBulk at the same
// moment as the others. A bulk change that lands after another actor changed the job is then a
// stale decision, and shows in the job's history (or in the other actor's result). Tests of two
// bulk calls run them whole, through Conveyor.bulk.
//
// What every round checks: no job is acted on twice; none from a stale decision; the counts add
// up exactly (changed + what the others did = the jobs); every job ends in a state a single action
// could have left it in; usage counts exactly the rows; unique keys and quotas hold.
//
// Deadlocks and serialization failures are counted (PostgreSQL aborts one side, and the store runs
// its transaction again): none may happen.
import { describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import { UNFINISHED_STATES, type BulkAction, type BulkFilter, type Job } from "../../src/core/types.js";
import type { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { BulkApplyResult } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { active, audit, bulkRaceHarness, conveyorOf, dead, expectConsistent, MIN_OVERLAPPING, overlapping, ROUNDS, T, timed, view } from "./bulk-race-harness.js";
import { makeJob } from "./store-contract.js";

/** Jobs per round. */
const N = 8;

describe.runIf(TEST_DATABASE_URL)(`bulk actions racing the rest of the system on a PostgreSQL server (${ROUNDS} rounds each)`, () => {
  const h = bulkRaceHarness("bulk races");
  const { processes, insert, history, expectUsageExact, report } = h;

  it("a bulk cancel while workers claim jobs of the same filter: a job claimed after it was matched is never cancelled; each job is claimed or cancelled, once", async () => {
    const [setup, bulk, w1, w2] = await processes(4);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const q = `claim-${round}`;
      const jobs = await insert(setup!, Array.from({ length: N }, (_, i) => makeJob({ queue: q, tags: [`r${round}`], uniqueKey: i === 0 ? `key-${round}` : null })));
      const found = await view(bulk!).bulkCandidates("cancel", { tags: [`r${round}`] }, undefined, 100);
      expect(found.jobs).toHaveLength(N);
      const claimer = (s: PostgresStore, w: string) => async () => {
        const got: string[] = [];
        for (let i = 0; i < N / 2; i++) {
          const r = await view(s).claimNext({ queues: [q], workerId: w, leaseToken: `${w}-${round}-${i}`, leaseExpiresAt: T + 60_000, now: T + 1 });
          if (r) got.push(r.job.id);
        }
        return got;
      };
      const calls = await Promise.all([
        timed(() => view(bulk!).applyBulk({ action: "cancel", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("cancel") })),
        timed(claimer(w1!, "w1")),
        timed(claimer(w2!, "w2")),
        // The unique key's holder is cancelled or claimed: an enqueue of the key gets it back while it is unfinished.
        timed(() => view(w2!).insertJobs([makeJob({ queue: q, uniqueKey: `key-${round}` })], [])),
      ]);
      if (overlapping(calls.slice(0, 3))) overlapped++;
      const res = calls[0].value as BulkApplyResult;
      const all = [...calls[1].value, ...calls[2].value];
      expect(new Set(all).size, `round ${round}: a job claimed twice`).toBe(all.length);
      // (The enqueued job, if it is new, may be claimed too: it is not the batch's.)
      const claimed = all.filter((id) => jobs.some((j) => j.id === id));
      const ctx = { round, res: { changed: res.changed, skipped: res.skipped.changed }, claimed: claimed.length };
      const hist = await Promise.all(jobs.map((j) => history(setup!, j.id)));
      for (const [i, h] of hist.entries()) {
        // Matched while waiting: cancelled while still waiting, or claimed (and then left alone).
        expect({ ...ctx, job: i, h }).toEqual({ ...ctx, job: i, h: claimed.includes(jobs[i]!.id) ? ["claimed"] : ["cancelled"] });
        expectConsistent((await view(setup!).getJob(jobs[i]!.id))!, ctx);
      }
      expect(res.changed + claimed.length, JSON.stringify(ctx)).toBe(N);
      expect(res.skipped.changed, JSON.stringify(ctx)).toBe(claimed.length);
      // The key: at most one unfinished holder, and the enqueue got the holder of the moment.
      const holders = (await view(setup!).listJobs({ limit: 500 })).items.filter((j) => j.uniqueKey === `key-${round}` && UNFINISHED_STATES.includes(j.state));
      expect(holders.length, JSON.stringify(ctx)).toBeLessThanOrEqual(1);
      const got = calls[3].value.jobs[0]!;
      expect([jobs[0]!.id, ...holders.map((h) => h.id)], JSON.stringify(ctx)).toContain(got.id);
      await expectUsageExact(setup!, ctx);
    }
    report.push(`cancel vs claims overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it("a bulk cancel while the lease holders complete or fail jobs of the batch: each job is finished once, by one of them; the loser changes nothing", async () => {
    const [setup, bulk, w1, w2] = await processes(4);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const jobs = await insert(setup!, Array.from({ length: N }, () => active({ tags: [`r${round}`], maxAttempts: 3 })));
      const found = await view(bulk!).bulkCandidates("cancel", { tags: [`r${round}`] }, undefined, 100);
      // Each job's worker completes it, fails it with a retry, or fails it for good.
      const finish = (s: PostgresStore, half: Job[]) => async () =>
        Promise.all(
          half.map((j, i) => {
            const v = view(s);
            if (i % 3 === 0) return v.completeJob(j.id, j.leaseToken!, { ok: true }, T + 3).then((r) => (r ? "completed" : null));
            if (i % 3 === 1) return v.scheduleRetry(j.id, j.leaseToken!, "again", T + 100, T + 3).then((r) => (r ? "retry_scheduled" : null));
            return v.markDead(j.id, j.leaseToken!, "gave up", T + 3).then((r) => (r ? "dead" : null));
          }),
        );
      const calls = await Promise.all([
        timed(() => view(bulk!).applyBulk({ action: "cancel", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("cancel") })),
        timed(finish(w1!, jobs.slice(0, N / 2))),
        timed(finish(w2!, jobs.slice(N / 2))),
      ]);
      if (overlapping(calls)) overlapped++;
      const res = calls[0].value as BulkApplyResult;
      const workers = [...calls[1].value, ...calls[2].value];
      const ctx = { round, changed: res.changed, workers };
      for (const [i, j] of jobs.entries()) {
        const h = await history(setup!, j.id);
        // One of them, once: the worker (its call went through) or the bulk (the worker's call found the lease gone).
        expect({ ...ctx, job: i, h }).toEqual({ ...ctx, job: i, h: workers[i] ? [workers[i]] : ["cancelled"] });
        expectConsistent((await view(setup!).getJob(j.id))!, ctx);
      }
      expect(res.changed + workers.filter(Boolean).length, JSON.stringify(ctx)).toBe(N);
      await expectUsageExact(setup!, ctx);
    }
    report.push(`cancel vs completions overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  describe("a bulk action while single actions change jobs of the batch", () => {
    it("bulk cancel vs single cancels: each job cancelled once, by one of them", async () => {
      const [setup, bulk, other] = await processes(3);
      let overlapped = 0;
      for (let round = 0; round < ROUNDS; round++) {
        const jobs = await insert(setup!, Array.from({ length: N }, (_, i) => makeJob({ tags: [`r${round}`], uniqueKey: `k-${round}-${i}` })));
        const found = await view(bulk!).bulkCandidates("cancel", { tags: [`r${round}`] }, undefined, 100);
        const calls = await Promise.all([
          timed(() => view(bulk!).applyBulk({ action: "cancel", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("cancel") })),
          timed(() => Promise.all(jobs.map((j) => view(other!).cancelJob(j.id, T + 3)))),
        ]);
        if (overlapping(calls)) overlapped++;
        const singles = calls[1].value.filter(Boolean).length;
        const ctx = { round, changed: calls[0].value.changed, singles };
        for (const j of jobs) expect({ ...ctx, h: await history(setup!, j.id) }).toEqual({ ...ctx, h: ["cancelled"] });
        expect(calls[0].value.changed + singles, JSON.stringify(ctx)).toBe(N);
        expect(calls[0].value.skipped.changed, JSON.stringify(ctx)).toBe(singles);
        // Every key freed once: a new job takes each.
        const again = await view(setup!).insertJobs(jobs.map((j) => makeJob({ uniqueKey: j.uniqueKey })), []);
        expect(again.jobs.every((j, i) => j.id !== jobs[i]!.id), JSON.stringify(ctx)).toBe(true);
        await expectUsageExact(setup!, ctx);
      }
      report.push(`cancel vs cancels overlapped ${overlapped}/${ROUNDS}`);
      expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    }, 300_000);

    it("bulk retry vs single retries, with a unique key also being enqueued: each job retried once; a key never held twice", async () => {
      const [setup, bulk, other] = await processes(3);
      let overlapped = 0;
      for (let round = 0; round < ROUNDS; round++) {
        const jobs = await insert(setup!, Array.from({ length: N }, (_, i) => dead({ tags: [`r${round}`], uniqueKey: i < 2 ? `k-${round}-${i}` : null })));
        const found = await view(bulk!).bulkCandidates("retry", { tags: [`r${round}`] }, undefined, 100);
        const calls = await Promise.all([
          timed(() => view(bulk!).applyBulk({ action: "retry", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("retry") })),
          timed(() => Promise.all(jobs.map((j) => view(other!).retryJob(j.id, T + 3).catch((e: Error) => e.message)))),
          timed(() => view(other!).insertJobs([makeJob({ uniqueKey: `k-${round}-0` })], [])),
        ]);
        if (overlapping(calls.slice(0, 2))) overlapped++;
        const res = calls[0].value;
        const singles = calls[1].value;
        const newHolder = calls[2].value.jobs[0]!;
        const ctx = { round, changed: res.changed, skipped: res.skipped, singles: singles.map((s) => (typeof s === "string" ? s : s ? "retried" : null)) };
        const retriedBySingle = singles.filter((s) => s && typeof s !== "string").length;
        // The job whose key the enqueue may have taken first: refused by both (the key is held), or retried by one.
        const keyTaken = newHolder.id !== jobs[0]!.id;
        for (const [i, j] of jobs.entries()) {
          const h = await history(setup!, j.id);
          expect({ ...ctx, job: i, h }).toEqual({ ...ctx, job: i, h: i === 0 && keyTaken && h.length === 0 ? [] : ["retried"] });
          expectConsistent((await view(setup!).getJob(j.id))!, ctx);
        }
        const retried = (await Promise.all(jobs.map((j) => history(setup!, j.id)))).filter((h) => h.length > 0).length;
        expect(res.changed + retriedBySingle, JSON.stringify(ctx)).toBe(retried);
        const holders = (await view(setup!).listJobs({ limit: 500 })).items.filter((j) => j.uniqueKey === `k-${round}-0` && UNFINISHED_STATES.includes(j.state));
        expect(holders.map((h) => h.id), JSON.stringify(ctx)).toEqual([newHolder.id]);
        await expectUsageExact(setup!, ctx);
      }
      report.push(`retry vs retries overlapped ${overlapped}/${ROUNDS}`);
      expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    }, 300_000);

    it("bulk delete vs single retries: a job is deleted or retried, never deleted after it was retried", async () => {
      const [setup, bulk, other] = await processes(3);
      let overlapped = 0;
      for (let round = 0; round < ROUNDS; round++) {
        const jobs = await insert(setup!, Array.from({ length: N }, () => dead({ tags: [`r${round}`] })));
        const found = await view(bulk!).bulkCandidates("delete", { tags: [`r${round}`] }, undefined, 100);
        const calls = await Promise.all([
          timed(() => view(bulk!).applyBulk({ action: "delete", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("delete") })),
          timed(() => Promise.all(jobs.map((j) => view(other!).retryJob(j.id, T + 3)))),
        ]);
        if (overlapping(calls)) overlapped++;
        const res = calls[0].value;
        const retried = calls[1].value.map(Boolean);
        const ctx = { round, changed: res.changed, retried };
        for (const [i, j] of jobs.entries()) {
          const now = await view(setup!).getJob(j.id);
          // Retried (and kept, waiting), or deleted (and the retry found nothing): never both.
          expect({ ...ctx, job: i, state: now?.state ?? "deleted", h: await history(setup!, j.id) }).toEqual({
            ...ctx,
            job: i,
            state: retried[i] ? "waiting" : "deleted",
            h: retried[i] ? ["retried"] : [],
          });
        }
        expect(res.changed + retried.filter(Boolean).length, JSON.stringify(ctx)).toBe(N);
        await expectUsageExact(setup!, ctx);
      }
      report.push(`delete vs retries overlapped ${overlapped}/${ROUNDS}`);
      expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
    }, 300_000);

    it("bulk delete vs a dependent being enqueued on a job of the batch: the job is kept for it, or the enqueue is refused", async () => {
      const [setup, bulk, other] = await processes(3);
      let overlapped = 0;
      // Jobs kept for a dependent inserted first, and jobs deleted before their dependent came: both must happen.
      const outcomes = { kept: 0, deleted: 0 };
      for (let round = 0; round < ROUNDS; round++) {
        const jobs = await insert(setup!, Array.from({ length: N }, () => makeJob({ state: "completed", finishedAt: T, tags: [`r${round}`] })));
        const found = await view(bulk!).bulkCandidates("delete", { tags: [`r${round}`] }, undefined, 100);
        const kids = jobs.map(() => makeJob({ state: "blocked" }));
        // The batch starts up to 8 ms late: otherwise it sweeps (locks) its jobs before any insert gets to them.
        const late = Math.random() * 8;
        const calls = await Promise.all([
          new Promise((r) => setTimeout(r, late)).then(() =>
            timed(() => view(bulk!).applyBulk({ action: "delete", filter: { tags: [`r${round}`] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit("delete") })),
          ),
          timed(() => Promise.all(kids.map((k, i) => view(other!).insertJobs([k], [], [{ childId: k.id, parentId: jobs[i]!.id, onFailure: "fail" }]).then(() => true, () => false)))),
        ]);
        if (overlapping(calls)) overlapped++;
        const res = calls[0].value;
        const inserted = calls[1].value;
        const ctx = { round, changed: res.changed, skipped: res.skipped, inserted };
        for (const [i, j] of jobs.entries()) {
          // A dependent went in: its dependency is still there (it completed, so the dependent is waiting).
          const parent = await view(setup!).getJob(j.id);
          const kid = await view(setup!).getJob(kids[i]!.id);
          expect({ ...ctx, job: i, parent: parent?.state ?? "deleted", kid: kid?.state ?? "none" }).toEqual({
            ...ctx,
            job: i,
            parent: inserted[i] ? "completed" : "deleted",
            kid: inserted[i] ? "waiting" : "none",
          });
        }
        expect(res.changed, JSON.stringify(ctx)).toBe(inserted.filter((x) => !x).length);
        expect(res.skipped.dependents, JSON.stringify(ctx)).toBe(inserted.filter((x) => x).length);
        outcomes.kept += res.skipped.dependents;
        outcomes.deleted += res.changed;
        await expectUsageExact(setup!, ctx);
      }
      report.push(`delete vs dependents overlapped ${overlapped}/${ROUNDS} (jobs kept ${outcomes.kept}, deleted ${outcomes.deleted})`);
      expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
      expect(outcomes.kept, "no job was kept for a dependent: the race never went that way").toBeGreaterThan(0);
      expect(outcomes.deleted, "no job was deleted before its dependent: the race never went that way").toBeGreaterThan(0);
    }, 300_000);
  });

  it.each<BulkAction>(["cancel", "retry", "delete"])("bulk %s vs the filter's tag being removed from jobs of the batch: a job is never acted on after it lost the tag", async (action) => {
    const [setup, bulk, other] = await processes(3);
    let overlapped = 0;
    const done = { cancel: "cancelled", retry: "retried", delete: "deleted" }[action];
    for (let round = 0; round < ROUNDS; round++) {
      const tag = `r${round}`;
      const make = () => (action === "cancel" ? makeJob({ tags: [tag, "keep"] }) : action === "retry" ? dead({ tags: [tag, "keep"] }) : makeJob({ state: "completed", finishedAt: T, tags: [tag, "keep"] }));
      const jobs = await insert(setup!, Array.from({ length: N }, make));
      const found = await view(bulk!).bulkCandidates(action, { tags: [tag] }, undefined, 100);
      const calls = await Promise.all([
        timed(() => view(bulk!).applyBulk({ action, filter: { tags: [tag] }, candidates: found.jobs, moreMatched: false, cap: 100, now: T + 2, audit: audit(action) })),
        timed(() => Promise.all(jobs.map((j) => view(other!).removeJobTags(j.id, [tag], T + 3)))),
      ]);
      if (overlapping(calls)) overlapped++;
      const res = calls[0].value;
      const untagged = calls[1].value.map((r) => (r === undefined ? "gone" : r.removed.length > 0 ? "removed" : "none"));
      const ctx = { round, changed: res.changed, skipped: res.skipped.changed, untagged };
      let acted = 0;
      for (const [i, j] of jobs.entries()) {
        const h = await history(setup!, j.id);
        const now = await view(setup!).getJob(j.id);
        const actedOn = action === "delete" ? now === undefined : h.includes(done);
        if (actedOn) acted++;
        // Acted on: only while it still had the tag, so before the tag change (which then came after, or found it gone).
        const expected = actedOn ? (action === "delete" ? { h: [], untagged: "gone" } : { h: [done, "tags_changed"], untagged: "removed" }) : { h: ["tags_changed"], untagged: "removed" };
        expect({ ...ctx, job: i, h, untagged: untagged[i] }).toEqual({ ...ctx, job: i, ...expected });
      }
      expect(res.changed, JSON.stringify(ctx)).toBe(acted);
      expect(res.changed + res.skipped.changed, JSON.stringify(ctx)).toBe(N);
      await expectUsageExact(setup!, ctx);
    }
    report.push(`${action} vs tag removal overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  it.each<[BulkAction, BulkFilter, BulkFilter]>([
    ["cancel", { tags: ["T"] }, { tags: ["T"] }],
    ["retry", { tags: ["T"] }, { tags: ["T"] }],
    ["delete", { tags: ["T"] }, { tags: ["T"] }],
    ["cancel", { tags: ["T", "odd"] }, { tags: ["T", "low"], tagMatch: "any" }],
  ])("two bulk %s calls at once (%j and %j): each job acted on once; the counts add up", async (action, f1, f2) => {
    const [setup, a, b] = await processes(3);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const tag = `r${round}`;
      const swap = (f: BulkFilter): BulkFilter => ({ ...f, tags: f.tags!.map((t) => (t === "T" ? tag : `${t}-${round}`)) });
      const jobs = await insert(
        setup!,
        Array.from({ length: N }, (_, i) => {
          const tags = [tag, ...(i % 2 ? [`odd-${round}`] : []), ...(i < N / 2 ? [`low-${round}`] : [])];
          return action === "cancel" ? makeJob({ tags }) : action === "retry" ? dead({ tags }) : makeJob({ state: "completed", finishedAt: T, tags });
        }),
      );
      const calls = await Promise.all([timed(() => conveyorOf(a!).bulk(action, swap(f1))), timed(() => conveyorOf(b!).bulk(action, swap(f2)))]);
      if (overlapping(calls)) overlapped++;
      const [r1, r2] = [calls[0].value, calls[1].value];
      const ctx = { round, changed: [r1.changed, r2.changed], skipped: [r1.skipped.changed, r2.skipped.changed] };
      const done = { cancel: "cancelled", retry: "retried", delete: "deleted" }[action];
      let acted = 0;
      for (const j of jobs) {
        const h = await history(setup!, j.id);
        const now = await view(setup!).getJob(j.id);
        const actedOn = action === "delete" ? now === undefined : h.length > 0;
        if (actedOn) acted++;
        if (now) expectConsistent(now, ctx);
        // Once at most: one history row of the action.
        if (action !== "delete") expect({ ...ctx, h }).toEqual({ ...ctx, h: actedOn ? [done] : [] });
      }
      expect(r1.changed + r2.changed, JSON.stringify(ctx)).toBe(acted);
      const matched = jobs.filter((j, i) => [f1, f2].some((f) => (f.tagMatch === "any" ? f.tags!.some((t) => has(t, i)) : f.tags!.every((t) => has(t, i))))).length;
      expect(acted, JSON.stringify(ctx)).toBe(matched);
      await expectUsageExact(setup!, ctx);
    }
    report.push(`two bulk ${action}s ${JSON.stringify([f1, f2])} overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  // Two bulk retries over the same jobs also take turns on the rows; over jobs of their own, only
  // the tenant's row (the quota lock) keeps them from both taking the last slots.
  it.each(["the same jobs", "jobs of their own"])("bulk retries (over %s), single retries and enqueues racing for a tenant's last job slots: never over the quota; usage exact", async (over) => {
    const [setup, a, b, c] = await processes(4);
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      // A tenant per round: its quota is 3 unfinished jobs, and it has one.
      const tenant = tenantId(`quota${round}-${over === "the same jobs" ? "s" : "d"}`);
      await setup!.insertTenant({ id: tenant, name: tenant, status: "active", createdAt: T, updatedAt: T, quotas: { maxUnfinishedJobs: 3 } });
      const v = (s: PostgresStore) => s.forTenant(tenant);
      // Half tagged "qa", half "qb": the second bulk call takes "qb" (jobs of its own) or "qa" too.
      const jobs = Array.from({ length: N }, (_, i) => dead({ tenantId: tenant, tags: [i % 2 ? "qb" : "qa"] }));
      await v(setup!).insertJobs([...jobs, makeJob({ tenantId: tenant })], []);
      const conv = (s: PostgresStore) => new Conveyor({ store: s, tenant, clock: new ManualClock(T + 10) });
      const calls = await Promise.all([
        timed(() => conv(a!).bulk("retry", { tags: ["qa", "qb"], tagMatch: "any" }).then((r) => r.changed)),
        timed(() => conv(b!).bulk("retry", { tags: over === "the same jobs" ? ["qa", "qb"] : ["qb"], tagMatch: "any" }).then((r) => r.changed)),
        timed(() => Promise.all(jobs.slice(0, 3).map((j) => v(c!).retryJob(j.id, T + 3).then((r) => (r ? 1 : 0), () => 0))).then((x) => x.reduce((s, n) => s + n, 0))),
        timed(() => v(c!).insertJob(makeJob({ tenantId: tenant })).then(() => 1, () => 0)),
      ]);
      if (overlapping(calls.slice(0, 3))) overlapped++;
      const landed = calls.reduce((s, c) => s + c.value, 0);
      const raw = Number((await h.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${setup!.schema}".jobs WHERE tenant_id = $1 AND state = ANY($2::text[])`, [tenant, UNFINISHED_STATES])).rows[0]!.n);
      const ctx = { round, landed: calls.map((c) => c.value) };
      expect({ ...ctx, raw, usage: (await v(setup!).usage(T)).unfinishedJobs }).toEqual({ ...ctx, raw: 3, usage: 3 });
      expect(landed, JSON.stringify(ctx)).toBe(2);
    }
    report.push(`quota race (${over}) overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(MIN_OVERLAPPING);
  }, 300_000);

  /** Whether job i (of a round's N) has tag `t` (the generic names of the two-bulk test). */
  function has(t: string, i: number): boolean {
    if (t === "T") return true;
    if (t === "odd") return i % 2 === 1;
    if (t === "low") return i < N / 2;
    return false;
  }
});
