// Retention under real concurrency (docs/retention.md): cleanup passes, restores, replays and
// purges at the same moment, from two stores of one database (two processes). On SQLite their
// transactions take turns for the write lock; on a PostgreSQL server (CONVEYOR_TEST_DATABASE_URL;
// scripts/pg-dev.sh prints one) they really run at once, a pool each. The single-connection cases
// of the same behaviour are in the retention contract (retention-contract.ts).
import { expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { ConflictError } from "../../src/core/errors.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Job, PurgeOptions, PurgeResult } from "../../src/core/types.js";
import { METRICS } from "../../src/metrics/fold.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { connectPostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { RetentionDefaults, Store, TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";
import { purgeChanged } from "../../src/storage/shared.js";

const SEC = 1000;
const DEFAULTS: RetentionDefaults = { completedMaxAgeMs: 10 * SEC, cancelledMaxAgeMs: 10 * SEC, deadMaxAgeMs: 0 };
const finished = (queue: string, state: "completed" | "cancelled" | "dead", ago: number, over: Partial<Job> = {}) =>
  makeJob({ queue, state, finishedAt: T - ago, lastError: state === "dead" ? "boom" : null, ...over });
/** A dead job of `queue`, dead since `ago` ms before T, with a line of history. */
async function dead(store: TenantStore, queue: string, ago: number, over: Partial<Job> = {}): Promise<Job> {
  const job = makeJob({ queue, state: "dead", attempts: 3, maxAttempts: 3, lastError: "boom", finishedAt: T - ago, ...over });
  await store.insertJob(job);
  await store.appendJobEvent(job.id, "failed", { error: job.lastError }, T - ago);
  return job;
}
/** A tenant's stored samples of `metric`, by their labels. */
const samples = async (system: Store, name: string) =>
  Object.fromEntries((await system.forTenant(DEFAULT_TENANT).listMetricSamples()).filter((s) => s.name === name).map((s) => [s.labels, s.value]));
/** Every id in a queue's archive. */
async function archivedIn(view: TenantStore, queue: string): Promise<Job[]> {
  const out: Job[] = [];
  for (let cursor: string | undefined; ; ) {
    const page = await view.listArchivedJobs(queue, { limit: 500, cursor });
    out.push(...page.items.map((a) => a.job));
    if (!page.nextCursor) return out;
    cursor = page.nextCursor;
  }
}
/** The details of the default tenant's entries of `action`. */
const details = async (system: Store, action: Parameters<Store["listAudit"]>[0]["action"]) =>
  (await system.listAudit({ tenantId: DEFAULT_TENANT, action, limit: 500 })).items.map(
    (e) => e.details as { archived: Record<string, number>; deleted: Record<string, number>; replayed: number },
  );

/** Two stores on one database, as two processes have. */
const concurrent: { name: string; open(): Promise<{ stores: [Store, Store]; close(): Promise<void> }> }[] = [
  {
    name: "SQLite (two connections to one file)",
    async open() {
      const tmp = tempDir();
      const stores: [Store, Store] = [new SqliteStore(tmp.file()), new SqliteStore(tmp.file())];
      return { stores, close: async () => (await Promise.all(stores.map((s) => s.close())), tmp.cleanup()) };
    },
  },
  ...(TEST_DATABASE_URL
    ? [
        {
          name: "PostgreSQL server (two pools on one schema)",
          async open() {
            const schema = testSchema("rr");
            const stores: [Store, Store] = [
              await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 4 }),
              await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 4 }),
            ];
            return {
              stores,
              close: async () => {
                await (stores[0] as unknown as { db: { exec(sql: string): Promise<void> } }).db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
                await Promise.all(stores.map((s) => s.close()));
              },
            };
          },
        },
      ]
    : []),
];

/** Two Conveyors (a process each) on the stores, at T. */
async function conveyorsOn(stores: [Store, Store]): Promise<[Conveyor, Conveyor]> {
  const cs = stores.map((s) => new Conveyor({ store: s, clock: new ManualClock(T), config: { retentionMs: 10 * SEC } })) as [Conveyor, Conveyor];
  await cs[0].init();
  await cs[1].init();
  return cs;
}

for (const c of concurrent) {
  it(`two cleanups at once delete each job once, and keep what they must: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      await stores[0].migrate();
      const view = stores[0].forTenant(DEFAULT_TENANT);
      await view.updateQueueRetention("dlq", { deadMaxAgeMs: SEC, deadMaxCount: 5, archive: true }, T);
      const expired = [
        ...Array.from({ length: 40 }, (_, i) => makeJob({ queue: `q${i % 4}`, state: "completed", finishedAt: T - 20 * SEC - i })),
        ...Array.from({ length: 20 }, (_, i) => makeJob({ queue: "dlq", state: "dead", finishedAt: T - 2 * SEC - i })),
      ];
      const kept = [makeJob({ queue: "q0", state: "completed", finishedAt: T }), makeJob({ queue: "q1", state: "dead", finishedAt: T - 99 * SEC })];
      await view.insertJobs([...expired, ...kept], []);
      const parent = expired[0]!;
      await view.insertJobs([makeJob({ queue: "kids", state: "blocked", id: "kid" })], [], [{ childId: "kid", parentId: parent.id, onFailure: "fail" }]);

      const counts: number[] = [];
      let archived = 0;
      for (let round = 0; round < 20; round++) {
        const res = await Promise.all(stores.map((s) => s.deleteExpiredJobs(T, DEFAULTS, 7)));
        for (const r of res) expect(r.deleted).toBeLessThanOrEqual(7);
        counts.push(...res.map((r) => r.deleted));
        archived += res.reduce((n, r) => n + r.archived, 0);
        if (res.every((r) => r.deleted === 0)) break;
      }
      // Everything past its limits but the parent of the blocked kid, each counted by one pass.
      expect(counts.reduce((a, b) => a + b, 0)).toBe(expired.length - 1);
      const remaining = await view.listJobs({ limit: 500 });
      expect(remaining.items.map((j) => j.id).sort()).toEqual([parent.id, ...kept.map((j) => j.id), "kid"].sort());
      // The dead queue archives: each of its 20 jobs is in the archive once, none is also live.
      expect(archived).toBe(20);
      const inArchive = (await view.listArchivedJobs("dlq", { limit: 500 })).items.map((a) => a.job.id);
      expect(inArchive.sort()).toEqual(expired.filter((j) => j.queue === "dlq").map((j) => j.id).sort());
    } finally {
      await close();
    }
  });

  it(`two replays at once replay each job once: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      const conveyors = stores.map((s) => new Conveyor({ store: s, clock: new ManualClock(T) }));
      await conveyors[0]!.init();
      await conveyors[1]!.init();
      const view = stores[0].forTenant(DEFAULT_TENANT);
      const jobs: Job[] = [];
      for (let i = 0; i < 40; i++) jobs.push(await dead(view, "q", (100 - i) * SEC));
      /** Replay the queue to the end, five jobs a call. */
      const drain = async (cv: Conveyor) => {
        const ids: string[] = [];
        let cursor: string | undefined;
        for (;;) {
          const r = await cv.replayDeadJobs("q", { max: 5, cursor });
          if (r.dryRun) throw new Error("unreachable");
          ids.push(...r.replayed);
          if (r.cursor === null) return ids;
          cursor = r.cursor;
        }
      };
      const [a, b] = await Promise.all(conveyors.map(drain));
      expect(a!.filter((id) => b!.includes(id))).toEqual([]);
      expect([...a!, ...b!].sort()).toEqual(jobs.map((j) => j.id).sort());
      expect((await view.countJobs("q")).waiting).toBe(40);
      for (const j of jobs) expect((await view.listJobEvents(j.id)).filter((e) => e.type === "retried")).toHaveLength(1);
    } finally {
      await close();
    }
  });

  it(`two purges at once: each job deleted and counted once; the same confirmed count twice is refused once: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      const conveyors = stores.map((s) => new Conveyor({ store: s, clock: new ManualClock(T) }));
      await conveyors[0]!.init();
      await conveyors[1]!.init();
      const view = stores[0].forTenant(DEFAULT_TENANT);
      for (let i = 0; i < 40; i++) await dead(view, "q", (100 - i) * SEC, { lastError: i % 2 ? "alpha" : "beta" });
      /** A dry run, then the confirmed purge (one transaction); what it deleted. */
      const drain = async (cv: Conveyor, filter: PurgeOptions) => {
        const dry: PurgeResult = await cv.purgeDeadJobs("q", filter);
        return (await cv.purgeDeadJobs("q", { ...filter, confirm: dry.matched })).deleted;
      };
      expect(await Promise.all([drain(conveyors[0]!, { errorContains: "alpha" }), drain(conveyors[1]!, { errorContains: "beta" })])).toEqual([20, 20]);
      expect((await view.countJobs("q")).dead).toBe(0);

      // Both confirm the same 10 at the same moment: one deletes them, the other's count is stale.
      for (let i = 0; i < 10; i++) await dead(view, "q", SEC, { lastError: "gamma" });
      const both = await Promise.allSettled(conveyors.map((cv) => cv.purgeDeadJobs("q", { confirm: 10 })));
      expect(both.filter((x) => x.status === "fulfilled").map((x) => (x as PromiseFulfilledResult<PurgeResult>).value.deleted)).toEqual([10]);
      expect(both.filter((x) => x.status === "rejected").map((x) => ((x as PromiseRejectedResult).reason as Error).message)).toEqual([expect.stringContaining("0 match now, not the 10 confirmed")]);
      expect((await view.countJobs("q")).dead).toBe(0);
    } finally {
      await close();
    }
  });

  it(`a cleanup pass and restores at the same moment keep the summary and the gauge right: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      const conveyors = stores.map((s) => new Conveyor({ store: s, clock: new ManualClock(T), config: { retentionMs: 10 * SEC } }));
      await conveyors[0]!.init();
      await conveyors[1]!.init();
      const view = stores[0].forTenant(DEFAULT_TENANT);
      await view.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC }, T);
      for (let i = 0; i < 6; i++) await view.insertJob(finished("q", "completed", 50 * SEC - i));
      await stores[0].deleteExpiredJobs(T, DEFAULTS, 100); // six archived, to restore
      const toRestore = (await view.listArchivedJobs("q", {})).items.map((a) => a.job.id);
      for (let i = 0; i < 30; i++) await view.insertJob(finished("q", "completed", 40 * SEC - i)); // for the pass
      const [pass] = await Promise.all([
        stores[0].deleteExpiredJobs(T, DEFAULTS, 100),
        ...toRestore.map((id, i) => conveyors[i % 2 ? 0 : 1]!.restoreArchivedJob(id)),
      ]);
      expect(pass).toEqual({ deleted: 30, archived: 30 });
      const summaries = (await stores[0].listAudit({ tenantId: DEFAULT_TENANT, action: "retention.cleanup" })).items.map((e) => (e.details as { archived: { completed: number } }).archived.completed);
      expect(summaries.sort()).toEqual([30, 6].sort());
      expect((await stores[0].listAudit({ tenantId: DEFAULT_TENANT, action: "job.restore" })).items.map((e) => e.targetId).sort()).toEqual([...toRestore].sort());
      const gauge = await samples(stores[0], METRICS.archiveSize.name);
      expect(gauge).toEqual({ 'state="completed"': 30 });
      expect((await conveyors[0]!.retentionUsage("q"))[0]!.archived).toBe(30);
    } finally {
      await close();
    }
  });

  it(`two cleanup passes at once on one queue: no job archived twice or lost, and the summaries add up: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      await conveyorsOn(stores);
      const view = stores[0].forTenant(DEFAULT_TENANT);
      await view.updateQueueRetention("q", { archive: true, completedMaxAgeMs: SEC, deadMaxAgeMs: SEC, cancelledMaxAgeMs: 0, cancelledMaxCount: 10 }, T);
      const states = ["completed", "dead", "cancelled"] as const;
      const jobs = Array.from({ length: 300 }, (_, i) => finished("q", states[i % 3]!, 50 * SEC + i));
      await view.insertJobs(jobs, []);
      for (let round = 0; round < 60; round++) {
        const res = await Promise.all(stores.map((s) => s.deleteExpiredJobs(T, DEFAULTS, 25)));
        if (res.every((r) => r.deleted === 0)) break;
      }
      const live = (await view.listJobs({ queue: "q", limit: 500 })).items.map((j) => j.id);
      const archived = await archivedIn(view, "q");
      // Each job in exactly one place; only the ten newest cancelled ones (the count limit) live.
      expect(live.filter((id) => archived.some((a) => a.id === id))).toEqual([]);
      expect([...live, ...archived.map((a) => a.id)].sort()).toEqual(jobs.map((j) => j.id).sort());
      expect(live).toHaveLength(10);
      // The passes' summaries add up to what the archive holds, state by state, and so does the gauge.
      const byState = (xs: { state: string }[]) => Object.fromEntries(states.map((s) => [s, xs.filter((x) => x.state === s).length]));
      const summed = { completed: 0, dead: 0, cancelled: 0 } as Record<string, number>;
      for (const d of await details(stores[0], "retention.cleanup")) {
        for (const s of states) summed[s]! += d.archived[s]!;
        expect(Object.values(d.deleted).reduce((a, b) => a + b, 0)).toBe(0);
      }
      expect(summed).toEqual(byState(archived));
      expect(await samples(stores[0], METRICS.archiveSize.name)).toEqual(
        Object.fromEntries(Object.entries(byState(archived)).filter(([, n]) => n > 0).map(([s, n]) => [`state="${s}"`, n])),
      );
    } finally {
      await close();
    }
  });

  it(`cleanup racing restores and replays of the same jobs: every job ends up live or archived, once: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      const [c0, c1] = await conveyorsOn(stores);
      const view = stores[0].forTenant(DEFAULT_TENANT);
      await view.updateQueueRetention("q", { archive: true, deadMaxAgeMs: SEC }, T);
      const archivedFirst: Job[] = [];
      for (let i = 0; i < 30; i++) archivedFirst.push(await dead(view, "q", 100 * SEC + i));
      while ((await stores[0].deleteExpiredJobs(T, DEFAULTS, 100)).deleted > 0);
      expect(await archivedIn(view, "q")).toHaveLength(30);
      const due: Job[] = [];
      for (let i = 0; i < 40; i++) due.push(await dead(view, "q", 50 * SEC + i)); // past their age: cleanup wants them, and replays name them
      const ids = due.map((j) => j.id);
      await Promise.all([
        (async () => {
          for (let k = 0; k < 4; k++) await Promise.all(stores.map((s) => s.deleteExpiredJobs(T, DEFAULTS, 10)));
        })(),
        c0.replayDeadJobs("q", { jobIds: ids, max: 40 }),
        c1.replayDeadJobs("q", { jobIds: [...ids].reverse(), max: 40 }),
        ...archivedFirst.map((j, i) => (i % 2 ? c0 : c1).restoreArchivedJob(j.id)),
      ]);
      const live = new Map((await view.listJobs({ queue: "q", limit: 500 })).items.map((j) => [j.id, j]));
      const archived = new Set((await archivedIn(view, "q")).map((j) => j.id));
      for (const j of [...archivedFirst, ...due]) expect(Number(live.has(j.id)) + Number(archived.has(j.id)), j.id).toBe(1);
      // Restored jobs are live (and fresh: no pass took them again); a due job is replayed (live,
      // waiting) or archived (dead), never both, never lost.
      for (const j of archivedFirst) expect(live.get(j.id)?.state).toBe("dead");
      const replayedLive = due.filter((j) => live.has(j.id));
      for (const j of replayedLive) expect(live.get(j.id)!.state).toBe("waiting");
      // The trail adds up: replay entries count the replayed, restore entries the restored, and
      // the summaries (after the first 30) the archived ones; the gauge is the archive.
      const replayed = (await details(stores[0], "job.replay")).reduce((n, d) => n + d.replayed, 0);
      expect(replayed).toBe(replayedLive.length);
      expect((await details(stores[0], "job.restore")).length).toBe(30);
      const summarized = (await details(stores[0], "retention.cleanup")).reduce((n, d) => n + d.archived.dead!, 0);
      expect(summarized - 30).toBe(archived.size);
      expect(await samples(stores[0], METRICS.archiveSize.name)).toEqual(archived.size > 0 ? { 'state="dead"': archived.size } : { 'state="dead"': 0 });
    } finally {
      await close();
    }
  });

  it(`a purge racing cleanup: the confirmed count is honoured, or the call fails saying so; every job accounted for: ${c.name}`, async () => {
    const { stores, close } = await c.open();
    try {
      const [c0] = await conveyorsOn(stores);
      const view = stores[0].forTenant(DEFAULT_TENANT);
      for (let round = 0; round < 3; round++) {
        const queue = `p${round}`;
        await view.updateQueueRetention(queue, { archive: true, deadMaxAgeMs: SEC }, T);
        for (let i = 0; i < 250; i++) await dead(view, queue, 50 * SEC + i);
        const { matched } = await c0.purgeDeadJobs(queue);
        expect(matched).toBe(250);
        const [purge] = await Promise.allSettled([
          c0.purgeDeadJobs(queue, { confirm: matched }),
          (async () => {
            for (let k = 0; k < 6; k++) await stores[1].deleteExpiredJobs(T, DEFAULTS, 30);
          })(),
        ]);
        const live = (await view.countJobs(queue)).dead;
        const archived = (await archivedIn(view, queue)).length;
        const purged = (await stores[0].listAudit({ tenantId: DEFAULT_TENANT, action: "job.purge", limit: 500 })).items
          .filter((e) => e.targetId === queue)
          .reduce((n, e) => n + ((e.details as { deleted: number }).deleted ?? 0), 0);
        // Nothing lost, nothing counted twice: every job is live, archived, or in a purge entry.
        expect(live + archived + purged).toBe(250);
        // All or nothing: a purge that returns deleted exactly what was confirmed; one that was
        // interfered with says so and deleted nothing.
        if (purge.status === "fulfilled") {
          expect(purge.value).toMatchObject({ deleted: matched });
          expect(purged).toBe(matched);
        } else {
          expect(purge.reason).toBeInstanceOf(ConflictError);
          expect((purge.reason as Error).message).toMatch(/^purge refused: /);
          expect(purged).toBe(0);
        }
      }
    } finally {
      await close();
    }
  });
}

// A row someone else holds (a replay, a retry, a long transaction) is skipped by a cleanup pass,
// not waited for: the pass finishes, and a later one takes it. PostgreSQL only: on SQLite a
// transaction holds the whole database. The pass's store has a statement timeout, so a pass that
// waited for the lock fails here instead of hanging.
it.runIf(TEST_DATABASE_URL)("a cleanup pass skips a job another transaction holds, and a later pass takes it: PostgreSQL server", async () => {
  const schema = testSchema("rs");
  const passes = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 2, statementTimeoutMs: 3000 });
  const holder = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 2 });
  try {
    await passes.migrate();
    const view = passes.forTenant(DEFAULT_TENANT);
    const jobs = Array.from({ length: 5 }, (_, i) => finished("q", "completed", 50 * SEC + i));
    await view.insertJobs(jobs, []);
    const held = jobs[2]!;
    const holderDb = (holder as unknown as { db: Db }).db;
    let during: unknown;
    await holderDb.transaction(async (tx) => {
      await tx.query(`SELECT id FROM "${schema}".jobs WHERE id = $1 FOR UPDATE`, [held.id]);
      during = await passes.deleteExpiredJobs(T, DEFAULTS, 100);
    });
    expect(during).toEqual({ deleted: 4, archived: 0 });
    expect((await view.listJobs({ queue: "q", limit: 10 })).items.map((j) => j.id)).toEqual([held.id]);
    expect(await passes.deleteExpiredJobs(T, DEFAULTS, 100)).toEqual({ deleted: 1, archived: 0 });
  } finally {
    await (holder as unknown as { db: Db }).db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await passes.close();
    await holder.close();
  }
});

// A confirmed purge whose jobs another transaction holds (a replay, a retry) deletes none of them
// and says why, rather than fewer than it confirmed. PostgreSQL only (SQLite's write lock makes it
// impossible there); the held row is skipped by the purge's lock, and the purge then refuses.
it.runIf(TEST_DATABASE_URL)("a confirmed purge refuses, deleting nothing, when another transaction holds one of its jobs: PostgreSQL server", async () => {
  const schema = testSchema("rp2");
  const purges = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 2, statementTimeoutMs: 3000 });
  const holder = await connectPostgresStore(TEST_DATABASE_URL!, { schema, poolSize: 2 });
  try {
    const [conveyor] = await conveyorsOn([purges, holder]);
    const view = purges.forTenant(DEFAULT_TENANT);
    const jobs: Job[] = [];
    for (let i = 0; i < 5; i++) jobs.push(await dead(view, "q", 50 * SEC + i));
    const holderDb = (holder as unknown as { db: Db }).db;
    let refused: unknown;
    await holderDb.transaction(async (tx) => {
      await tx.query(`SELECT id FROM "${schema}".jobs WHERE id = $1 FOR UPDATE`, [jobs[3]!.id]);
      refused = await conveyor.purgeDeadJobs("q", { confirm: 5 }).catch((e: unknown) => e);
    });
    expect(refused).toBeInstanceOf(ConflictError);
    expect((refused as Error).message).toBe(purgeChanged(5, 4));
    expect((await view.countJobs("q")).dead).toBe(5);
    expect((await purges.listAudit({ tenantId: DEFAULT_TENANT, action: "job.purge" })).items).toEqual([]);
    expect(await conveyor.purgeDeadJobs("q", { confirm: 5 })).toMatchObject({ deleted: 5 });
  } finally {
    await (holder as unknown as { db: Db }).db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await purges.close();
    await holder.close();
  }
});
