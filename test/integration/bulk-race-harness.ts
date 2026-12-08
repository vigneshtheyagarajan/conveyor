// What the bulk action races share (bulk-races.test.ts, bulk-lock-order.test.ts): processes on a
// real PostgreSQL server, each a PostgresStore with its own pool, whose transactions wait a random
// 0-2 ms before every statement (see postgres-races.test.ts), and the checks every round makes.
import { afterAll, beforeAll, expect } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { LIBRARY_ACTOR, UNFINISHED_STATES, type AuditAction, type BulkAction, type Job } from "../../src/core/types.js";
import { sqlState, type Db, type Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { testSchema } from "../pg-schemas.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

export { T } from "./store-contract.js";
export const ROUNDS = Number(process.env.CONVEYOR_RACE_ROUNDS ?? 30);
/** Rounds in which the competing calls must have overlapped, at least. */
export const MIN_OVERLAPPING = Math.ceil(ROUNDS / 5);

/** Every statement in a transaction waits a random 0-maxMs first. */
export function jittered(db: Db, maxMs = 2): Db {
  const wait = () => new Promise((r) => setTimeout(r, Math.random() * maxMs));
  const slow = (tx: Queryable): Queryable => ({
    query: async (sql, params) => (await wait(), tx.query(sql, params)),
    exec: async (sql) => (await wait(), tx.exec(sql)),
  });
  return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
}

export async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; start: number; end: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, start, end: performance.now() };
}
export const overlapping = (calls: { start: number; end: number }[]) => {
  const latestStart = Math.max(...calls.map((c) => c.start));
  return calls.every((c) => c.end > latestStart);
};
export const audit = (action: BulkAction) => ({ actor: LIBRARY_ACTOR, action: `jobs.bulk_${action}` as AuditAction, targetId: `race-${action}`, at: T });
export const active = (over: Partial<Job> = {}) => makeJob({ state: "active", leaseToken: `lease-${Math.random().toString(36).slice(2)}`, leaseExpiresAt: T + 60_000, workerId: "w", attempts: 1, startedAt: T, ...over });
export const dead = (over: Partial<Job> = {}) => makeJob({ state: "dead", finishedAt: T, attempts: 3, lastError: "boom", ...over });
export const view = (s: PostgresStore): TenantStore => s.forTenant(DEFAULT_TENANT);
export const conveyorOf = (s: PostgresStore) => new Conveyor({ store: s, clock: new ManualClock(T + 10) });

/** A job as a single action could leave it: its lease and times agree with its state. */
export function expectConsistent(job: Job, context: unknown) {
  const leased = job.state === "active";
  const finished = ["completed", "dead", "cancelled"].includes(job.state);
  expect({ context, id: job.id, state: job.state, lease: job.leaseToken !== null, finished: job.finishedAt !== null }).toEqual({ context, id: job.id, state: job.state, lease: leased, finished });
}

/** Registers the hooks of a race file (a connection for checks, cleanup, the report) and returns its helpers. */
export function bulkRaceHarness(name: string) {
  const h = {
    admin: undefined as unknown as Db,
    schemas: [] as string[],
    open: [] as PostgresStore[],
    report: [] as string[],
    /** Transactions PostgreSQL aborted and the store ran again, by SQLSTATE (40P01 deadlock, 40001 serialization). */
    aborted: {} as Record<string, number>,
    deadlocks: () => h.aborted["40P01"] ?? 0,

    /** `count` stores ("processes") on a new schema, migrated. */
    async processes(count: number): Promise<PostgresStore[]> {
      const schema = testSchema("bulk");
      h.schemas.push(schema);
      const stores: PostgresStore[] = [];
      for (let i = 0; i < count; i++) {
        const db = await connectPg(TEST_DATABASE_URL!, { poolSize: 3, onRetry: (err) => (h.aborted[sqlState(err) ?? "?"] = (h.aborted[sqlState(err) ?? "?"] ?? 0) + 1) });
        stores.push(new PostgresStore({ db: jittered(db), schema }));
      }
      await stores[0]!.migrate();
      h.open.push(...stores);
      return stores;
    },

    /** Insert jobs with an "enqueued" history row each. */
    async insert(s: PostgresStore, jobs: Job[]): Promise<Job[]> {
      await view(s).insertJobs(jobs, jobs.map((j) => ({ jobId: j.id, type: "enqueued", data: null, at: T })));
      return jobs;
    },

    /** A job's history types after setup (its "enqueued" row left out), [] once it is deleted. */
    history: async (s: PostgresStore, id: string) => (await view(s).listJobEvents(id)).map((e) => e.type).filter((t) => t !== "enqueued"),

    /** Usage counts exactly the rows: unfinished jobs. */
    async expectUsageExact(s: PostgresStore, context: unknown) {
      const raw = Number((await h.admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${s.schema}".jobs WHERE state = ANY($1::text[])`, [UNFINISHED_STATES])).rows[0]!.n);
      expect({ context, unfinished: (await view(s).usage(T)).unfinishedJobs }).toEqual({ context, unfinished: raw });
    },
  };
  beforeAll(async () => {
    h.admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });
  afterAll(async () => {
    for (const s of h.open) await s.close();
    for (const s of h.schemas) await h.admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await h.admin.close();
    console.log(`[${name}] ${h.report.join(" | ")} | aborted and run again: ${JSON.stringify(h.aborted)}`);
  });
  return h;
}
