// The worker registry and label routing, as every Store must provide them. Run it with
// describeWorkerRegistryContract(spec) from a *.test.ts file (see worker-registry.test.ts), against
// every backend: the tests have the same names on each.
//
// - register, heartbeat, drain, list: one statement each, in the tenant's view.
// - stale: a worker whose last heartbeat is more than the timeout ago is marked stale by one
//   conditional UPDATE; a heartbeat and the sweep at once can't both succeed.
// - routing: a job with requiredLabels is claimed only by a worker registered (in the claim's
//   tenant) with all of them, decided in the claim's own statement; a job without goes to anyone,
//   and is stored, read and logged exactly as before labels existed.
// - an injected failure (a trigger raising inside the statement or transaction) leaves nothing
//   behind: no row, no half-changed row, no history, no event.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Maintenance } from "../../src/broker/maintenance.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { QuotaExceededError, TenantUnavailableError, ValidationError } from "../../src/core/errors.js";
import { ManualClock } from "../../src/util/clock.js";
import { tenantId } from "../../src/core/tenant.js";
import type { Job, NewWorker, WorkerRecord } from "../../src/core/types.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { ClaimResult, Store, TenantStore, WorkerSweep } from "../../src/storage/store.js";
import { MAX_LABELS } from "../../src/util/validate.js";
import { GONE_WORKERS_COUNTED, UNROUTABLE_SCAN, WORKER_LABEL_SCAN } from "../../src/storage/shared.js";
import { audit } from "../../scripts/sql-audit.js";
import { raw } from "../raw-sql.js";
import type { StoreHarness, StoreSpec } from "../store-specs.js";
import { makeJob, T } from "./store-contract.js";

/** Make every `op` on `table` fail inside the database when `when` (SQL on NEW) holds. */
async function injectFailure(store: Store, table: string, op: "INSERT" | "UPDATE", when: string): Promise<void> {
  const name = `inject_${table}_${op.toLowerCase()}`;
  if (store instanceof SqliteStore) {
    store.db.exec(`CREATE TRIGGER ${name} BEFORE ${op} ON ${table} WHEN ${when} BEGIN SELECT RAISE(ABORT, 'injected failure'); END`);
  } else if (store instanceof PostgresStore) {
    const s = `"${store.schema}"`;
    await store.db.exec(`
      CREATE FUNCTION ${s}.${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$;
      CREATE TRIGGER ${name} BEFORE ${op} ON ${s}.${table} FOR EACH ROW WHEN (${when}) EXECUTE FUNCTION ${s}.${name}();`);
  } else throw new Error("unknown store");
}

async function removeFailure(store: Store, table: string, op: "INSERT" | "UPDATE"): Promise<void> {
  const name = `inject_${table}_${op.toLowerCase()}`;
  if (store instanceof SqliteStore) store.db.exec(`DROP TRIGGER ${name}`);
  else if (store instanceof PostgresStore) await store.db.exec(`DROP FUNCTION "${store.schema}".${name}() CASCADE`);
}

/** Rows a PostgreSQL plan (EXPLAIN ANALYZE, JSON) read from the workers table: returned or filtered out, every loop. */
function workerRowsRead(plan: unknown): number {
  let total = 0;
  const visit = (node: unknown) => {
    if (Array.isArray(node)) return node.forEach(visit);
    if (node === null || typeof node !== "object") return;
    const n = node as Record<string, unknown>;
    if (n["Relation Name"] === "workers") {
      total += (Number(n["Actual Rows"] ?? 0) + Number(n["Rows Removed by Filter"] ?? 0) + Number(n["Rows Removed by Index Recheck"] ?? 0)) * Number(n["Actual Loops"] ?? 1);
    }
    for (const v of Object.values(n)) if (typeof v === "object") visit(v);
  };
  visit(plan);
  return total;
}

/** Every row a worker call or a claim can touch, as stored, to compare before and after. */
async function dump(store: Store): Promise<unknown> {
  const out: Record<string, unknown> = {};
  for (const [table, key] of [
    ["workers", "tenant_id, id"],
    ["jobs", "id"],
    ["job_events", "id"],
    ["events", "id"],
    ["audit_log", "id"],
  ] as const) {
    out[table] = (await raw(store, `SELECT * FROM {${table}} ORDER BY ${key}`)).map((r) => JSON.parse(JSON.stringify(r, (_k, v) => (typeof v === "bigint" ? Number(v) : v))));
  }
  return out;
}

export function describeWorkerRegistryContract(spec: StoreSpec): void {
  describe(`Worker registry contract: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    let store: TenantStore;
    let tokens = 0;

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

    const register = async (id: string, labels: string[] = [], at = T, view = store) => (await view.registerWorker({ id, labels, queues: ["q"] }, at)).worker;
    /** The registry's calls, as the worker they leave (their events are checked where it matters). */
    const registerAs = async (w: NewWorker, at: number) => (await store.registerWorker(w, at)).worker;
    const drain = async (id: string, now: number, opts?: { deadline?: number | null }) => (await store.drainWorker(id, now, opts))?.worker;
    const resume = async (id: string, now: number) => (await store.resumeWorker(id, now))?.worker;
    /** Mark overdue workers stale (a sweep, with no running job to take back): those it marked. */
    const markStale = async (now: number, timeoutMs: number) => (await store.sweepWorkers({ now, timeoutMs, limit: 1000 })).stale;

    /** Claim from `queues` as `workerId` at `now`. */
    function claim(workerId: string, queues = ["q"], now = T, view = store): Promise<ClaimResult | undefined> {
      return view.claimNext({ queues, workerId, leaseToken: `tok-${++tokens}`, leaseExpiresAt: now + 30_000, now });
    }

    async function insert(...jobs: Job[]): Promise<Job[]> {
      for (const j of jobs) await store.insertJob(j);
      return jobs;
    }

    /** The job's stored required_labels column, as the database has it. */
    async function labelsColumn(id: string): Promise<unknown> {
      return (await raw(system, `SELECT required_labels FROM {jobs} WHERE id = '${id}'`))[0]!.required_labels;
    }

    describe("register", () => {
      it("registers a worker as active, with its labels sorted and de-duplicated and its heartbeat at now", async () => {
        const w = await registerAs({ id: "w1", labels: ["gpu", "arch:arm64", "gpu", "region=eu-1"], queues: ["q", "r", "q"] }, T);
        const expected: WorkerRecord = {
          tenantId: DEFAULT_TENANT,
          id: "w1",
          labels: ["arch:arm64", "gpu", "region=eu-1"],
          queues: ["q", "r"],
          state: "active",
          registeredAt: T,
          lastHeartbeatAt: T,
          stateChangedAt: T,
          drainDeadline: null,
          name: null,
          version: null,
          host: null,
          concurrency: null,
        };
        expect(w).toEqual(expected);
        expect(await store.getWorker("w1")).toEqual(expected);
        expect(await store.getWorker("nobody")).toBeUndefined();
      });

      it("lists the tenant's workers by id, in every state", async () => {
        await register("w-c");
        await register("w-a", ["gpu"]);
        await register("w-b");
        await register("w-d");
        await drain("w-b", T + 1);
        await store.heartbeatWorker("w-a", T + 10_000);
        await store.heartbeatWorker("w-b", T + 10_000);
        await store.heartbeatWorker("w-d", T + 10_000);
        await drain("w-d", T + 10_000);
        // w-c is stale; w-b heard of its drain (a heartbeat since) and runs nothing: it has left;
        // w-d was drained after its last heartbeat: still draining.
        await markStale(T + 10_000, 5_000);
        expect((await store.listWorkers()).map((w) => [w.id, w.state])).toEqual([
          ["w-a", "active"],
          ["w-b", "left"],
          ["w-c", "stale"],
          ["w-d", "draining"],
        ]);
      });

      it("registering again under the same id replaces labels and queues and makes the worker active, even once it was stale", async () => {
        await store.registerWorker({ id: "w1", labels: ["gpu"], queues: ["q"] }, T);
        await markStale(T + 60_000, 1_000);
        expect((await store.getWorker("w1"))?.state).toBe("stale");
        const again = await registerAs({ id: "w1", labels: ["cpu"], queues: ["r"] }, T + 60_001);
        expect(again).toEqual({ tenantId: DEFAULT_TENANT, id: "w1", labels: ["cpu"], queues: ["r"], state: "active", registeredAt: T + 60_001, lastHeartbeatAt: T + 60_001, stateChangedAt: T + 60_001, drainDeadline: null, name: null, version: null, host: null, concurrency: null });
        expect(await store.listWorkers()).toEqual([again]);
        expect(await store.heartbeatWorker("w1", T + 60_002)).toMatchObject({ state: "active", lastHeartbeatAt: T + 60_002 });
      });

      it("refuses an invalid id, label or queue list, storing nothing", async () => {
        const bad: [string, Parameters<TenantStore["registerWorker"]>[0]][] = [
          ["empty id", { id: "", labels: [], queues: ["q"] }],
          ["id too long", { id: "w".repeat(201), labels: [], queues: ["q"] }],
          ["NUL in id", { id: "w\0", labels: [], queues: ["q"] }],
          ["upper case label", { id: "w", labels: ["GPU"], queues: ["q"] }],
          ["label with a space", { id: "w", labels: ["has space"], queues: ["q"] }],
          ["empty label", { id: "w", labels: [""], queues: ["q"] }],
          ["label too long", { id: "w", labels: ["x".repeat(64)], queues: ["q"] }],
          ["not a string", { id: "w", labels: [7 as unknown as string], queues: ["q"] }],
          ["too many labels", { id: "w", labels: Array.from({ length: MAX_LABELS + 1 }, (_, i) => `l${i}`), queues: ["q"] }],
          ["no queues", { id: "w", labels: [], queues: [] }],
          ["bad queue", { id: "w", labels: [], queues: ["no spaces allowed"] }],
        ];
        for (const [what, w] of bad) await expect(store.registerWorker(w, T), what).rejects.toThrow(ValidationError);
        expect(await store.listWorkers()).toEqual([]);
        // The limits themselves are fine.
        await expect(registerAs({ id: "w".repeat(200), labels: Array.from({ length: MAX_LABELS }, (_, i) => `l${i}`), queues: ["q"] }, T)).resolves.toMatchObject({ state: "active" });
      });

      it("the database itself refuses a worker without a tenant, or in a state that doesn't exist", async () => {
        const row = (tenant: string, state: string) =>
          raw(system, `INSERT INTO {workers} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id) VALUES ('raw', '[]', '["q"]', '${state}', 0, 0, 0, '${tenant}')`);
        await expect(row("", "active")).rejects.toThrow();
        await expect(row("default", "sleeping")).rejects.toThrow();
        expect(await raw(system, "SELECT id FROM {workers}")).toEqual([]);
      });
    });

    describe("events, details and listing", () => {
      it("every change of a worker's state records its event and returns it; heartbeats and no-op drains or resumes record none", async () => {
        await system.sequenceEvents(1000);
        const from = await system.lastEventPosition();
        const reg = await store.registerWorker({ id: "w1", labels: ["gpu"], queues: ["q"] }, T);
        await store.heartbeatWorker("w1", T + 1);
        const drained = await store.drainWorker("w1", T + 2, { deadline: T + 50 });
        const again = await store.drainWorker("w1", T + 3);
        const resumed = await store.resumeWorker("w1", T + 4);
        const noop = await store.resumeWorker("w1", T + 5);
        await store.drainWorker("w1", T + 6, { deadline: T + 7 });
        const swept = await sweepAt(T + 8);
        const returned = [reg, drained, again, resumed, noop].flatMap((r) => r!.events).concat(swept.events);
        expect(returned.map((e) => [e.type, "worker" in e ? e.worker.state : null, e.at])).toEqual([
          ["worker.registered", "active", T],
          ["worker.draining", "draining", T + 2],
          ["worker.resumed", "active", T + 4],
          ["worker.left", "left", T + 8],
        ]);
        await system.sequenceEvents(1000);
        const logged = await system.listEvents({ after: from });
        expect(logged.map((e) => e.type)).toEqual(["worker.registered", "worker.draining", "worker.resumed", "worker.draining", "worker.left"]);
        expect(logged[1]).toMatchObject({ jobId: null, queue: null, orderKey: "worker:w1", data: { workerId: "w1", state: "draining", labels: ["gpu"], queues: ["q"], drainDeadline: T + 50 } });
      });

      it("a worker's details are stored as given, and replaced when it registers again", async () => {
        const w = await registerAs({ id: "w1", labels: [], queues: ["q"], name: "render box", version: "2.4.1", host: "node-7", concurrency: 8 }, T);
        expect(w).toMatchObject({ name: "render box", version: "2.4.1", host: "node-7", concurrency: 8 });
        expect(await store.getWorker("w1")).toEqual(w);
        expect(await registerAs({ id: "w1", labels: [], queues: ["q"] }, T + 1)).toMatchObject({ name: null, version: null, host: null, concurrency: null });
        for (const bad of [{ name: "" }, { version: "v".repeat(101) }, { host: "a\nb" }, { concurrency: 0 }, { concurrency: 1.5 }]) {
          await expect(store.registerWorker({ id: "w2", labels: [], queues: ["q"], ...bad }, T), JSON.stringify(bad)).rejects.toThrow(ValidationError);
        }
        expect(await store.getWorker("w2")).toBeUndefined();
      });

      it("findWorkers pages by id and filters by state and label; listWorkerJobs lists what a worker runs", async () => {
        for (const [id, labels] of [["w-a", ["gpu"]], ["w-b", []], ["w-c", ["gpu", "x86"]], ["w-d", ["x86"]]] as const) await register(id, [...labels]);
        await drain("w-c", T + 1);
        const first = await store.findWorkers({ limit: 2 });
        expect(first.items.map((w) => w.id)).toEqual(["w-a", "w-b"]);
        expect((await store.findWorkers({ limit: 2, cursor: first.nextCursor! })).items.map((w) => w.id)).toEqual(["w-c", "w-d"]);
        expect((await store.findWorkers({ label: "gpu" })).items.map((w) => w.id)).toEqual(["w-a", "w-c"]);
        expect((await store.findWorkers({ state: "draining" })).items.map((w) => w.id)).toEqual(["w-c"]);
        expect((await store.findWorkers({ state: "active", label: "x86" })).items.map((w) => w.id)).toEqual(["w-d"]);
        const jobs = await insert(makeJob(), makeJob(), makeJob());
        await claim("w-a");
        await claim("w-a");
        await claim("w-b");
        expect((await store.listWorkerJobs("w-a")).map((j) => j.id)).toEqual([jobs[0]!.id, jobs[1]!.id]);
        expect((await store.listWorkerJobs("w-b")).map((j) => j.id)).toEqual([jobs[2]!.id]);
        expect(await store.listWorkerJobs("w-d")).toEqual([]);
      });

      it("findWorkers with a label looks at a bounded number of workers a call: short pages with a cursor, and every match once", async () => {
        const quoted = system instanceof SqliteStore ? "workers" : `"${(system as PostgresStore).schema}".workers`;
        const n = WORKER_LABEL_SCAN * 2 + 500;
        // Workers without the label, every 700th with it; and two registered ones after them all.
        const rows =
          system instanceof SqliteStore
            ? `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${n})
               INSERT INTO ${quoted} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
               SELECT 'old-' || substr('0000' || i, -4), CASE WHEN i % 700 = 0 THEN '["gpu"]' ELSE '[]' END, '["q"]', 'left', 0, 0, 0, 'default' FROM n`
            : `INSERT INTO ${quoted} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
               SELECT 'old-' || lpad(i::text, 4, '0'), CASE WHEN i % 700 = 0 THEN '["gpu"]' ELSE '[]' END, '["q"]', 'left', 0, 0, 0, 'default' FROM generate_series(1, ${n}) i`;
        if (system instanceof SqliteStore) system.db.exec(rows);
        else await (system as PostgresStore).db.exec(rows);
        await register("w-gpu-1", ["gpu"]);
        await register("w-gpu-2", ["gpu", "x86"]);
        const pages: string[][] = [];
        let cursor: string | undefined;
        do {
          const page = await store.findWorkers({ label: "gpu", limit: 2, ...(cursor ? { cursor } : {}) });
          pages.push(page.items.map((w) => w.id));
          cursor = page.nextCursor ?? undefined;
        } while (cursor && pages.length < 20);
        expect(pages.flat()).toEqual(["old-0700", "old-1400", "old-2100", "w-gpu-1", "w-gpu-2"]);
        // Each call examined at most WORKER_LABEL_SCAN workers: a full page, or the end of a scan.
        expect(pages.map((p) => p.length)).toEqual([1, 1, 2, 1]);
        // After the last worker: nothing more, and no cursor.
        expect(await store.findWorkers({ label: "gpu", cursor: "w-gpu-2" })).toEqual({ items: [], nextCursor: null });
        // Of one state: only the active ones are looked at (through the index of state and id).
        expect(await store.findWorkers({ state: "active", label: "gpu" })).toEqual({ items: [expect.objectContaining({ id: "w-gpu-1" }), expect.objectContaining({ id: "w-gpu-2" })], nextCursor: null });
      });
    });

    describe("heartbeat", () => {
      it("moves the last heartbeat forward, never back, and returns the worker with its state", async () => {
        await register("w1");
        expect(await store.heartbeatWorker("w1", T + 100)).toMatchObject({ id: "w1", state: "active", lastHeartbeatAt: T + 100, registeredAt: T, stateChangedAt: T });
        // A heartbeat stamped earlier (another process's clock) doesn't take it back.
        expect(await store.heartbeatWorker("w1", T + 50)).toMatchObject({ lastHeartbeatAt: T + 100 });
        await drain("w1", T + 200);
        expect(await store.heartbeatWorker("w1", T + 300)).toMatchObject({ state: "draining", lastHeartbeatAt: T + 300, stateChangedAt: T + 200 });
      });

      it("is refused, changing nothing, for a worker that isn't registered or is stale", async () => {
        expect(await store.heartbeatWorker("nobody", T)).toBeUndefined();
        expect(await store.listWorkers()).toEqual([]);
        await register("w1");
        const [stale] = await markStale(T + 10_000, 1_000);
        expect(await store.heartbeatWorker("w1", T + 10_001)).toBeUndefined();
        expect(await store.getWorker("w1")).toEqual(stale);
      });
    });

    it("heartbeat, drain and lookup refuse an id no worker can have (empty, too long, NUL), alike on every backend", async () => {
      await register("w1");
      for (const id of ["", "w".repeat(201), "w1\0"]) {
        await expect(store.heartbeatWorker(id, T + 1), JSON.stringify(id)).rejects.toThrow(ValidationError);
        await expect(drain(id, T + 1), JSON.stringify(id)).rejects.toThrow(ValidationError);
        await expect(store.getWorker(id), JSON.stringify(id)).rejects.toThrow(ValidationError);
      }
      expect(await store.listWorkers()).toMatchObject([{ id: "w1", state: "active", lastHeartbeatAt: T }]);
    });

    describe("drain", () => {
      it("moves an active worker to draining once; draining again keeps the time it started", async () => {
        await register("w1");
        expect(await drain("w1", T + 5)).toMatchObject({ state: "draining", stateChangedAt: T + 5, lastHeartbeatAt: T });
        expect(await drain("w1", T + 9)).toMatchObject({ state: "draining", stateChangedAt: T + 5 });
      });

      it("is refused, changing nothing, for a worker that isn't registered or is stale", async () => {
        expect(await drain("nobody", T)).toBeUndefined();
        await register("w1");
        const [stale] = await markStale(T + 10_000, 1_000);
        expect(await drain("w1", T + 10_001)).toBeUndefined();
        expect(await store.getWorker("w1")).toEqual(stale);
        expect(await store.listWorkers()).toEqual([stale]);
      });
    });

    describe("stale after the timeout", () => {
      it("marks a worker stale only once its last heartbeat is more than the timeout ago", async () => {
        await register("w1");
        await register("w2");
        await store.heartbeatWorker("w2", T + 4_000);
        // Exactly the timeout since w1's heartbeat: not yet.
        expect(await markStale(T + 5_000, 5_000)).toEqual([]);
        expect((await store.getWorker("w1"))?.state).toBe("active");
        // One millisecond more: w1 is stale, w2 (heartbeat 1s later) is not.
        const marked = await markStale(T + 5_001, 5_000);
        expect(marked).toEqual([{ tenantId: DEFAULT_TENANT, id: "w1", labels: [], queues: ["q"], state: "stale", registeredAt: T, lastHeartbeatAt: T, stateChangedAt: T + 5_001, drainDeadline: null, name: null, version: null, host: null, concurrency: null }]);
        expect(await store.getWorker("w1")).toEqual(marked[0]);
        expect((await store.getWorker("w2"))?.state).toBe("active");
        // A worker already stale isn't marked again (its time stays).
        expect((await markStale(T + 9_001, 5_000)).map((w) => w.id)).toEqual(["w2"]);
        expect(await store.getWorker("w1")).toEqual(marked[0]);
      });

      it("marks a draining worker stale too, and returns every one it marked, by id", async () => {
        for (const id of ["w3", "w1", "w2"]) await register(id);
        await drain("w2", T + 1);
        const marked = await markStale(T + 2_000, 1_000);
        expect(marked.map((w) => [w.id, w.state])).toEqual([
          ["w1", "stale"],
          ["w2", "stale"],
          ["w3", "stale"],
        ]);
      });

      it("a heartbeat and the stale sweep at the same moment: exactly one of them wins", async () => {
        const outcomes = new Set<string>();
        for (let i = 0; i < 20; i++) {
          const id = `w-${String(i).padStart(2, "0")}`;
          await register(id);
          const now = T + 10_000;
          // Started in both orders (a backend that runs them one at a time gets both outcomes).
          const beat = () => store.heartbeatWorker(id, now);
          const sweep = () => markStale(now, 5_000);
          let hb: WorkerRecord | undefined;
          let marked: WorkerRecord[];
          if (i % 2 === 0) [hb, marked] = await Promise.all([beat(), sweep()]);
          else [marked, hb] = await Promise.all([sweep(), beat()]);
          const after = await store.getWorker(id);
          if (marked.some((w) => w.id === id)) {
            outcomes.add("stale");
            expect(hb, `round ${i}: the sweep won, so the heartbeat must be refused`).toBeUndefined();
            expect(after).toMatchObject({ state: "stale", lastHeartbeatAt: T });
          } else {
            outcomes.add("heartbeat");
            expect(hb, `round ${i}: the sweep passed it over, so the heartbeat must have counted`).toMatchObject({ state: "active", lastHeartbeatAt: now });
            expect(after).toMatchObject({ state: "active", lastHeartbeatAt: now });
          }
          // Workers of earlier rounds: either stale or heartbeating at `now`; none is swept twice.
          expect(marked.filter((w) => w.id !== id)).toEqual([]);
        }
        expect(outcomes.size).toBeGreaterThan(0);
      });

      it("refuses a timeout that is not a positive integer", async () => {
        await register("w1");
        for (const timeout of [0, -1, 1.5, Number.NaN]) await expect(markStale(T + 10_000, timeout)).rejects.toThrow(ValidationError);
        expect((await store.getWorker("w1"))?.state).toBe("active");
      });
    });

    describe("routing by labels", () => {
      it("a job requiring labels is claimed only by a registered worker that has all of them", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["cuda", "gpu"] }));
        await register("w-gpu", ["gpu"]);
        await register("w-both", ["cuda", "gpu", "x86"]);
        const before = await dump(system);
        expect(await claim("w-gpu")).toBeUndefined();
        expect(await claim("w-unregistered")).toBeUndefined();
        // Passing it over changes nothing: no lease, no attempt, no history, no event.
        expect(await dump(system)).toEqual(before);
        const got = await claim("w-both");
        expect(got?.job).toMatchObject({ id: job!.id, state: "active", workerId: "w-both", attempts: 1, requiredLabels: ["cuda", "gpu"] });
      });

      it("a worker passes over jobs it can't take for the next one it can, in claim order, across queues", async () => {
        const [gpuHigh, plainLow, gpuOther] = await insert(
          makeJob({ queue: "q", priority: 10, requiredLabels: ["gpu"] }),
          makeJob({ queue: "q", priority: 0 }),
          makeJob({ queue: "r", priority: 5, requiredLabels: ["gpu"] }),
        );
        await register("w-cpu", ["cpu"]);
        await register("w-gpu", ["gpu"]);
        expect((await claim("w-cpu", ["q", "r"]))?.job.id).toBe(plainLow!.id);
        expect(await claim("w-cpu", ["q", "r"])).toBeUndefined();
        expect((await claim("w-gpu", ["q", "r"]))?.job.id).toBe(gpuHigh!.id);
        expect((await claim("w-gpu", ["q", "r"]))?.job.id).toBe(gpuOther!.id);
      });

      it("reads the worker's labels at the claim: registering again with other labels changes what it can take next", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["gpu"] }));
        await register("w1", ["cpu"]);
        expect(await claim("w1")).toBeUndefined();
        await register("w1", ["cpu", "gpu"], T + 1);
        expect((await claim("w1"))?.job.id).toBe(job!.id);
      });

      it("a job keeps its labels when it goes back to waiting, and is then again only for workers that have them", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["gpu"] }));
        await register("w-gpu", ["gpu"]);
        const lease = await claim("w-gpu");
        const back = await store.releaseLease(job!.id, lease!.job.leaseToken!, T + 1);
        expect(back?.job).toMatchObject({ state: "waiting", requiredLabels: ["gpu"] });
        expect(await claim("w-plain", ["q"], T + 2)).toBeUndefined();
        expect((await claim("w-gpu", ["q"], T + 2))?.job).toMatchObject({ id: job!.id, attempts: 1 });
      });

      it("reads a worker's labels in the claim's own tenant only", async () => {
        const acme = tenantId("acme");
        const bravo = tenantId("bravo");
        for (const id of [acme, bravo]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const a = system.forTenant(acme);
        const b = system.forTenant(bravo);
        // The same worker id in both tenants: with the label in acme, without it in bravo.
        await register("w-same", ["gpu"], T, a);
        await register("w-same", [], T, b);
        const job = makeJob({ tenantId: bravo, requiredLabels: ["gpu"] });
        await b.insertJob(job);
        expect(await claim("w-same", ["q"], T, b)).toBeUndefined();
        await register("w-same", ["gpu"], T + 1, b);
        expect((await claim("w-same", ["q"], T + 1, b))?.job.id).toBe(job.id);
        expect((await a.getWorker("w-same"))?.labels).toEqual(["gpu"]);
        expect(await a.listWorkers()).toHaveLength(1);
      });

      it("stores required labels as given, and refuses them empty, unsorted, duplicated or invalid, storing nothing", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["a", "b:c", "z=1"] }));
        expect(await store.getJob(job!.id)).toEqual(job);
        expect(await labelsColumn(job!.id)).toBe('["a","b:c","z=1"]');
        const before = await dump(system);
        for (const labels of [[], ["b", "a"], ["a", "a"], ["GPU"], [""]]) {
          await expect(store.insertJob(makeJob({ requiredLabels: labels })), JSON.stringify(labels)).rejects.toThrow(ValidationError);
          await expect(store.insertJobs([makeJob(), makeJob({ requiredLabels: labels })], []), JSON.stringify(labels)).rejects.toThrow(ValidationError);
        }
        // More than a job can hold: the tenant's maxLabelsPerJob (never above MAX_LABELS) refuses it.
        const tooMany = Array.from({ length: MAX_LABELS + 1 }, (_, i) => `l${String(i).padStart(2, "0")}`);
        await expect(store.insertJob(makeJob({ requiredLabels: tooMany }))).rejects.toThrow(new QuotaExceededError("maxLabelsPerJob", MAX_LABELS));
        await expect(store.insertJobs([makeJob(), makeJob({ requiredLabels: tooMany })], [])).rejects.toThrow(QuotaExceededError);
        expect(await dump(system)).toEqual(before);
      });
    });

    describe("no-label jobs go anywhere", () => {
      it("any active or unregistered worker claims a job that requires no labels; a draining or stale one claims nothing", async () => {
        await register("w-labels", ["gpu"]);
        await register("w-none");
        await register("w-draining", ["gpu"]);
        await drain("w-draining", T);
        await register("w-stale");
        await store.heartbeatWorker("w-labels", T + 10_000);
        await store.heartbeatWorker("w-none", T + 10_000);
        await store.heartbeatWorker("w-draining", T + 10_000);
        await markStale(T + 10_000, 1_000);
        expect((await store.getWorker("w-stale"))?.state).toBe("stale");
        for (const worker of ["w-unregistered", "w-labels", "w-none"]) {
          const [job] = await insert(makeJob());
          expect((await claim(worker))?.job, worker).toMatchObject({ id: job!.id, workerId: worker });
        }
        // Only an active worker claims: the claim itself refuses the others (see "claims by workers that aren't active").
        const [left] = await insert(makeJob());
        for (const worker of ["w-draining", "w-stale"]) expect(await claim(worker), worker).toBeUndefined();
        expect(await store.getJob(left!.id)).toEqual(left);
      });

      it("a job without labels is stored, read back and logged exactly as before: NULL, and no requiredLabels key anywhere", async () => {
        const [job] = await insert(makeJob());
        expect("requiredLabels" in job!).toBe(false);
        expect(await labelsColumn(job!.id)).toBeNull();
        const read = await store.getJob(job!.id);
        expect(read).toEqual(job);
        expect(Object.keys(read!)).not.toContain("requiredLabels");
        const claimed = await claim("w-any");
        expect(Object.keys(claimed!.job)).not.toContain("requiredLabels");
        // The event log's job snapshots (what webhooks are sent) have no such key either...
        await system.sequenceEvents(1000);
        const logged = await system.listEvents();
        expect(logged.map((e) => e.type)).toEqual(["job.enqueued", "job.claimed"]);
        for (const e of logged) expect(Object.keys((e.data as { job: object }).job)).not.toContain("requiredLabels");
        // ...while a labelled job's carry its labels.
        await insert(makeJob({ requiredLabels: ["gpu"] }));
        await system.sequenceEvents(1000);
        const labelled = (await system.listEvents()).at(-1)!;
        expect((labelled.data as unknown as { job: Job }).job.requiredLabels).toEqual(["gpu"]);
      });

      it("a claim of a job without labels never reads the worker registry", async () => {
        await register("w1", ["gpu"]);
        // Break the worker's row behind the store's back: reading its labels now fails.
        await raw(system, `UPDATE {workers} SET labels = 'not json' WHERE id = 'w1'`);
        const [plain] = await insert(makeJob());
        expect((await claim("w1"))?.job.id).toBe(plain!.id);
        // The control: a job that does need the registry reads it, and fails on the broken row.
        await insert(makeJob({ requiredLabels: ["gpu"] }));
        await expect(claim("w1")).rejects.toThrow();
      });
    });

    /** A job of its own queue, claimed by `workerId` at `at` (its lease runs 30s from then). */
    async function holding(workerId: string, over: Partial<Job> = {}, at = T, view = store): Promise<ClaimResult> {
      const job = makeJob({ tenantId: view.tenantId, queue: `h-${++tokens}`, ...over });
      await view.insertJob(job);
      const claimed = await claim(workerId, [job.queue], at, view);
      expect(claimed?.job.id).toBe(job.id);
      return claimed!;
    }
    const SWEEP_TIMEOUT = 5_000;
    const sweepAt = (now: number, limit = 100): Promise<WorkerSweep> => store.sweepWorkers({ now, timeoutMs: SWEEP_TIMEOUT, limit });

    describe("claims by workers that aren't active", () => {
      it("a stale worker's claim returns nothing and changes nothing", async () => {
        await register("w1", ["gpu"]);
        await sweepAt(T + SWEEP_TIMEOUT + 1);
        expect((await store.getWorker("w1"))?.state).toBe("stale");
        await insert(makeJob(), makeJob({ requiredLabels: ["gpu"] }));
        const before = await dump(system);
        expect(await claim("w1", ["q"], T + SWEEP_TIMEOUT + 2)).toBeUndefined();
        expect(await dump(system)).toEqual(before);
      });

      it("after it registers again it can claim", async () => {
        await register("w1");
        await sweepAt(T + SWEEP_TIMEOUT + 1);
        const [job] = await insert(makeJob());
        expect(await claim("w1", ["q"], T + SWEEP_TIMEOUT + 2)).toBeUndefined();
        await register("w1", [], T + SWEEP_TIMEOUT + 3);
        expect((await claim("w1", ["q"], T + SWEEP_TIMEOUT + 4))?.job).toMatchObject({ id: job!.id, workerId: "w1", attempts: 1 });
      });

      it("a worker that never registered still claims, while others are stale, draining or left", async () => {
        for (const id of ["w-stale", "w-draining", "w-left"]) await register(id);
        await drain("w-draining", T);
        await drain("w-left", T);
        await store.heartbeatWorker("w-draining", T + SWEEP_TIMEOUT);
        await store.heartbeatWorker("w-left", T + SWEEP_TIMEOUT);
        const res = await sweepAt(T + SWEEP_TIMEOUT + 1);
        expect(res.stale.map((w) => w.id)).toEqual(["w-stale"]);
        // w-draining has no running job either: it leaves too, as w-left does.
        expect(res.left.map((w) => w.id)).toEqual(["w-draining", "w-left"]);
        const jobs = await insert(makeJob(), makeJob());
        expect((await claim("w-never", ["q"], T + SWEEP_TIMEOUT + 2))?.job).toMatchObject({ id: jobs[0]!.id, workerId: "w-never" });
        expect(await store.getWorker("w-never")).toBeUndefined();
        for (const id of ["w-stale", "w-draining", "w-left"]) expect(await claim(id, ["q"], T + SWEEP_TIMEOUT + 2), id).toBeUndefined();
      });
    });

    describe("drain", () => {
      it("drain stops claims: the claim itself refuses a draining worker, and changes nothing", async () => {
        await register("w1");
        await register("w2");
        expect(await drain("w1", T + 1, { deadline: T + 60_000 })).toMatchObject({ state: "draining", stateChangedAt: T + 1, drainDeadline: T + 60_000 });
        const [job] = await insert(makeJob());
        const before = await dump(system);
        expect(await claim("w1", ["q"], T + 2)).toBeUndefined();
        expect(await dump(system)).toEqual(before);
        expect((await claim("w2", ["q"], T + 2))?.job.id).toBe(job!.id);
      });

      it("running jobs finish: a draining worker keeps them, completes them, and leaves once none is left", async () => {
        await register("w1");
        const a = await holding("w1");
        const b = await holding("w1");
        await drain("w1", T + 1, { deadline: T + 60_000 });
        expect(await sweepAt(T + 2)).toMatchObject({ stale: [], left: [], released: [], events: [] });
        expect(await store.heartbeatWorker("w1", T + 3)).toMatchObject({ state: "draining" });
        expect((await store.completeJob(a.job.id, a.job.leaseToken!, "a", T + 4))?.job.state).toBe("completed");
        expect(await sweepAt(T + 5)).toMatchObject({ left: [], released: [] });
        expect(await store.extendLease(b.job.id, b.job.leaseToken!, T + 40_000, T + 6)).toBe(true);
        expect((await store.completeJob(b.job.id, b.job.leaseToken!, "b", T + 7))?.job.state).toBe("completed");
        const res = await sweepAt(T + 8);
        expect(res.left.map((w) => [w.id, w.state, w.stateChangedAt])).toEqual([["w1", "left", T + 8]]);
        expect(res.released).toEqual([]);
        expect(await store.heartbeatWorker("w1", T + 9)).toBeUndefined();
      });

      it("handover after the deadline happens once: like a stale release, with its attempt, one event and one audit entry per job", async () => {
        await register("w1");
        const kept = await holding("w1");
        const last = await holding("w1", { maxAttempts: 1 });
        await drain("w1", T + 1, { deadline: T + 1_000 });
        // At the deadline itself, nothing yet.
        expect(await sweepAt(T + 1_000)).toMatchObject({ left: [], released: [] });
        await system.sequenceEvents(10_000);
        const seen = await system.lastEventPosition();
        const res = await sweepAt(T + 1_001);
        expect(res.left.map((w) => w.id)).toEqual(["w1"]);
        const byId = (x: { job: Job }, y: { job: Job }) => (x.job.id < y.job.id ? -1 : 1);
        expect(res.released.map((r) => [r.job.id, r.job.state, r.job.attempts, r.reason, r.workerId])).toEqual(
          [
            [kept.job.id, "waiting", 1, "drain_deadline", "w1"],
            [last.job.id, "dead", 1, "drain_deadline", "w1"],
          ].sort((x, y) => (x[0]! < y[0]! ? -1 : 1)),
        );
        expect(await store.getJob(kept.job.id)).toMatchObject({ state: "waiting", runAt: T + 1_001, leaseToken: null, lastError: "worker w1 did not finish draining by its deadline (handed over)" });
        await system.sequenceEvents(10_000);
        const logged = (await system.listEvents({ after: seen })).map((e) => [e.type, e.jobId ?? (e.data as { workerId?: string }).workerId, (e.data as { reason?: string }).reason ?? null]);
        // The worker's own event first, then one for each job handed over.
        expect(logged).toEqual([
          ["worker.left", "w1", null],
          ...[...[kept, last]].sort(byId).map((c) => (c === last ? ["job.dead", c.job.id, "drain_deadline"] : ["job.released", c.job.id, "drain_deadline"])),
        ]);
        const audit = (await store.listAudit({ limit: 10 })).items.filter((e) => e.action === "job.drain_handover");
        expect(audit.map((e) => e.targetId).sort()).toEqual([kept.job.id, last.job.id].sort());
        for (const c of [kept, last]) expect((await store.listJobEvents(c.job.id)).filter((e) => e.type === "drain_handover")).toHaveLength(1);
        // Once: later sweeps hand nothing over again, and the old holder's ack changes nothing.
        expect(await sweepAt(T + 1_002)).toMatchObject({ stale: [], left: [], released: [], events: [] });
        expect(await store.completeJob(kept.job.id, kept.job.leaseToken!, "late", T + 1_003)).toBeUndefined();
        expect((await store.listAudit({ limit: 10 })).items.filter((e) => e.action === "job.drain_handover")).toHaveLength(2);
      });

      it("resume: a draining worker is back in service, its deadline cleared, and claims again", async () => {
        await register("w1");
        await drain("w1", T + 1, { deadline: T + 1_000 });
        const back = await resume("w1", T + 2);
        expect(back).toMatchObject({ state: "active", stateChangedAt: T + 2, drainDeadline: null });
        expect(await resume("w1", T + 3)).toEqual(back);
        const [job] = await insert(makeJob());
        expect((await claim("w1", ["q"], T + 4))?.job.id).toBe(job!.id);
        // Its old deadline is gone: nothing is handed over when it passes.
        expect(await sweepAt(T + 2_000)).toMatchObject({ left: [], released: [] });
      });

      it("a left worker is refused: resume, drain and heartbeat change nothing, and it must register again", async () => {
        await register("w1");
        await drain("w1", T + 1);
        // Not before it has heard of the drain (a heartbeat since): then it leaves, running nothing.
        await sweepAt(T + 2);
        expect((await store.getWorker("w1"))?.state).toBe("draining");
        expect(await store.heartbeatWorker("w1", T + 2)).toMatchObject({ state: "draining" });
        await sweepAt(T + 3);
        const left = await store.getWorker("w1");
        expect(left).toMatchObject({ state: "left", stateChangedAt: T + 3 });
        await insert(makeJob());
        const before = await dump(system);
        expect(await resume("w1", T + 3)).toBeUndefined();
        expect(await drain("w1", T + 3)).toBeUndefined();
        expect(await store.heartbeatWorker("w1", T + 3)).toBeUndefined();
        expect(await claim("w1", ["q"], T + 3)).toBeUndefined();
        expect(await dump(system)).toEqual(before);
        expect(await register("w1", [], T + 4)).toMatchObject({ state: "active", drainDeadline: null });
        expect(await claim("w1", ["q"], T + 5)).toBeDefined();
      });

      it("draining every worker of a queue loses no job and runs none twice", async () => {
        await register("w1");
        await register("w2");
        const jobs = await insert(...Array.from({ length: 6 }, () => makeJob({ queue: "drained" })));
        const leases = [await claim("w1", ["drained"]), await claim("w1", ["drained"]), await claim("w2", ["drained"]), await claim("w2", ["drained"])].map((c) => c!.job);
        for (const w of ["w1", "w2"]) await drain(w, T + 1, { deadline: T + 1_000 });
        for (const w of ["w1", "w2"]) expect(await claim(w, ["drained"], T + 2)).toBeUndefined();
        const ran = new Map<string, string[]>();
        const done = async (job: Job, by: string, at: number) => {
          const res = await store.completeJob(job.id, job.leaseToken!, by, at);
          if (res) ran.set(job.id, [...(ran.get(job.id) ?? []), by]);
          return res;
        };
        // w1 finishes both of its jobs, w2 one of its two; then the deadline passes.
        for (const j of [leases[0]!, leases[1]!, leases[2]!]) expect(await done(j, j.workerId!, T + 3)).toBeDefined();
        const res = await sweepAt(T + 1_001);
        expect(res.left.map((w) => w.id)).toEqual(["w1", "w2"]);
        expect(res.released.map((r) => [r.job.id, r.reason])).toEqual([[leases[3]!.id, "drain_deadline"]]);
        // w2's late ack is refused; a new worker runs what is left: the two never claimed, and the one handed over.
        expect(await done(leases[3]!, "w2", T + 1_002)).toBeUndefined();
        await register("w3", [], T + 1_002);
        for (;;) {
          const c = await claim("w3", ["drained"], T + 1_003);
          if (!c) break;
          expect(await done(c.job, "w3", T + 1_004)).toBeDefined();
        }
        for (const j of jobs) {
          expect((await store.getJob(j.id))?.state, j.id).toBe("completed");
          expect(ran.get(j.id), j.id).toHaveLength(1);
        }
      });

      it("an injected failure leaves nothing half-done: the worker still draining, its jobs still running, nothing recorded", async () => {
        await register("w1");
        const a = await holding("w1");
        const b = await holding("w1");
        await drain("w1", T + 1, { deadline: T + 100 });
        const second = [a, b].map((c) => c.job.id).sort()[1]!;
        await injectFailure(system, "audit_log", "INSERT", `NEW.target_id = '${second}'`);
        const before = await dump(system);
        await expect(sweepAt(T + 101)).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        expect((await store.getWorker("w1"))?.state).toBe("draining");
        for (const c of [a, b]) expect(await store.getJob(c.job.id)).toMatchObject({ state: "active", leaseToken: c.job.leaseToken });
        await removeFailure(system, "audit_log", "INSERT");
        const res = await sweepAt(T + 101);
        expect(res.left.map((w) => w.id)).toEqual(["w1"]);
        expect(res.released.map((r) => r.job.id).sort()).toEqual([a.job.id, b.job.id].sort());
      });

      it("an operator's drain (Conveyor.drainWorker) has its deadline from drainTimeoutMs unless given, and is refused for a worker that must register again", async () => {
        const clock = new ManualClock(T);
        const conveyor = new Conveyor({ store: system, clock, config: { drainTimeoutMs: 45_000 } });
        await register("w1");
        await register("w2");
        expect(await conveyor.drainWorker("w1")).toMatchObject({ state: "draining", drainDeadline: T + 45_000 });
        expect(await conveyor.drainWorker("w2", { timeoutMs: 10 })).toMatchObject({ drainDeadline: T + 10 });
        expect(await conveyor.resumeWorker("w1")).toMatchObject({ state: "active", drainDeadline: null });
        await expect(conveyor.drainWorker("nobody")).rejects.toThrow("worker nobody not found");
        await sweepAt(T + 11);
        expect((await store.getWorker("w2"))?.state).toBe("left");
        await expect(conveyor.resumeWorker("w2")).rejects.toThrow("worker w2 has left and can't be resumed: it must register again");
        await expect(conveyor.drainWorker("w2")).rejects.toThrow("worker w2 has left and can't be drained: it must register again");
        // A deadline or a timeout, not both, and each a whole number: refused before anything changes.
        await register("w3");
        await expect(conveyor.drainWorker("w3", { timeoutMs: 10, deadline: T + 10 })).rejects.toThrow("give a deadline or a timeout, not both");
        await expect(conveyor.drainWorker("w3", { deadline: T + 0.5 })).rejects.toThrow("deadline must be a time (ms since the epoch)");
        await expect(conveyor.drainWorker("w3", { timeoutMs: -1 })).rejects.toThrow("timeoutMs must be a non-negative integer");
        expect((await store.getWorker("w3"))?.state).toBe("active");
        expect(await conveyor.drainWorker("w3", { deadline: T + 99 })).toMatchObject({ state: "draining", drainDeadline: T + 99 });
      });
    });

    describe("unroutable jobs", () => {
      it("lists waiting jobs whose labels no active worker has, newest first; draining, stale and left workers don't count", async () => {
        await register("w-cpu", ["cpu"]);
        await register("w-gpu-draining", ["gpu"]);
        await drain("w-gpu-draining", T);
        await register("w-arm-stale", ["arm"]);
        await store.heartbeatWorker("w-cpu", T + SWEEP_TIMEOUT);
        await store.heartbeatWorker("w-gpu-draining", T + SWEEP_TIMEOUT);
        await sweepAt(T + SWEEP_TIMEOUT + 1); // w-arm-stale stale; w-gpu-draining has no job: left
        // cpu (routable: w-cpu is active) and one without labels are never listed.
        const [, gpu, arm, both] = await insert(
          makeJob({ requiredLabels: ["cpu"] }),
          makeJob({ requiredLabels: ["gpu"] }),
          makeJob({ requiredLabels: ["arm"] }),
          makeJob({ requiredLabels: ["cpu", "gpu"] }),
          makeJob(),
        );
        // Not waiting: not listed (a delayed one, and one already running).
        await insert(makeJob({ state: "delayed", runAt: T + 60_000, requiredLabels: ["gpu"] }));
        const page = await store.listUnroutableJobs({});
        expect(page.items.map((j) => j.id)).toEqual([both!.id, arm!.id, gpu!.id]);
        expect(page.items[0]).toEqual(both);
        expect(page.nextCursor).toBeNull();
      });

      it("a job in it is claimed as soon as a matching worker registers", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["gpu", "x86"] }));
        await register("w1", ["gpu"]);
        expect((await store.listUnroutableJobs({})).items.map((j) => j.id)).toEqual([job!.id]);
        expect(await claim("w1")).toBeUndefined();
        await register("w2", ["gpu", "x86"], T + 1);
        expect((await store.listUnroutableJobs({})).items).toEqual([]);
        expect((await claim("w2", ["q"], T + 2))?.job.id).toBe(job!.id);
      });

      it("pages with a cursor, and is bounded: one call examines at most UNROUTABLE_SCAN labelled waiting jobs", async () => {
        const old = await insert(...Array.from({ length: 3 }, () => makeJob({ requiredLabels: ["nobody-has-this"] })));
        await register("w1", ["gpu"]);
        // Newer than those, and routable: the first call examines only these.
        const routable = Array.from({ length: UNROUTABLE_SCAN }, () => makeJob({ requiredLabels: ["gpu"] }));
        await store.insertJobs(routable, []);
        const first = await store.listUnroutableJobs({ limit: 2 });
        expect(first.items).toEqual([]);
        expect(first.nextCursor).toBe(routable[0]!.id);
        const second = await store.listUnroutableJobs({ cursor: first.nextCursor!, limit: 2 });
        expect(second.items.map((j) => j.id)).toEqual([old[2]!.id, old[1]!.id]);
        expect(second.nextCursor).toBe(old[1]!.id);
        const third = await store.listUnroutableJobs({ cursor: second.nextCursor!, limit: 2 });
        expect(third).toEqual({ items: [old[0]], nextCursor: null });
      });
    });

    describe("stale workers' jobs", () => {
      const TIMEOUT = 5_000;
      /** One batch of the stale sweep at `now`. */
      const sweep = (now: number, limit = 100): Promise<WorkerSweep> => store.sweepWorkers({ now, timeoutMs: TIMEOUT, limit });
      /** A job claimed by `workerId` at `at` (its lease runs 30s from then). */
      async function running(workerId: string, over: Partial<Job> = {}, at = T): Promise<ClaimResult> {
        const [job] = await insert(makeJob({ queue: `q-${workerId}-${++tokens}`, ...over }));
        const claimed = await claim(workerId, [job!.queue], at);
        expect(claimed?.job.id).toBe(job!.id);
        return claimed!;
      }

      it("stale after the timeout: only a worker whose last heartbeat is more than the timeout old, and nothing of a live one", async () => {
        await register("w1");
        await register("w2");
        const a = await running("w1");
        const b = await running("w2");
        await store.heartbeatWorker("w2", T + 4_000);
        // Exactly the timeout since w1's heartbeat: not yet.
        expect(await sweep(T + TIMEOUT)).toMatchObject({ stale: [], left: [], released: [], events: [] });
        const res = await sweep(T + TIMEOUT + 1);
        expect(res.stale.map((w) => [w.id, w.state, w.stateChangedAt])).toEqual([["w1", "stale", T + TIMEOUT + 1]]);
        expect(res.released.map((r) => r.job.id)).toEqual([a.job.id]);
        expect(await store.getJob(b.job.id)).toMatchObject({ state: "active", workerId: "w2", leaseToken: b.job.leaseToken });
        expect((await store.getWorker("w2"))?.state).toBe("active");
      });

      it("immediate release: a stale worker's running jobs are waiting again at once, long before their leases expire, for another worker", async () => {
        await register("w1");
        const mine = await running("w1");
        // A job claimed by a worker that never registered: nothing to go stale, its lease rules.
        const free = await running("w-unregistered");
        expect(mine.job.leaseExpiresAt).toBe(T + 30_000);
        const now = T + TIMEOUT + 1;
        const res = await sweep(now);
        expect(res.released).toHaveLength(1);
        const after = await store.getJob(mine.job.id);
        expect(after).toMatchObject({ state: "waiting", runAt: now, updatedAt: now, attempts: 1, leaseToken: null, leaseExpiresAt: null, workerId: "w1", finishedAt: null });
        expect(after?.lastError).toBe("worker w1 stopped sending heartbeats (stale)");
        expect(res.released[0]).toEqual({ job: after, from: "active", workerId: "w1", reason: "worker_stale", dependents: [], flowOutcomes: [] });
        expect(await store.getJob(free.job.id)).toMatchObject({ state: "active", leaseToken: free.job.leaseToken });
        await register("w2", [], now);
        expect((await claim("w2", [mine.job.queue], now))?.job).toMatchObject({ id: mine.job.id, workerId: "w2", attempts: 2 });
      });

      it("attempts counted: the release uses the claim's attempt, and a job out of attempts goes dead, settling its dependents", async () => {
        await register("w1");
        const first = await running("w1", { maxAttempts: 2 });
        const child = makeJob({ state: "blocked" });
        await store.insertJobs([child], [], [{ childId: child.id, parentId: first.job.id, onFailure: "fail" }]);
        await sweep(T + TIMEOUT + 1);
        // Unlike a hand-back (releaseLease), the attempt is not returned.
        expect(await store.getJob(first.job.id)).toMatchObject({ state: "waiting", attempts: 1 });
        const t2 = T + TIMEOUT + 2;
        await register("w2", [], t2);
        const second = await claim("w2", [first.job.queue], t2);
        expect(second?.job.attempts).toBe(2);
        const res = await sweep(t2 + TIMEOUT + 1);
        expect(res.released.map((r) => [r.job.id, r.job.state, r.job.attempts, r.job.finishedAt])).toEqual([[first.job.id, "dead", 2, t2 + TIMEOUT + 1]]);
        expect(res.released[0]!.dependents.map((d) => [d.job.id, d.job.state, d.cause])).toEqual([[child.id, "cancelled", first.job.id]]);
        expect(res.events.map((e) => [e.type, "job" in e ? e.job.id : "worker" in e ? e.worker.id : null])).toEqual([
          ["worker.stale", "w2"],
          ["job.dead", first.job.id],
          ["job.cancelled", child.id],
        ]);
        expect(await store.getJob(child.id)).toMatchObject({ state: "cancelled", terminatedBy: first.job.id });
      });

      it("a returning worker is refused: heartbeat and drain change nothing, it stays stale until it registers again, and gets none of its jobs back", async () => {
        await register("w1");
        const mine = await running("w1");
        const now = T + TIMEOUT + 1;
        await sweep(now);
        const stale = await store.getWorker("w1");
        expect(stale?.state).toBe("stale");
        expect(await store.heartbeatWorker("w1", now + 1)).toBeUndefined();
        expect(await drain("w1", now + 1)).toBeUndefined();
        expect(await store.extendLease(mine.job.id, mine.job.leaseToken!, now + 30_000, now + 1)).toBe(false);
        expect(await store.getWorker("w1")).toEqual(stale);
        // Another sweep finds nothing more to do.
        expect(await sweep(now + 2)).toMatchObject({ stale: [], left: [], released: [], events: [] });
        // Registering again makes it active; its old job stays where it is, waiting for any worker.
        expect((await register("w1", [], now + 3)).state).toBe("active");
        expect(await store.getJob(mine.job.id)).toMatchObject({ state: "waiting", leaseToken: null });
      });

      it("a late ack is refused: the old holder's complete, fail, retry, progress, heartbeat and release change nothing", async () => {
        await register("w1");
        const old = await running("w1");
        const id = old.job.id;
        const token = old.job.leaseToken!;
        const now = T + TIMEOUT + 1;
        await sweep(now);
        const late = async () => {
          expect(await store.completeJob(id, token, { late: true }, now + 1)).toBeUndefined();
          expect(await store.markDead(id, token, "late", now + 1)).toBeUndefined();
          expect(await store.scheduleRetry(id, token, "late", now + 10, now + 1)).toBeUndefined();
          expect(await store.updateProgress(id, token, 0.9, now + 1)).toBe(false);
          expect(await store.extendLease(id, token, now + 60_000, now + 1)).toBe(false);
          expect(await store.releaseLease(id, token, now + 1)).toBeUndefined();
        };
        // While the job waits...
        let before = await dump(system);
        await late();
        expect(await dump(system)).toEqual(before);
        // ...and once another worker has it.
        await register("w2", [], now);
        const taken = await claim("w2", [old.job.queue], now);
        before = await dump(system);
        await late();
        expect(await dump(system)).toEqual(before);
        expect((await store.completeJob(id, taken!.job.leaseToken!, { by: "w2" }, now + 2))?.job).toMatchObject({ state: "completed", workerId: "w2", result: { by: "w2" } });
      });

      it("every stale release writes one event and one audit entry, in its transaction", async () => {
        await register("w1");
        const retried = await running("w1");
        const died = await running("w1", { maxAttempts: 1 });
        await system.sequenceEvents(10_000);
        const seen = await system.lastEventPosition();
        const auditBefore = (await store.listAudit({ limit: 500 })).items.length;
        const now = T + TIMEOUT + 1;
        const res = await sweep(now);
        // Returned, and in the log, exactly once each.
        const shape = (events: { type: string; jobId?: string | null; job?: Job; worker?: WorkerRecord; data?: unknown }[]) =>
          events.map((e) => [e.type, e.jobId ?? e.job?.id ?? e.worker?.id ?? (e.data as { workerId?: string } | undefined)?.workerId]);
        // The worker's own event first, then one for each job taken.
        const expected = [["worker.stale", "w1"], ...[...[retried, died]].sort((x, y) => (x.job.id < y.job.id ? -1 : 1)).map((c) => [c === died ? "job.dead" : "job.released", c.job.id])];
        expect(shape(res.events)).toEqual(expected);
        await system.sequenceEvents(10_000);
        const logged = await system.listEvents({ after: seen });
        expect(shape(logged)).toEqual(expected);
        const released = logged.find((e) => e.type === "job.released")!;
        expect(released.data).toMatchObject({ workerId: "w1", reason: "worker_stale", from: "active" });
        const dead = logged.find((e) => e.type === "job.dead")!;
        expect(dead.data).toMatchObject({ error: "worker w1 stopped sending heartbeats (stale)" });
        // One audit entry per job, by the system.
        const audit = (await store.listAudit({ limit: 500 })).items;
        expect(audit.length - auditBefore).toBe(2);
        expect(audit.slice(0, 2).map((a) => [a.action, a.targetId, a.actor, a.at, a.requestId]).sort()).toEqual(
          [retried, died].map((c) => ["job.stale_release", c.job.id, { kind: "system", tokenId: null }, now, null]).sort(),
        );
        // And one history entry each.
        for (const [c, outcome] of [[retried, "retry"], [died, "dead"]] as const) {
          const history = (await store.listJobEvents(c.job.id)).filter((e) => e.type === "stale_released");
          expect(history.map((e) => [e.data, e.at])).toEqual([[{ workerId: "w1", attempts: 1, outcome }, now]]);
        }
      });

      it("bounded batches: one call marks at most `limit` workers and takes at most `limit` jobs; the next calls go on, taking nothing twice", async () => {
        for (const [i, id] of ["w1", "w2", "w3"].entries()) await register(id, [], T + i);
        const jobs = [await running("w1"), await running("w1"), await running("w1"), await running("w2"), await running("w3")];
        const now = T + TIMEOUT + 10;
        const marked: string[][] = [];
        const taken: string[] = [];
        for (let i = 0; i < 10; i++) {
          const res = await sweep(now, 2);
          expect(res.stale.length).toBeLessThanOrEqual(2);
          expect(res.released.length).toBeLessThanOrEqual(2);
          marked.push(res.stale.map((w) => w.id));
          taken.push(...res.released.map((r) => r.job.id));
          if (res.stale.length === 0 && res.released.length === 0) break;
        }
        // Oldest heartbeat first.
        expect(marked.flat()).toEqual(["w1", "w2", "w3"]);
        expect(marked[0]).toEqual(["w1", "w2"]);
        expect([...taken].sort()).toEqual(jobs.map((j) => j.job.id).sort());
        for (const j of jobs) expect((await store.getJob(j.job.id))?.state).toBe("waiting");
      });

      it("an injected failure leaves nothing half-released: no worker marked, no job taken, no event, audit entry or history", async () => {
        await register("w1");
        const a = await running("w1");
        const b = await running("w1");
        const second = [a, b].map((c) => c.job.id).sort()[1]!;
        await injectFailure(system, "audit_log", "INSERT", `NEW.target_id = '${second}'`);
        const before = await dump(system);
        await expect(sweep(T + TIMEOUT + 1)).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        expect((await store.getWorker("w1"))?.state).toBe("active");
        for (const c of [a, b]) expect(await store.getJob(c.job.id)).toMatchObject({ state: "active", leaseToken: c.job.leaseToken });
        await removeFailure(system, "audit_log", "INSERT");
        expect((await sweep(T + TIMEOUT + 1)).released.map((r) => r.job.id).sort()).toEqual([a.job.id, b.job.id].sort());
      });

      it("the maintenance sweep uses workerTimeoutMs, goes through every active tenant, and publishes what it recorded", async () => {
        const clock = new ManualClock(T);
        const base = new Conveyor({ store: system, clock, config: { workerTimeoutMs: 2_000, heartbeatMs: 1_000 } });
        await base.init();
        const acme = tenantId("acme");
        const held = tenantId("held");
        for (const id of [acme, held]) await system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
        const views = [store, system.forTenant(acme), system.forTenant(held)];
        const jobs: string[] = [];
        for (const v of views) {
          await register("w1", [], T, v);
          const j = makeJob({ tenantId: v.tenantId });
          await v.insertJob(j);
          await claim("w1", ["q"], T, v);
          jobs.push(j.id);
        }
        await system.setTenantStatus(held, "suspended", T);
        const published: string[] = [];
        base.events.on("job.released", (job) => published.push(job.id));
        const maintenance = new Maintenance(base);
        clock.advance(2_000);
        expect(await maintenance.sweepWorkers()).toEqual({ stale: 0, left: 0, released: 0 });
        clock.advance(1);
        expect(await maintenance.sweepWorkers()).toEqual({ stale: 2, left: 0, released: 2 });
        expect(published.sort()).toEqual([jobs[0]!, jobs[1]!].sort());
        // The suspended tenant's worker and job are left alone, as by every sweep.
        await system.setTenantStatus(held, "active", T);
        expect((await system.forTenant(held).getWorker("w1"))?.state).toBe("active");
        expect((await system.forTenant(held).getJob(jobs[2]!))?.state).toBe("active");
      });
    });

    describe("quotas, audit and suspended tenants", () => {
      const actor = { kind: "tenant" as const, tokenId: "tok-1", requestId: "req-1" };
      const setQuotas = (quotas: Partial<Record<"maxWorkers" | "maxLabelsPerJob", number | null>>) => system.updateTenant(DEFAULT_TENANT, { quotas }, T);
      const registerWith = (id: string, opts: Parameters<TenantStore["registerWorker"]>[2] = {}, at = T) => store.registerWorker({ id, labels: [], queues: ["q"] }, at, opts);
      const workerAudit = async () =>
        (await store.listAudit({ limit: 100 })).items.filter((e) => e.action.startsWith("worker.")).map((e) => [e.action, e.targetId, e.actor, e.at]).reverse();

      it("maxWorkers: a new worker over the limit is refused (quota) and nothing changes; the tenant's own limit wins over the deployment default", async () => {
        // The deployment's default applies to a tenant without its own.
        await registerWith("w1", { defaults: { maxWorkers: 1 } });
        let before = await dump(system);
        await expect(registerWith("w2", { defaults: { maxWorkers: 1 }, audit: { actor, action: "worker.register", targetId: "w2", at: T } })).rejects.toThrow(new QuotaExceededError("maxWorkers", 1));
        expect(await dump(system)).toEqual(before);
        // The tenant's own limit wins, higher or lower.
        await setQuotas({ maxWorkers: 2 });
        await registerWith("w2", { defaults: { maxWorkers: 1 } });
        before = await dump(system);
        await expect(registerWith("w3", { defaults: { maxWorkers: 10 } })).rejects.toThrow(new QuotaExceededError("maxWorkers", 2));
        expect(await dump(system)).toEqual(before);
        expect((await store.listWorkers()).map((w) => w.id)).toEqual(["w1", "w2"]);
        // Without a limit anywhere: unlimited.
        await setQuotas({ maxWorkers: null });
        await registerWith("w3");
        expect(await store.usage(T)).toMatchObject({ workers: 3 });
      });

      it("a worker already active or draining that registers again is never refused, even over the limit; a stale or left one takes a new slot", async () => {
        await setQuotas({ maxWorkers: 1 });
        await registerWith("w1");
        await registerWith("w1", {}, T + 1);
        await drain("w1", T + 2);
        expect((await registerWith("w1", {}, T + 3)).worker.state).toBe("active");
        // Over the limit now (lowered to 0): w1 still registers again, a new one doesn't.
        await setQuotas({ maxWorkers: 0 });
        await registerWith("w1", {}, T + 4);
        await expect(registerWith("w2", {}, T + 4)).rejects.toThrow(new QuotaExceededError("maxWorkers", 0));
        // Stale: its slot is free, and coming back takes one again.
        await setQuotas({ maxWorkers: 1 });
        await sweepAt(T + 4 + SWEEP_TIMEOUT + 1);
        expect(await store.usage(T)).toMatchObject({ workers: 0 });
        await registerWith("w2", {}, T + 10_000);
        const before = await dump(system);
        await expect(registerWith("w1", {}, T + 10_000)).rejects.toThrow(new QuotaExceededError("maxWorkers", 1));
        expect(await dump(system)).toEqual(before);
        expect((await store.getWorker("w1"))?.state).toBe("stale");
      });

      it("maxLabelsPerJob: a job requiring more labels than the limit is refused (quota) and nothing is stored; the tenant's own limit wins over the deployment default", async () => {
        const labels = (n: number) => Array.from({ length: n }, (_, i) => `l${i}`).sort();
        const defaults = { maxLabelsPerJob: 2 };
        const before = await dump(system);
        await expect(store.insertJob(makeJob({ requiredLabels: labels(3) }), { defaults })).rejects.toThrow(new QuotaExceededError("maxLabelsPerJob", 2));
        await expect(store.insertJobs([makeJob(), makeJob({ requiredLabels: labels(3) })], [], [], { defaults })).rejects.toThrow(QuotaExceededError);
        const flowJob = makeJob({ flowId: "f1", flowKey: "a", requiredLabels: labels(3) });
        await expect(store.insertFlow({ id: "f1", jobs: [flowJob], dependencies: [], events: [] }, { defaults })).rejects.toThrow(QuotaExceededError);
        expect(await dump(system)).toEqual(before);
        await store.insertJob(makeJob({ requiredLabels: labels(2) }), { defaults });
        // The tenant's own: higher than the default, or 0 (no labels at all; jobs without still go in).
        await setQuotas({ maxLabelsPerJob: 3 });
        await store.insertJob(makeJob({ requiredLabels: labels(3) }), { defaults });
        await setQuotas({ maxLabelsPerJob: 0 });
        await expect(store.insertJob(makeJob({ requiredLabels: ["a"] }), { defaults })).rejects.toThrow(new QuotaExceededError("maxLabelsPerJob", 0));
        await store.insertJob(makeJob(), { defaults });
        // Never more than a job can hold.
        await expect(setQuotas({ maxLabelsPerJob: MAX_LABELS + 1 })).rejects.toThrow(ValidationError);
        expect((await system.getTenant(DEFAULT_TENANT))?.quotas).toMatchObject({ maxLabelsPerJob: 0, maxWorkers: null });
      });

      it("register, drain and resume write one audit entry each, with the worker's id and the actor, in the change's transaction; a refused or no-op call writes none", async () => {
        const audit = (action: "worker.register" | "worker.drain" | "worker.resume", id: string, at: number) => ({ actor, action, targetId: id, at });
        await registerWith("w1", { audit: audit("worker.register", "w1", T) });
        await store.drainWorker("w1", T + 1, { audit: audit("worker.drain", "w1", T + 1) });
        await store.drainWorker("w1", T + 2, { audit: audit("worker.drain", "w1", T + 2) }); // already draining: no change
        await store.resumeWorker("w1", T + 3, { audit: audit("worker.resume", "w1", T + 3) });
        await store.resumeWorker("w1", T + 4, { audit: audit("worker.resume", "w1", T + 4) }); // already active
        await store.drainWorker("nobody", T + 5, { audit: audit("worker.drain", "nobody", T + 5) });
        await setQuotas({ maxWorkers: 1 });
        await expect(registerWith("w2", { audit: audit("worker.register", "w2", T + 6) })).rejects.toThrow(QuotaExceededError);
        const who = { kind: "tenant", tokenId: "tok-1" };
        expect(await workerAudit()).toEqual([
          ["worker.register", "w1", who, T],
          ["worker.drain", "w1", who, T + 1],
          ["worker.resume", "w1", who, T + 3],
        ]);
        // In the change's transaction: when the entry can't be written, the drain doesn't happen.
        await injectFailure(system, "audit_log", "INSERT", "NEW.action = 'worker.drain'");
        const before = await dump(system);
        await expect(store.drainWorker("w1", T + 7, { audit: audit("worker.drain", "w1", T + 7) })).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        expect((await store.getWorker("w1"))?.state).toBe("active");
        await removeFailure(system, "audit_log", "INSERT");
      });

      it("a suspended tenant's worker registration, heartbeat, drain and resume are refused, and nothing changes", async () => {
        const acme = tenantId("acme");
        await system.insertTenant({ id: acme, name: "acme", status: "active", createdAt: T, updatedAt: T });
        const a = system.forTenant(acme);
        await a.registerWorker({ id: "w1", labels: [], queues: ["q"] }, T);
        await a.registerWorker({ id: "w2", labels: [], queues: ["q"] }, T);
        await a.drainWorker("w2", T);
        await system.setTenantStatus(acme, "suspended", T + 1);
        const before = await dump(system);
        for (const [what, call] of [
          ["register", () => a.registerWorker({ id: "w3", labels: [], queues: ["q"] }, T + 2)],
          ["register again", () => a.registerWorker({ id: "w1", labels: [], queues: ["q"] }, T + 2)],
          ["heartbeat", () => a.heartbeatWorker("w1", T + 2)],
          ["drain", () => a.drainWorker("w1", T + 2)],
          ["resume", () => a.resumeWorker("w2", T + 2)],
        ] as const) {
          await expect(call(), what).rejects.toThrow(new TenantUnavailableError(acme, "suspended"));
        }
        expect(await dump(system)).toEqual(before);
        await system.setTenantStatus(acme, "active", T + 3);
        expect(await a.heartbeatWorker("w1", T + 4)).toMatchObject({ state: "active", lastHeartbeatAt: T + 4 });
      });
    });

    describe("retention", () => {
      const DAY = 24 * 60 * 60 * 1000;
      /** Make a worker gone (stale or left) at `at`, behind the store's back, its jobs untouched. */
      const goneAt = (id: string, state: "stale" | "left", at: number) => raw(system, `UPDATE {workers} SET state = '${state}', state_changed_at = ${at} WHERE id = '${id}'`);

      it("removes stale and left workers gone for longer than the retention and running nothing; never active or draining ones; their jobs are left alone, with no history or event", async () => {
        for (const id of ["w-stale", "w-left", "w-recent", "w-active", "w-draining", "w-holding"]) await register(id);
        await drain("w-draining", T + 1);
        // A finished job of w-left, and a job w-holding still runs (its worker gone, not yet swept).
        const done = await holding("w-left");
        await store.completeJob(done.job.id, done.job.leaseToken!, "ok", T + 2);
        const running = await holding("w-holding");
        await goneAt("w-stale", "stale", T + 10);
        await goneAt("w-left", "left", T + 10);
        await goneAt("w-recent", "stale", T + DAY);
        await goneAt("w-holding", "stale", T + 10);
        const jobsBefore = await raw(system, "SELECT id, state, worker_id FROM {jobs} ORDER BY id");
        const historyBefore = await raw(system, "SELECT count(*) AS n FROM {job_events}");
        await system.sequenceEvents(1000);
        const position = await system.lastEventPosition();
        // Gone exactly at the cutoff: kept (strictly older only).
        expect(await store.deleteOldWorkers(T + 10, 100)).toEqual([]);
        expect((await store.deleteOldWorkers(T + 11, 100)).sort()).toEqual(["w-left", "w-stale"]);
        expect((await store.listWorkers()).map((w) => [w.id, w.state])).toEqual([
          ["w-active", "active"],
          ["w-draining", "draining"],
          ["w-holding", "stale"],
          ["w-recent", "stale"],
        ]);
        expect(await raw(system, "SELECT id, state, worker_id FROM {jobs} ORDER BY id")).toEqual(jobsBefore);
        expect((await store.getJob(done.job.id))?.workerId).toBe("w-left");
        expect(await raw(system, "SELECT count(*) AS n FROM {job_events}")).toEqual(historyBefore);
        await system.sequenceEvents(1000);
        expect(await system.lastEventPosition()).toBe(position);
        // Once its job is no longer running, w-holding goes too.
        await store.completeJob(running.job.id, running.job.leaseToken!, "ok", T + 20);
        expect(await store.deleteOldWorkers(T + 11, 100)).toEqual(["w-holding"]);
      });

      it("removes at most `limit` a call; the next calls go on; a removed worker that comes back registers as new, held to maxWorkers like any", async () => {
        for (let i = 0; i < 5; i++) {
          await register(`w${i}`);
          await goneAt(`w${i}`, i % 2 ? "left" : "stale", T);
        }
        const removed: string[] = [];
        for (let call = 0; call < 5; call++) {
          const ids = await store.deleteOldWorkers(T + 1, 2);
          expect(ids.length).toBeLessThanOrEqual(2);
          removed.push(...ids);
          if (ids.length === 0) break;
        }
        expect(removed.sort()).toEqual(["w0", "w1", "w2", "w3", "w4"]);
        expect(await store.listWorkers()).toEqual([]);
        await system.updateTenant(DEFAULT_TENANT, { quotas: { maxWorkers: 1 } }, T);
        expect((await register("w0", [], T + 5)).registeredAt).toBe(T + 5);
        await expect(register("w1", [], T + 5)).rejects.toThrow(new QuotaExceededError("maxWorkers", 1));
      });

      it("the janitor (Maintenance.cleanupWorkers) keeps them workerRetentionMs; 0 keeps them forever", async () => {
        const clock = new ManualClock(T);
        const keep = new Conveyor({ store: system, clock, config: { workerRetentionMs: 0 } });
        const week = new Conveyor({ store: system, clock, config: { workerRetentionMs: 7 * DAY } });
        await register("w1");
        await goneAt("w1", "stale", T);
        clock.advance(7 * DAY);
        expect(await new Maintenance(week).cleanupWorkers()).toBe(0);
        clock.advance(1);
        expect(await new Maintenance(keep).cleanupWorkers()).toBe(0);
        expect(await new Maintenance(week).cleanupWorkers()).toBe(1);
        expect(await store.getWorker("w1")).toBeUndefined();
      });

      it("with 50000 old workers, countWorkers and the unroutable view stay correct and read a bounded number of rows", async () => {
        const OLD = 50_000;
        const quoted = system instanceof SqliteStore ? "workers" : `"${(system as PostgresStore).schema}".workers`;
        // Half stale, half left, all old: what a busy tenant leaves before retention runs.
        const insertOld =
          system instanceof SqliteStore
            ? `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${OLD})
               INSERT INTO ${quoted} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
               SELECT 'old-' || i, '["gpu"]', '["q"]', CASE i % 2 WHEN 0 THEN 'stale' ELSE 'left' END, 0, 0, 0, 'default' FROM n`
            : `INSERT INTO ${quoted} (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
               SELECT 'old-' || i, '["gpu"]', '["q"]', CASE i % 2 WHEN 0 THEN 'stale' ELSE 'left' END, 0, 0, 0, 'default' FROM generate_series(1, ${OLD}) i`;
        if (system instanceof SqliteStore) system.db.exec(insertOld);
        else await (system as PostgresStore).db.exec(`${insertOld}; ANALYZE ${quoted}`);
        await register("w-cpu", ["cpu"]);
        await register("w-arm", ["arm"]);
        const jobs = await insert(makeJob({ requiredLabels: ["gpu"] }), makeJob({ requiredLabels: ["cpu"] }), makeJob({ requiredLabels: ["arm", "gpu"] }));
        // Correct: the old workers have gpu, but none of them is active.
        expect(await store.countWorkers()).toEqual({ active: 2, draining: 0, stale: GONE_WORKERS_COUNTED, left: GONE_WORKERS_COUNTED });
        expect((await store.listUnroutableJobs({})).items.map((j) => j.id)).toEqual([jobs[2]!.id, jobs[0]!.id]);
        expect(await store.countUnroutableJobs(UNROUTABLE_SCAN)).toBe(2);
        // Bounded: the statements read the worker rows through the indexes of active, live or gone
        // workers, or that of (state, id) with the state given (gone ones up to
        // GONE_WORKERS_COUNTED each), never all 50000.
        const statements = audit().statements;
        const cls = system instanceof SqliteStore ? "SqliteTenantStore" : "PostgresTenantStore";
        const sqlOf = (id: string) => statements.find((st) => st.id === `${cls}.${id}`)!.sql.replace(/‹[^›]*›/, "?");
        const ids = ["countWorkers#1", ...(system instanceof SqliteStore ? ["countWorkers#2"] : []), "countUnroutableJobs#1", "listUnroutableJobs#2"];
        if (system instanceof SqliteStore) {
          for (const id of ids) {
            const plan = (system.db.prepare(`EXPLAIN QUERY PLAN ${sqlOf(id)}`).all() as { detail: string }[]).map((r) => r.detail);
            const onWorkers = plan.filter((d) => /^(SEARCH|SCAN) (workers|w)\b/.test(d));
            expect(onWorkers.length, id).toBeGreaterThan(0);
            for (const d of onWorkers) expect(d, id).toMatch(/USING (COVERING )?INDEX idx_workers_(active|heartbeat|gone|state) \(tenant_id=\? AND state=\?\)|USING (COVERING )?INDEX idx_workers_(active|heartbeat|gone) /);
          }
        } else {
          const pg = system as PostgresStore;
          const qualify = (sql: string) => sql.replace(/\b(FROM|JOIN) (jobs|workers)\b/g, `$1 "${pg.schema}".$2`);
          const params: Record<string, unknown[]> = {
            "countWorkers#1": [DEFAULT_TENANT, GONE_WORKERS_COUNTED],
            "countUnroutableJobs#1": [DEFAULT_TENANT, UNROUTABLE_SCAN],
            "listUnroutableJobs#2": [DEFAULT_TENANT, jobs.map((j) => j.id), 50],
          };
          for (const id of ids) {
            const [row] = (await pg.db.query(`EXPLAIN (ANALYZE, FORMAT JSON) ${qualify(sqlOf(id))}`, params[id])).rows as { "QUERY PLAN": unknown }[];
            const read = workerRowsRead(row!["QUERY PLAN"]);
            expect(read, id).toBeLessThanOrEqual(2 * GONE_WORKERS_COUNTED + 100);
          }
        }
      });
    });

    describe("an injected failure leaves nothing behind", () => {
      it("registering: no row for a new worker, and a registered one unchanged", async () => {
        await register("w-old", ["gpu"]);
        await injectFailure(system, "workers", "INSERT", "NEW.id IN ('w-new', 'w-old')");
        await injectFailure(system, "workers", "UPDATE", "NEW.id = 'w-old'");
        const before = await dump(system);
        await expect(register("w-new", ["cpu"], T + 1)).rejects.toThrow(/injected failure/);
        await expect(register("w-old", ["cpu"], T + 1)).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        await removeFailure(system, "workers", "INSERT");
        await removeFailure(system, "workers", "UPDATE");
        expect((await register("w-new", ["cpu"], T + 2)).state).toBe("active");
      });

      it("the stale sweep: it marks every overdue worker or, when one fails, none of them", async () => {
        for (const id of ["w1", "w2", "w3"]) await register(id);
        await injectFailure(system, "workers", "UPDATE", "NEW.id = 'w2' AND NEW.state = 'stale'");
        const before = await dump(system);
        await expect(markStale(T + 10_000, 1_000)).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        await removeFailure(system, "workers", "UPDATE");
        expect((await markStale(T + 10_000, 1_000)).map((w) => w.id)).toEqual(["w1", "w2", "w3"]);
      });

      it("a labelled claim whose event can't be written: the job stays waiting, with no lease, attempt, history or event", async () => {
        const [job] = await insert(makeJob({ requiredLabels: ["gpu"] }));
        await register("w-gpu", ["gpu"]);
        await injectFailure(system, "events", "INSERT", "NEW.type = 'job.claimed'");
        const before = await dump(system);
        await expect(claim("w-gpu")).rejects.toThrow(/injected failure/);
        expect(await dump(system)).toEqual(before);
        expect(await store.getJob(job!.id)).toEqual(job);
        await removeFailure(system, "events", "INSERT");
        expect((await claim("w-gpu"))?.job).toMatchObject({ id: job!.id, attempts: 1, workerId: "w-gpu" });
      });
    });
  });
}
