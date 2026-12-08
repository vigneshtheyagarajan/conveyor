// The batch endpoints (src/api/handlers/batches.ts, and POST /v1/jobs with a batchId), over real
// HTTP, with the same tests on SQLite and PostgreSQL on PGlite. Every refusal is checked to change
// nothing: the tenant's batches and jobs are compared before and after.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { tenantId } from "../../src/core/tenant.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

const ACME = tenantId("acme");

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`batch endpoints: ${spec.name}`, () => {
    let h: StoreHarness;
    let api: Api;
    /** A token of another tenant (acme), with every scope. */
    let acme: string;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      api = await startApi({ store: h.store, tokens: { admin: ["admin"], reader: ["jobs:read"], writer: ["jobs:write"] }, config: { batchMaxJobs: 5, batchOperationMaxJobs: 3 } });
      await api.system.insertTenant({ id: ACME, name: "acme", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
      acme = (await createToken(api.system.forTenant(ACME), "acme", ["admin"], api.clock.now())).secret;
    });
    afterEach(async () => {
      await api.close();
      await h.cleanup();
    });

    const W = { as: "writer" };
    const R = { as: "reader" };
    const row = (over: Record<string, unknown> = {}) => ({ queue: "q", name: "row", ...over });
    const create = async (body: unknown) => {
      const res = await api.req("POST", "/v1/batches", { ...W, body });
      expect(res.status, JSON.stringify(res.body)).toBe(201);
      return res.body as { batch: { id: string; state: string; total: number }; jobs: { id: string }[] };
    };
    /** Everything of the default tenant a batch call can change, through the store. */
    const snapshot = async () => ({
      batches: (await api.store.listBatches({ limit: 500 })).items,
      jobs: (await api.store.listJobs({ limit: 500 })).items,
      events: (await api.store.listEvents()).length,
      audit: (await api.store.listAudit({ limit: 500 })).items.length,
    });
    /** The request is refused with `status` and `code` (and `message`), and nothing changed. */
    async function refused(method: string, path: string, init: { body?: unknown; as?: string; token?: string }, status: number, code: string, message?: string | RegExp) {
      const before = await snapshot();
      const res = await api.req(method, path, init);
      expect({ status: res.status, body: res.body }).toEqual({ status, body: errorBody(code, message) });
      expect(await snapshot()).toEqual(before);
    }

    it("POST /v1/batches with jobs: a closed (running) batch and its jobs; without: an open one; GET /v1/batches/:id shows its state and counts", async () => {
      const made = await create({ name: "import", metadata: { file: "a.csv" }, jobs: [row(), row({ delayMs: 5000 })], callback: { queue: "after", name: "notify", data: { to: "ops" } } });
      expect(made.batch).toEqual({
        id: made.batch.id,
        name: "import",
        metadata: { file: "a.csv" },
        state: "running",
        counts: { blocked: 0, delayed: 1, waiting: 1, active: 0, completed: 0, dead: 0, cancelled: 0, expired: 0 },
        total: 2,
        callback: { queue: "after", name: "notify", data: { to: "ops" } },
        createdAt: new Date(api.clock.now()).toISOString(),
        updatedAt: new Date(api.clock.now()).toISOString(),
        closedAt: new Date(api.clock.now()).toISOString(),
        finishedAt: null,
        cancelledAt: null,
      });
      expect(made.jobs.map((j) => (j as { batchId?: string }).batchId)).toEqual([made.batch.id, made.batch.id]);
      expect((await api.req("GET", `/v1/batches/${made.batch.id}`, R)).body).toEqual(made.batch);
      // Without jobs (or name): open, unnamed.
      const open = await create({});
      expect(open.batch).toMatchObject({ name: "", state: "open", total: 0, closedAt: null, callback: null });
      // A job outside any batch is shown as it always was: no batchId key.
      const plain = await api.req("POST", "/v1/jobs", { ...W, body: row() });
      expect(plain.body).not.toHaveProperty("batchId");
    });

    it("POST /v1/jobs with a batchId joins an open batch; a closed batch is a 409, a missing or another tenant's one a 404, with nothing changed", async () => {
      const open = await create({ name: "open" });
      const joined = await api.req("POST", "/v1/jobs", { ...W, body: row({ batchId: open.batch.id }) });
      expect(joined.status).toBe(201);
      expect(joined.body).toMatchObject({ batchId: open.batch.id, state: "waiting" });
      expect((await api.req("GET", `/v1/batches/${open.batch.id}`, R)).body).toMatchObject({ total: 1, counts: { waiting: 1 } });
      await api.req("POST", `/v1/batches/${open.batch.id}/close`, W);
      await refused("POST", "/v1/jobs", { ...W, body: row({ batchId: open.batch.id }) }, 409, "conflict", `batch ${open.batch.id} is closed (running): jobs can only be added while it is open`);
      await refused("POST", "/v1/jobs", { ...W, body: row({ batchId: "no-such-batch" }) }, 404, "not_found", "batch no-such-batch not found");
      // Another tenant's open batch: the same 404 as a missing one.
      const theirs = await api.req("POST", "/v1/batches", { token: acme, body: {} });
      await refused("POST", "/v1/jobs", { ...W, body: row({ batchId: theirs.body.batch.id }) }, 404, "not_found", `batch ${theirs.body.batch.id} not found`);
      // The same checks as the library: no unique key in a batch, and batchId only for one job.
      const again = await create({});
      await refused("POST", "/v1/jobs", { ...W, body: row({ batchId: again.batch.id, uniqueKey: "k" }) }, 400, "validation_error", "job 0: batch jobs can't have a uniqueKey");
      await refused("POST", "/v1/jobs/bulk", { ...W, body: { jobs: [row({ batchId: again.batch.id })] } }, 400, "validation_error", "batchId is only accepted when enqueueing one job (or use addToBatch)");
    });

    it("GET /v1/batches pages newest first and filters by state; GET /v1/batches/:id/jobs pages its jobs", async () => {
      const ids: string[] = [];
      for (let i = 0; i < 3; i++) {
        ids.push((await create({ name: `b${i}`, jobs: [row()] })).batch.id);
        api.clock.advance(1);
      }
      const open = await create({});
      const first = await api.req("GET", "/v1/batches?limit=2", R);
      expect(first.body.items.map((b: { id: string }) => b.id)).toEqual([open.batch.id, ids[2]]);
      const second = await api.req("GET", `/v1/batches?limit=2&cursor=${first.body.nextCursor}`, R);
      expect(second.body.items.map((b: { id: string }) => b.id)).toEqual([ids[1], ids[0]]);
      expect(second.body.nextCursor).toBeNull();
      expect((await api.req("GET", "/v1/batches?state=open", R)).body.items.map((b: { id: string }) => b.id)).toEqual([open.batch.id]);
      expect((await api.req("GET", "/v1/batches?state=running", R)).body.items).toHaveLength(3);
      // A cursor is bound to its list and filter.
      expect((await api.req("GET", `/v1/batches?state=open&cursor=${first.body.nextCursor}`, R)).status).toBe(400);

      const big = await create({ jobs: [row(), row(), row()] });
      const jobs1 = await api.req("GET", `/v1/batches/${big.batch.id}/jobs?limit=2`, R);
      const jobs2 = await api.req("GET", `/v1/batches/${big.batch.id}/jobs?limit=2&cursor=${jobs1.body.nextCursor}`, R);
      expect([...jobs1.body.items, ...jobs2.body.items].map((j: { id: string }) => j.id)).toEqual(big.jobs.map((j) => j.id).reverse());
      expect(jobs2.body.nextCursor).toBeNull();
      await refused("GET", "/v1/batches?state=done", R, 400, "validation_error", /^unknown state done/);
      await refused("GET", "/v1/batches?limit=0", R, 400, "validation_error", "limit must be a positive integer");
      await refused("GET", "/v1/batches/no-such-batch/jobs", R, 404, "not_found", "batch no-such-batch not found");
    });

    it("close, cancel and retry: each answers with the batch; refusals (closed twice, finished, nothing to retry, over the limit) change nothing", async () => {
      const open = await create({ jobs: [row(), row()], open: true });
      await refused("POST", `/v1/batches/${open.batch.id}/retry`, W, 409, "conflict", `batch ${open.batch.id} has no dead or cancelled job to retry`);
      const closed = await api.req("POST", `/v1/batches/${open.batch.id}/close`, W);
      expect(closed.body).toMatchObject({ state: "running", total: 2 });
      await refused("POST", `/v1/batches/${open.batch.id}/close`, W, 409, "conflict", `batch ${open.batch.id} is already closed (running)`);
      const cancelled = await api.req("POST", `/v1/batches/${open.batch.id}/cancel`, W);
      expect(cancelled.status).toBe(200);
      expect(cancelled.body).toMatchObject({ state: "cancelled", counts: { cancelled: 2 }, cancelledAt: new Date(api.clock.now()).toISOString() });
      await refused("POST", `/v1/batches/${open.batch.id}/cancel`, W, 409, "conflict", `batch ${open.batch.id} has already finished (cancelled): nothing to cancel`);
      const retried = await api.req("POST", `/v1/batches/${open.batch.id}/retry`, W);
      expect(retried.body).toMatchObject({ state: "running", counts: { waiting: 2, cancelled: 0 }, cancelledAt: null });
      // The audit log has both, with the token that asked.
      const audit = await api.req("GET", "/v1/audit", { as: "admin" });
      expect(audit.body.items.slice(0, 2).map((a: { action: string; targetId: string }) => [a.action, a.targetId])).toEqual([
        ["batch.retry", open.batch.id],
        ["batch.cancel", open.batch.id],
      ]);
      // Over batchOperationMaxJobs (3): refused, nothing changed.
      const big = await create({ jobs: [row(), row(), row(), row()] });
      await refused("POST", `/v1/batches/${big.batch.id}/cancel`, W, 400, "validation_error", `batch ${big.batch.id} has more than 3 jobs to cancel, the most one call may touch (batchOperationMaxJobs); nothing was changed`);
    });

    it("bad input is a 400 that stores nothing", async () => {
      await refused("POST", "/v1/batches", { ...W, body: [] }, 400, "validation_error", "body must be an object");
      await refused("POST", "/v1/batches", { ...W, body: { name: "x".repeat(257) } }, 400, "validation_error");
      await refused("POST", "/v1/batches", { ...W, body: { name: "" } }, 400, "validation_error", "batch name must be 1-256 characters");
      await refused("POST", "/v1/batches", { ...W, body: { jobs: "many" } }, 400, "validation_error", "jobs must be an array");
      await refused("POST", "/v1/batches", { ...W, body: { jobs: [row(), { name: "no queue" }] } }, 400, "validation_error", "jobs[1]: queue is required");
      await refused("POST", "/v1/batches", { ...W, body: { jobs: [row({ batchId: "b" })] } }, 400, "validation_error", /^jobs\[0\]: batchId can't be given here/);
      await refused("POST", "/v1/batches", { ...W, body: { open: "yes" } }, 400, "validation_error", "open must be a boolean");
      await refused("POST", "/v1/batches", { ...W, body: { callback: { name: "x" } } }, 400, "validation_error", "queue is required");
      await refused("POST", "/v1/batches", { ...W, body: { callback: { queue: "q", name: "x", data: { batchId: 1 } } } }, 400, "validation_error", "callback: data can't have the key batchId (the finish adds it)");
      // Over batchMaxJobs (5).
      await refused("POST", "/v1/batches", { ...W, body: { jobs: Array.from({ length: 6 }, () => row()) } }, 400, "validation_error", "at most 5 jobs per batch request (batchMaxJobs)");
    });

    it("another tenant's batch is exactly as missing as one that doesn't exist, on every batch route, and stays as it was", async () => {
      const theirs = (await api.req("POST", "/v1/batches", { token: acme, body: { name: "theirs", jobs: [row()], open: true } })).body.batch;
      const before = (await api.req("GET", `/v1/batches/${theirs.id}`, { token: acme })).body;
      for (const [method, path] of [
        ["GET", (id: string) => `/v1/batches/${id}`],
        ["GET", (id: string) => `/v1/batches/${id}/jobs`],
        ["POST", (id: string) => `/v1/batches/${id}/close`],
        ["POST", (id: string) => `/v1/batches/${id}/cancel`],
        ["POST", (id: string) => `/v1/batches/${id}/retry`],
      ] as const) {
        await refused(method, path(theirs.id), { as: "admin" }, 404, "not_found", `batch ${theirs.id} not found`);
        await refused(method, path("no-such-batch"), { as: "admin" }, 404, "not_found", "batch no-such-batch not found");
      }
      expect((await api.req("GET", `/v1/batches/${theirs.id}`, { token: acme })).body).toEqual(before);
      expect((await api.req("GET", "/v1/batches", { as: "admin" })).body.items).toEqual([]);
    });

    it("quotas: over maxOpenBatches or maxJobsPerBatch is a 429 naming the quota, and nothing changes; /v1/usage shows both, with the limits that apply", async () => {
      const quota = (name: string, limit: number) => ({ error: { code: "quota_exceeded", message: `quota ${name} (${limit}) reached`, quota: name, limit } });
      await api.system.updateTenant(api.conveyor.tenant, { quotas: { maxOpenBatches: 1, maxJobsPerBatch: 2 } }, api.clock.now());
      const open = await create({ open: true, jobs: [row()] });
      // A second batch, with or without jobs: over maxOpenBatches.
      for (const body of [{}, { jobs: [row()] }]) {
        const before = await snapshot();
        const res = await api.req("POST", "/v1/batches", { ...W, body });
        expect({ status: res.status, body: res.body }).toEqual({ status: 429, body: quota("maxOpenBatches", 1) });
        expect(await snapshot()).toEqual(before);
      }
      // Joining it: the second job is fine, the third over maxJobsPerBatch.
      expect((await api.req("POST", "/v1/jobs", { ...W, body: row({ batchId: open.batch.id }) })).status).toBe(201);
      let before = await snapshot();
      let res = await api.req("POST", "/v1/jobs", { ...W, body: row({ batchId: open.batch.id }) });
      expect({ status: res.status, body: res.body }).toEqual({ status: 429, body: quota("maxJobsPerBatch", 2) });
      expect(await snapshot()).toEqual(before);
      // Created with too many jobs at once (once a place is free).
      await api.req("POST", `/v1/batches/${open.batch.id}/cancel`, W);
      before = await snapshot();
      res = await api.req("POST", "/v1/batches", { ...W, body: { jobs: [row(), row(), row()] } });
      expect({ status: res.status, body: res.body }).toEqual({ status: 429, body: quota("maxJobsPerBatch", 2) });
      expect(await snapshot()).toEqual(before);
      // The usage view: the tenant's own quotas, the limits that apply, the counts.
      await create({ jobs: [row(), row()] });
      const usage = (await api.req("GET", "/v1/usage", R)).body;
      expect(usage.quotas).toMatchObject({ maxOpenBatches: 1, maxJobsPerBatch: 2 });
      expect(usage.limits).toMatchObject({ maxOpenBatches: 1, maxJobsPerBatch: 2 });
      expect(usage.usage).toMatchObject({ openBatches: 1, largestOpenBatch: 2 });
      // Cleared, the deployment's defaults apply (1000 and 100000 unless configured).
      await api.system.updateTenant(api.conveyor.tenant, { quotas: { maxOpenBatches: null, maxJobsPerBatch: null } }, api.clock.now());
      const cleared = (await api.req("GET", "/v1/usage", R)).body;
      expect(cleared.quotas).toMatchObject({ maxOpenBatches: null, maxJobsPerBatch: null });
      expect(cleared.limits).toMatchObject({ maxOpenBatches: 1000, maxJobsPerBatch: 100000 });
    });

    it("the audit log has create, close, cancel and retry, each with the batch id and the token that asked; a job joining has none", async () => {
      const b = await create({ open: true });
      await api.req("POST", "/v1/jobs", { ...W, body: row({ batchId: b.batch.id }) });
      await api.req("POST", `/v1/batches/${b.batch.id}/close`, W);
      await api.req("POST", `/v1/batches/${b.batch.id}/cancel`, W);
      await api.req("POST", `/v1/batches/${b.batch.id}/retry`, W);
      const writer = (await api.store.listTokens()).find((t) => t.name === "writer")!;
      const audit = (await api.req("GET", "/v1/audit", { as: "admin" })).body.items.filter((a: { action: string }) => a.action.startsWith("batch."));
      expect(audit.map((a: { action: string; targetId: string; actor: { kind: string; tokenId: string } }) => [a.action, a.targetId, a.actor.kind, a.actor.tokenId])).toEqual(
        ["batch.retry", "batch.cancel", "batch.close", "batch.create"].map((action) => [action, b.batch.id, "tenant", writer.id]),
      );
    });

    it("scopes: reading needs jobs:read, changing jobs:write", async () => {
      const b = await create({ open: true });
      expect((await api.req("GET", `/v1/batches/${b.batch.id}`, W)).status).toBe(403);
      await refused("POST", "/v1/batches", { ...R, body: {} }, 403, "forbidden");
      await refused("POST", `/v1/batches/${b.batch.id}/close`, R, 403, "forbidden");
    });
  });
}
