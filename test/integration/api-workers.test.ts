// The worker registry over HTTP, on SQLite and PostgreSQL (PGlite): the worker protocol
// (register, heartbeat, claim as a registered worker), the operator's routes (list, show, drain,
// resume, unroutable jobs), job labels on enqueue and in job views, tenant isolation, and worker
// events in the event stream (filtered by worker) and in webhooks.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { Maintenance } from "../../src/broker/maintenance.js";
import { tenantId } from "../../src/core/tenant.js";
import { EventSequencer } from "../../src/events/sequencer.js";
import type { FetchLike } from "../../src/webhooks/dispatcher.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

const BRAVO = tenantId("bravo");
const iso = (ms: number) => new Date(ms).toISOString();

/** The SSE messages of an event stream, as they arrive. */
async function openStream(url: string, token: string) {
  const controller = new AbortController();
  const res = await fetch(url, { headers: { authorization: `Bearer ${token}` }, signal: controller.signal });
  const events: { event: string; data: { type: string; data: Record<string, unknown> } }[] = [];
  const reading = (async () => {
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let i: number;
        while ((i = buffer.indexOf("\n\n")) >= 0) {
          const block = buffer.slice(0, i);
          buffer = buffer.slice(i + 2);
          const fields = Object.fromEntries(block.split("\n").filter((l) => !l.startsWith(":")).map((l) => [l.slice(0, l.indexOf(": ")), l.slice(l.indexOf(": ") + 2)]));
          if (fields.event) events.push({ event: fields.event, data: JSON.parse(fields.data ?? "null") });
        }
      }
    } catch {
      // aborted
    }
  })();
  return {
    status: res.status,
    events,
    async until(check: () => boolean) {
      const deadline = Date.now() + 10_000;
      while (!check()) {
        if (Date.now() > deadline) throw new Error(`timed out; received ${JSON.stringify(events)}`);
        await new Promise((r) => setTimeout(r, 10));
      }
    },
    async close() {
      controller.abort();
      await reading;
    },
  };
}

// And a real PostgreSQL server when CONVEYOR_TEST_DATABASE_URL is set.
for (const spec of [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])] as StoreSpec[]) {
  describe(`worker API: ${spec.name}`, () => {
    let h: StoreHarness;
    let api: Api;
    let bravo: { admin: string; worker: string };
    const sent: { url: string; body: string }[] = [];
    const fetchImpl: FetchLike = async (url, init) => {
      sent.push({ url: String(url), body: String(init?.body) });
      return new Response("ok");
    };

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      sent.length = 0;
      api = await startApi({
        store: h.store,
        tokens: { admin: ["admin"], reader: ["jobs:read"], writer: ["jobs:write"], worker: ["workers"] },
        config: { drainTimeoutMs: 60_000, eventPollMs: 10 },
        fetchImpl,
      });
      await api.system.insertTenant({ id: BRAVO, name: "Bravo", status: "active", createdAt: api.clock.now(), updatedAt: api.clock.now() });
      const view = api.system.forTenant(BRAVO);
      bravo = {
        admin: (await createToken(view, "b-admin", ["admin"], api.clock.now())).secret,
        worker: (await createToken(view, "b-worker", ["workers"], api.clock.now())).secret,
      };
    });
    afterEach(async () => {
      await api.close();
      await h.cleanup();
    });

    const T = () => api.clock.now();
    const register = (body: Record<string, unknown>, as = "worker") => api.req("POST", "/v1/workers", { as, body: { queues: ["q"], ...body } });

    describe("the worker protocol", () => {
      it("POST /v1/workers registers a worker (201) with its details, and registering again replaces them", async () => {
        const res = await register({ id: "w1", labels: ["gpu", "region=eu", "gpu"], queues: ["q", "r"], name: "render box", version: "1.2.3", host: "node-1", concurrency: 4 });
        expect(res.status).toBe(201);
        expect(res.body).toEqual({
          id: "w1",
          state: "active",
          labels: ["gpu", "region=eu"],
          queues: ["q", "r"],
          name: "render box",
          version: "1.2.3",
          host: "node-1",
          concurrency: 4,
          registeredAt: iso(T()),
          lastHeartbeatAt: iso(T()),
          stateChangedAt: iso(T()),
          drainDeadline: null,
        });
        api.clock.advance(5);
        const again = await register({ id: "w1", labels: [] });
        expect(again.body).toMatchObject({ id: "w1", labels: [], queues: ["q"], name: null, concurrency: null, registeredAt: iso(T()) });
      });

      it.each([
        ["no id", { queues: ["q"] }, "id is required"],
        ["no queues", { id: "w", queues: null }, "queues is required"],
        ["labels not a list", { id: "w", labels: "gpu" }, "labels must be an array of strings"],
        ["an upper case label", { id: "w", labels: ["GPU"] }, /invalid label "GPU"/],
        ["too many labels", { id: "w", labels: Array.from({ length: 33 }, (_, i) => `l${i}`) }, "labels can have at most 32 labels, got 33"],
        ["a concurrency of 0", { id: "w", concurrency: 0 }, "concurrency must be >= 1"],
        ["a name too long", { id: "w", name: "n".repeat(201) }, "worker name must be 1-200 characters"],
        ["an id too long", { id: "w".repeat(201) }, "id must be at most 200 characters"],
      ])("POST /v1/workers refuses %s (400), registering nothing", async (_what, body, message) => {
        const res = await register(body as Record<string, unknown>);
        expect(res.status).toBe(400);
        expect(res.body).toEqual(errorBody("validation_error", message as string | RegExp));
        expect((await api.req("GET", "/v1/workers", { as: "reader" })).body.items).toEqual([]);
      });

      it("POST /v1/workers/:id/heartbeat: 200 with the worker's state (draining: finish up); 404 unknown; 409 stale or left", async () => {
        await register({ id: "w1" });
        api.clock.advance(100);
        const beat = await api.req("POST", "/v1/workers/w1/heartbeat", { as: "worker" });
        expect(beat.status).toBe(200);
        expect(beat.body).toMatchObject({ id: "w1", state: "active", lastHeartbeatAt: iso(T()) });
        await api.req("POST", "/v1/workers/w1/drain", { as: "admin" });
        api.clock.advance(100);
        expect((await api.req("POST", "/v1/workers/w1/heartbeat", { as: "worker" })).body).toMatchObject({ state: "draining" });
        // It runs nothing and has heard of its drain: the sweep finds it has left.
        expect(await new Maintenance(api.conveyor).sweepWorkers()).toEqual({ stale: 0, left: 1, released: 0 });
        const left = await api.req("POST", "/v1/workers/w1/heartbeat", { as: "worker" });
        expect(left.status).toBe(409);
        expect(left.body).toEqual(errorBody("conflict", "worker w1 has left and can't send heartbeats: it must register again"));
        await register({ id: "w2" });
        api.clock.advance(api.conveyor.config.workerTimeoutMs + 1);
        await new Maintenance(api.conveyor).sweepWorkers();
        expect((await api.req("POST", "/v1/workers/w2/heartbeat", { as: "worker" })).body).toEqual(errorBody("conflict", "worker w2 is stale and can't send heartbeats: it must register again"));
        const unknown = await api.req("POST", "/v1/workers/nobody/heartbeat", { as: "worker" });
        expect(unknown.status).toBe(404);
        expect(unknown.body).toEqual(errorBody("not_found", "worker nobody not found"));
        // Registering again brings it back.
        await register({ id: "w2" });
        expect((await api.req("POST", "/v1/workers/w2/heartbeat", { as: "worker" })).status).toBe(200);
      });

      it("claims pass the registered id: labelled jobs go to a worker with the labels; a draining worker gets nothing (204)", async () => {
        const job = (await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "render", requiredLabels: ["gpu"] } })).body;
        await register({ id: "w-cpu", labels: ["cpu"] });
        await register({ id: "w-gpu", labels: ["gpu"] });
        const lease = (workerId: string) => api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId } });
        expect((await lease("w-unregistered")).status).toBe(204);
        expect((await lease("w-cpu")).status).toBe(204);
        await api.req("POST", "/v1/workers/w-gpu/drain", { as: "admin" });
        expect((await lease("w-gpu")).status).toBe(204);
        await api.req("POST", "/v1/workers/w-gpu/resume", { as: "admin" });
        const got = await lease("w-gpu");
        expect(got.status).toBe(201);
        expect(got.body.job).toMatchObject({ id: job.id, workerId: "w-gpu", requiredLabels: ["gpu"] });
      });
    });

    describe("the operator's routes", () => {
      it("GET /v1/workers pages by id and filters by state and label; refuses an unknown state or an invalid label", async () => {
        for (const [id, labels] of [["w-a", ["gpu"]], ["w-b", []], ["w-c", ["gpu"]]] as const) await register({ id, labels });
        await api.req("POST", "/v1/workers/w-c/drain", { as: "admin" });
        const first = await api.req("GET", "/v1/workers?limit=2", { as: "reader" });
        expect(first.body.items.map((w: { id: string }) => w.id)).toEqual(["w-a", "w-b"]);
        const second = await api.req("GET", `/v1/workers?limit=2&cursor=${encodeURIComponent(first.body.nextCursor)}`, { as: "reader" });
        expect(second.body).toMatchObject({ items: [{ id: "w-c", state: "draining" }], nextCursor: null });
        expect((await api.req("GET", "/v1/workers?label=gpu", { as: "reader" })).body.items.map((w: { id: string }) => w.id)).toEqual(["w-a", "w-c"]);
        expect((await api.req("GET", "/v1/workers?state=draining", { as: "reader" })).body.items.map((w: { id: string }) => w.id)).toEqual(["w-c"]);
        expect(await api.req("GET", "/v1/workers?state=asleep", { as: "reader" })).toMatchObject({ status: 400, body: errorBody("validation_error", "unknown state asleep; use one of active, draining, stale, left") });
        expect((await api.req("GET", "/v1/workers?label=Not%20A%20Label", { as: "reader" })).status).toBe(400);
        // A cursor belongs to its list and filters.
        expect((await api.req("GET", `/v1/workers?limit=2&state=active&cursor=${encodeURIComponent(first.body.nextCursor)}`, { as: "reader" })).status).toBe(400);
      });

      it("GET /v1/workers/:id shows the worker and the jobs it runs; 404 for one that isn't registered", async () => {
        await register({ id: "w1" });
        await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x" } });
        const lease = await api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w1" } });
        const res = await api.req("GET", "/v1/workers/w1", { as: "reader" });
        expect(res.status).toBe(200);
        expect(res.body).toMatchObject({ id: "w1", state: "active", running: [{ id: lease.body.job.id, state: "active", workerId: "w1" }] });
        expect(await api.req("GET", "/v1/workers/nobody", { as: "reader" })).toMatchObject({ status: 404, body: errorBody("not_found", "worker nobody not found") });
      });

      it("POST /v1/workers/:id/drain: a deadline from drainTimeoutMs, timeoutMs or deadline; resume puts it back; refusals", async () => {
        await register({ id: "w1" });
        const drained = await api.req("POST", "/v1/workers/w1/drain", { as: "admin" });
        expect(drained.body).toMatchObject({ state: "draining", drainDeadline: iso(T() + 60_000), stateChangedAt: iso(T()) });
        // Draining again keeps the deadline.
        expect((await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { timeoutMs: 5 } })).body).toMatchObject({ drainDeadline: iso(T() + 60_000) });
        expect((await api.req("POST", "/v1/workers/w1/resume", { as: "admin" })).body).toMatchObject({ state: "active", drainDeadline: null });
        expect((await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { timeoutMs: 5_000 } })).body).toMatchObject({ drainDeadline: iso(T() + 5_000) });
        await api.req("POST", "/v1/workers/w1/resume", { as: "admin" });
        const at = "2030-01-01T00:00:00.000Z";
        expect((await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { deadline: at } })).body).toMatchObject({ drainDeadline: at });
        await api.req("POST", "/v1/workers/w1/resume", { as: "admin" });
        expect(await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { timeoutMs: 1, deadline: at } })).toMatchObject({ status: 400, body: errorBody("validation_error", "give a deadline or a timeout, not both") });
        expect(await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { deadline: "soon" } })).toMatchObject({ status: 400, body: errorBody("validation_error", "deadline must be an ISO-8601 timestamp") });
        expect((await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { timeoutMs: -1 } })).status).toBe(400);
        expect((await api.req("POST", "/v1/workers/nobody/drain", { as: "admin" })).status).toBe(404);
        expect((await api.req("POST", "/v1/workers/nobody/resume", { as: "admin" })).status).toBe(404);
        // Left: must register again.
        await api.req("POST", "/v1/workers/w1/drain", { as: "admin" });
        api.clock.advance(1);
        await api.req("POST", "/v1/workers/w1/heartbeat", { as: "worker" });
        await new Maintenance(api.conveyor).sweepWorkers();
        expect(await api.req("POST", "/v1/workers/w1/resume", { as: "admin" })).toMatchObject({ status: 409, body: errorBody("conflict", "worker w1 has left and can't be resumed: it must register again") });
        expect(await api.req("POST", "/v1/workers/w1/drain", { as: "admin" })).toMatchObject({ status: 409, body: errorBody("conflict", "worker w1 has left and can't be drained: it must register again") });
        // Scopes: an operator's routes need admin.
        expect((await api.req("POST", "/v1/workers/w1/drain", { as: "worker" })).status).toBe(403);
        expect((await api.req("POST", "/v1/workers/w1/resume", { as: "reader" })).status).toBe(403);
      });

      it("GET /v1/unroutable-jobs lists waiting jobs no active worker can run, paged; a job leaves it when a worker with its labels registers", async () => {
        const ids: string[] = [];
        for (const labels of [["gpu"], ["gpu"], ["arm"], []]) {
          ids.push((await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: labels } })).body.id);
          api.clock.advance(1);
        }
        await register({ id: "w-arm", labels: ["arm"] });
        const first = await api.req("GET", "/v1/unroutable-jobs?limit=1", { as: "reader" });
        expect(first.status).toBe(200);
        expect(first.body.items.map((j: { id: string }) => j.id)).toEqual([ids[1]]);
        expect(first.body.items[0].requiredLabels).toEqual(["gpu"]);
        const second = await api.req("GET", `/v1/unroutable-jobs?limit=1&cursor=${encodeURIComponent(first.body.nextCursor)}`, { as: "reader" });
        expect(second.body.items.map((j: { id: string }) => j.id)).toEqual([ids[0]]);
        await register({ id: "w-gpu", labels: ["gpu"] });
        expect((await api.req("GET", "/v1/unroutable-jobs", { as: "reader" })).body).toEqual({ items: [], nextCursor: null });
        expect((await api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w-gpu" } })).body.job.id).toBe(ids[0]);
        expect((await api.req("GET", "/v1/unroutable-jobs?limit=0", { as: "reader" })).status).toBe(400);
      });
    });

    describe("job labels", () => {
      it("enqueue takes requiredLabels (sorted, without duplicates; at most maxLabelsPerJob, each a valid label of at most 63 characters) and job views show them", async () => {
        const res = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["zone=b", "gpu", "gpu"] } });
        expect(res.status).toBe(201);
        expect(res.body.requiredLabels).toEqual(["gpu", "zone=b"]);
        expect((await api.req("GET", `/v1/jobs/${res.body.id}`, { as: "reader" })).body.requiredLabels).toEqual(["gpu", "zone=b"]);
        const bulk = await api.req("POST", "/v1/jobs/bulk", { as: "writer", body: { jobs: [{ queue: "q", name: "x", requiredLabels: ["arm"] }, { queue: "q", name: "y" }] } });
        expect(bulk.body.jobs.map((j: Record<string, unknown>) => j.requiredLabels)).toEqual([["arm"], undefined]);
        // A job without labels looks as it always did: no requiredLabels field at all (an empty list is none).
        const plain = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: [] } });
        expect(Object.keys(plain.body)).not.toContain("requiredLabels");
        // More labels than the tenant's maxLabelsPerJob (default 32): its quota.
        const over = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: Array.from({ length: 33 }, (_, i) => `l${i}`) } });
        expect(over.status).toBe(429);
        expect(over.body).toEqual({ error: { code: "quota_exceeded", message: "quota maxLabelsPerJob (32) reached", quota: "maxLabelsPerJob", limit: 32 } });
        for (const [labels, message] of [
          [["x".repeat(64)], /invalid label "x{64}" in requiredLabels/],
          [["GPU"], /invalid label "GPU" in requiredLabels/],
          ["gpu", "requiredLabels must be an array of strings"],
        ] as const) {
          const bad = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: labels } });
          expect(bad.status).toBe(400);
          expect(bad.body).toEqual(errorBody("validation_error", message as string | RegExp));
        }
      });
    });

    describe("tenants", () => {
      it("another tenant's worker is a 404, exactly like one that doesn't exist; lists, claims and unroutable jobs are per tenant", async () => {
        await register({ id: "w1", labels: ["gpu"] });
        const mine = (await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["nobody-has-it"] } })).body;
        const asBravo = (token: string) => ({ token });
        for (const [method, path, token] of [
          ["GET", "/v1/workers/w1", bravo.admin],
          ["POST", "/v1/workers/w1/drain", bravo.admin],
          ["POST", "/v1/workers/w1/resume", bravo.admin],
          ["POST", "/v1/workers/w1/heartbeat", bravo.worker],
        ] as const) {
          const foreign = await api.req(method, path, asBravo(token));
          const missing = await api.req(method, path.replace("w1", "nobody"), asBravo(token));
          expect(foreign.status, `${method} ${path}`).toBe(404);
          expect(foreign.body).toEqual({ error: { ...missing.body.error, message: "worker w1 not found" } });
        }
        expect((await api.req("GET", `/v1/jobs/${mine.id}`, asBravo(bravo.admin))).status).toBe(404);
        expect((await api.req("GET", "/v1/workers", asBravo(bravo.admin))).body.items).toEqual([]);
        expect((await api.req("GET", "/v1/unroutable-jobs", asBravo(bravo.admin))).body.items).toEqual([]);
        // Bravo's own job needs gpu; default's w1 has it, bravo's w1 (same id) doesn't.
        await api.req("POST", "/v1/workers", { token: bravo.worker, body: { id: "w1", queues: ["q"] } });
        const theirs = (await api.req("POST", "/v1/jobs", { token: bravo.admin, body: { queue: "q", name: "x", requiredLabels: ["gpu"] } })).body;
        expect((await api.req("POST", "/v1/leases", { token: bravo.worker, body: { queues: ["q"], workerId: "w1" } })).status).toBe(204);
        expect((await api.req("GET", "/v1/unroutable-jobs", asBravo(bravo.admin))).body.items.map((j: { id: string }) => j.id)).toEqual([theirs.id]);
        // The default tenant's w1 is unchanged by all of it.
        expect((await api.req("GET", "/v1/workers/w1", { as: "reader" })).body).toMatchObject({ state: "active", labels: ["gpu"] });
      });
    });

    describe("quotas, audit and suspended tenants", () => {
      const quotaBody = (quota: string, limit: number) => ({ error: { code: "quota_exceeded", message: `quota ${quota} (${limit}) reached`, quota, limit } });

      it("POST /v1/workers past the tenant's maxWorkers is 429 quota_exceeded and registers nothing; registering again is never refused; usage shows the workers", async () => {
        await api.system.updateTenant(api.conveyor.tenant, { quotas: { maxWorkers: 2 } }, T());
        expect((await register({ id: "w1" })).status).toBe(201);
        expect((await register({ id: "w2" })).status).toBe(201);
        const over = await register({ id: "w3" });
        expect(over.status).toBe(429);
        expect(over.body).toEqual(quotaBody("maxWorkers", 2));
        expect((await api.req("GET", "/v1/workers", { as: "reader" })).body.items.map((w: { id: string }) => w.id)).toEqual(["w1", "w2"]);
        expect((await register({ id: "w1", labels: ["gpu"] })).status).toBe(201);
        expect((await api.req("GET", "/v1/usage", { as: "reader" })).body).toMatchObject({ quotas: { maxWorkers: 2 }, usage: { workers: 2 } });
      });

      it("the deployment's defaults (CONVEYOR_MAX_WORKERS, CONVEYOR_MAX_LABELS_PER_JOB) apply to a tenant without its own", async () => {
        const other = await spec.create();
        const small = await startApi({ store: other.store, tokens: { worker: ["workers"], writer: ["jobs:write"] }, config: { maxWorkers: 1, maxLabelsPerJob: 2 } });
        try {
          expect((await small.req("POST", "/v1/workers", { as: "worker", body: { id: "w1", queues: ["q"] } })).status).toBe(201);
          const over = await small.req("POST", "/v1/workers", { as: "worker", body: { id: "w2", queues: ["q"] } });
          expect(over).toMatchObject({ status: 429, body: quotaBody("maxWorkers", 1) });
          const labels = await small.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["a", "b", "c"] } });
          expect(labels).toMatchObject({ status: 429, body: quotaBody("maxLabelsPerJob", 2) });
          expect((await small.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["a", "b"] } })).status).toBe(201);
          // The tenant's own limit wins.
          await small.system.updateTenant(small.conveyor.tenant, { quotas: { maxWorkers: 5, maxLabelsPerJob: 3 } }, T());
          expect((await small.req("POST", "/v1/workers", { as: "worker", body: { id: "w2", queues: ["q"] } })).status).toBe(201);
          expect((await small.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["a", "b", "c"] } })).status).toBe(201);
        } finally {
          await small.close();
          await other.cleanup();
        }
      });

      it("POST /v1/jobs requiring more labels than the tenant's maxLabelsPerJob is 429 and stores nothing (bulk: none of the batch)", async () => {
        await api.system.updateTenant(api.conveyor.tenant, { quotas: { maxLabelsPerJob: 1 } }, T());
        const one = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", requiredLabels: ["a", "b"] } });
        expect(one).toMatchObject({ status: 429, body: quotaBody("maxLabelsPerJob", 1) });
        const bulk = await api.req("POST", "/v1/jobs/bulk", { as: "writer", body: { jobs: [{ queue: "q", name: "x" }, { queue: "q", name: "x", requiredLabels: ["a", "b"] }] } });
        expect(bulk).toMatchObject({ status: 429, body: quotaBody("maxLabelsPerJob", 1) });
        expect((await api.req("GET", "/v1/jobs", { as: "reader" })).body.items).toEqual([]);
        expect((await api.req("PATCH", `/v1/tenants/${api.conveyor.tenant}`, { as: "admin", body: { quotas: { maxLabelsPerJob: 2 } } })).status).toBe(403);
      });

      it("register, drain and resume are audited with the token and the request id; a refused call is not", async () => {
        const headers = { "x-request-id": "req-42" };
        await api.req("POST", "/v1/workers", { as: "worker", body: { id: "w1", queues: ["q"] }, headers });
        await api.req("POST", "/v1/workers/w1/drain", { as: "admin", headers });
        await api.req("POST", "/v1/workers/w1/resume", { as: "admin", headers });
        await api.req("POST", "/v1/workers/w1/resume", { as: "admin", headers }); // active already: no change
        await api.req("POST", "/v1/workers/nobody/drain", { as: "admin", headers });
        await api.system.updateTenant(api.conveyor.tenant, { quotas: { maxWorkers: 1 } }, T());
        expect((await api.req("POST", "/v1/workers", { as: "worker", body: { id: "w2", queues: ["q"] }, headers })).status).toBe(429);
        const tokens = Object.fromEntries((await api.store.listTokens()).map((t) => [t.name, t.id]));
        const entries = (await api.req("GET", "/v1/audit?limit=100", { as: "admin" })).body.items.filter((e: { action: string }) => e.action.startsWith("worker."));
        expect(entries.reverse().map((e: { action: string; targetId: string; actor: unknown; requestId: string }) => [e.action, e.targetId, e.actor, e.requestId])).toEqual([
          ["worker.register", "w1", { kind: "tenant", tokenId: tokens.worker }, "req-42"],
          ["worker.drain", "w1", { kind: "tenant", tokenId: tokens.admin }, "req-42"],
          ["worker.resume", "w1", { kind: "tenant", tokenId: tokens.admin }, "req-42"],
        ]);
      });

      it("a suspended tenant's worker registration, heartbeat, drain and resume are refused (403 tenant_unavailable), and nothing changes", async () => {
        await api.req("POST", "/v1/workers", { token: bravo.worker, body: { id: "w1", queues: ["q"] } });
        await api.req("POST", "/v1/workers", { token: bravo.worker, body: { id: "w2", queues: ["q"] } });
        await api.req("POST", "/v1/workers/w2/drain", { token: bravo.admin });
        await api.system.setTenantStatus(BRAVO, "suspended", T());
        for (const [method, path, token, body] of [
          ["POST", "/v1/workers", bravo.worker, { id: "w3", queues: ["q"] }],
          ["POST", "/v1/workers/w1/heartbeat", bravo.worker, undefined],
          ["POST", "/v1/workers/w1/drain", bravo.admin, undefined],
          ["POST", "/v1/workers/w2/resume", bravo.admin, undefined],
        ] as const) {
          const res = await api.req(method, path, { token, body });
          expect(res.status, path).toBe(403);
          expect(res.body).toEqual(errorBody("tenant_unavailable", "tenant bravo is suspended"));
        }
        await api.system.setTenantStatus(BRAVO, "active", T());
        expect((await api.req("GET", "/v1/workers", { token: bravo.admin })).body.items.map((w: { id: string; state: string }) => [w.id, w.state])).toEqual([
          ["w1", "active"],
          ["w2", "draining"],
        ]);
      });
    });

    describe("events", () => {
      it("worker events and job.released are in the event stream, with the worker's id; ?worker= keeps those about one worker", async () => {
        const sequencer = new EventSequencer(api.conveyor);
        sequencer.start();
        try {
          await register({ id: "w1" });
          await register({ id: "w2" });
          await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x" } });
          await api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w1" } });
          await api.req("POST", "/v1/workers/w2/drain", { as: "admin" });
          await api.req("POST", "/v1/workers/w2/resume", { as: "admin" });
          api.clock.advance(api.conveyor.config.workerTimeoutMs + 1);
          await api.req("POST", "/v1/workers/w2/heartbeat", { as: "worker" });
          await new Maintenance(api.conveyor).sweepWorkers(); // w1 stale, its job released
          const stream = await openStream(`${api.base}/v1/events?after=0&worker=w1`, api.secrets.reader!);
          expect(stream.status).toBe(200);
          await stream.until(() => stream.events.length >= 4);
          await new Promise((r) => setTimeout(r, 50));
          await stream.close();
          expect(stream.events.map((e) => [e.event, e.data.data.workerId ?? (e.data.data.job as { workerId: string }).workerId])).toEqual([
            ["worker.registered", "w1"],
            ["job.claimed", "w1"],
            ["worker.stale", "w1"],
            ["job.released", "w1"],
          ]);
          expect(stream.events[3]!.data.data).toMatchObject({ workerId: "w1", reason: "worker_stale" });
          const all = await openStream(`${api.base}/v1/events?after=0&types=worker.*`, api.secrets.reader!);
          await all.until(() => all.events.length >= 5);
          await all.close();
          expect(all.events.map((e) => [e.event, e.data.data.workerId])).toEqual([
            ["worker.registered", "w1"],
            ["worker.registered", "w2"],
            ["worker.draining", "w2"],
            ["worker.resumed", "w2"],
            ["worker.stale", "w1"],
          ]);
          expect((await api.req("GET", "/v1/events?worker=", { as: "reader" })).status).toBe(400);
        } finally {
          await sequencer.stop();
        }
      });

      it("webhooks can subscribe to worker events and job.released, and get the worker's id in the data", async () => {
        const hook = await api.req("POST", "/v1/webhooks", { as: "admin", body: { url: "https://example.test/hook", events: ["worker.registered", "worker.draining", "worker.resumed", "worker.stale", "worker.left", "job.released"] } });
        expect(hook.status).toBe(201);
        await register({ id: "w1" });
        await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x" } });
        const lease = await api.req("POST", "/v1/leases", { as: "worker", body: { queues: ["q"], workerId: "w1" } });
        await api.req("POST", "/v1/workers/w1/drain", { as: "admin", body: { timeoutMs: 10 } });
        api.clock.advance(11);
        await new Maintenance(api.conveyor).sweepWorkers(); // past the deadline: w1 left, its job handed over
        await api.system.sequenceEvents(1000);
        await api.webhooks.fanOut();
        while ((await api.webhooks.deliverDue()) > 0);
        const bodies = sent.map((s) => JSON.parse(s.body) as { event: string; data: Record<string, unknown> });
        // In order per worker (and per job); a worker's and a job's deliveries are sent independently.
        const ofWorker = bodies.filter((b) => b.event.startsWith("worker."));
        expect(ofWorker.map((b) => [b.event, b.data.id, b.data.state])).toEqual([
          ["worker.registered", "w1", "active"],
          ["worker.draining", "w1", "draining"],
          ["worker.left", "w1", "left"],
        ]);
        expect(ofWorker[1]!.data).toMatchObject({ drainDeadline: iso(T() - 11 + 10), labels: [], queues: ["q"] });
        const released = bodies.filter((b) => b.event === "job.released");
        expect(released.map((b) => b.data)).toEqual([
          expect.objectContaining({ id: lease.body.job.id, workerId: "w1", reason: "drain_deadline", state: "waiting", attempts: 1 }),
        ]);
        expect(bodies).toHaveLength(4);
      });
    });
  });
}
